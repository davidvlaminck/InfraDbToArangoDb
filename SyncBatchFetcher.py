import logging
from typing import Optional

from FeedEventCollector import EventCollectionResult


def chunk_uuids(uuids: set[str], batch_size: int) -> list[list[str]]:
    """Split UUIDs into batches of max batch_size."""
    uuid_list = list(uuids)
    return [uuid_list[i:i + batch_size] for i in range(0, len(uuid_list), batch_size)]


class SyncBatchFetcher:
    """Fetches changed objects from EMSON/EMInfra by UUID and upserts into ArangoDB."""

    def __init__(self, factory, eminfra_client, emson_client, batch_size: int = 1000, max_workers: int = 10):
        self.factory = factory
        self.eminfra_client = eminfra_client
        self.emson_client = emson_client
        self.batch_size = batch_size
        self.max_workers = max_workers

    # -----------------------
    # Public entry
    # -----------------------
    def process_events(self, results: dict[str, EventCollectionResult], db):
        """
        Process event collection results for all resources.

        Args:
            results: Dict of {resource: EventCollectionResult} from FeedEventCollector
            db: ArangoDB database connection
        """
        for resource, result in results.items():
            # Upsert creations + modifications
            uuids = result.creations | result.modifications
            if uuids:
                logging.info(f"  Upserting {len(uuids)} {resource} objects (creations={len(result.creations)}, modifications={len(result.modifications)})")
                self._upsert_resource(resource, uuids, db)

            # Process deletions
            if result.deletions:
                logging.info(f"  Processing {len(result.deletions)} {resource} deletions")
                self._process_deletions(resource, result.deletions, db)

    # -----------------------
    # Upsert path
    # -----------------------
    def _upsert_resource(self, resource: str, uuids: set[str], db):
        """Fetch objects by UUID in batches and upsert into ArangoDB."""
        for batch in chunk_uuids(uuids, self.batch_size):
            docs = self._fetch_batch(resource, batch)
            if docs:
                self._import_bulk(resource, docs, db)

    def _fetch_batch(self, resource: str, uuids: list[str]) -> list[dict]:
        """Fetch objects by UUID in a single search request (supports multi-UUID filter with ASC ordering)."""
        try:
            cursor, items = next(
                self.emson_client.get_resource_by_cursor(
                    resource,
                    page_size=min(self.batch_size, len(uuids)),
                    filters={'uuid': uuids},
                    order_by_direction='ASC',
                )
            )
            fetched = len(items) if items else 0
            logging.info(f"    Fetched {fetched}/{len(uuids)} {resource} objects from EMSON")
            if fetched < len(uuids):
                missing = len(uuids) - fetched
                logging.warning(f"    {missing} {resource} UUIDs not found in EMSON response")
            return items or []
        except StopIteration:
            logging.warning(f"    No results returned for {len(uuids)} {resource} UUIDs")
            return []
        except Exception as e:
            logging.error(f"Failed to fetch {resource} batch: {e}")
            return []

    def _import_bulk(self, resource: str, docs: list[dict], db):
        """Upsert documents into ArangoDB collection."""
        collection = db.collection(resource)
        # Transform raw API responses into ArangoDB documents with proper _key
        transformed = [self._to_arango_doc(resource, doc) for doc in docs]
        transformed = [d for d in transformed if d is not None]
        if transformed:
            logging.info(f"    Upserting {len(transformed)} {resource} documents into ArangoDB (overwrite=True)")
            collection.import_bulk(transformed, overwrite=True)

    @staticmethod
    def _normalize_keys(obj: dict) -> dict:
        """Normalize keys: remove namespace prefix, replace '.' with '_'."""
        if not isinstance(obj, dict):
            return obj
        result = {}
        for k, v in obj.items():
            colon = k.find(':')
            clean_key = k[colon + 1:] if colon != -1 else k
            if '.' in clean_key:
                clean_key = clean_key.replace('.', '_')
            if isinstance(v, dict):
                v = SyncBatchFetcher._normalize_keys(v)
            elif isinstance(v, list):
                v = [SyncBatchFetcher._normalize_keys(i) if isinstance(i, dict) else i for i in v]
            result[clean_key] = v
        return result

    def _to_arango_doc(self, resource: str, raw: dict) -> Optional[dict]:
        """Transform raw API response into ArangoDB document with _key and uuid fields."""
        if not raw:
            return None

        obj = self._normalize_keys(dict(raw))
        obj.pop('_key', None)

        uri = obj.get('@id', '')
        uuid_val = obj.get('uuid')
        if not uuid_val and uri:
            uuid_val = uri.rstrip('/').split('/')[-1][:36]

        if resource == 'assets':
            obj['_key'] = uuid_val[:8] if uuid_val else ''
            obj['uuid'] = uuid_val
        elif resource == 'agents':
            obj['_key'] = uri.split('/')[-1][:13] if uri else ''
            obj['uuid'] = uri.split('/')[-1][:36] if uri else ''
        elif resource == 'assetrelaties':
            obj['_key'] = uri.split('/')[-1][:36] if uri else ''
            obj['uuid'] = uri.split('/')[-1][:36] if uri else ''
            bron = obj.get('RelatieObject_bron', {})
            doel = obj.get('RelatieObject_doel', {})
            bron_id = bron.get('@id', '') if isinstance(bron, dict) else ''
            doel_id = doel.get('@id', '') if isinstance(doel, dict) else ''
            if bron_id:
                obj['_from'] = 'assets/' + bron_id.split('/')[-1][:36]
            if doel_id:
                obj['_to'] = 'assets/' + doel_id.split('/')[-1][:36]
        elif resource == 'betrokkenerelaties':
            obj['_key'] = uri.split('/')[-1][:36] if uri else ''
            obj['uuid'] = uri.split('/')[-1][:36] if uri else ''
            bron = obj.get('RelatieObject_bron', {})
            doel = obj.get('RelatieObject_doel', {})
            bron_id = bron.get('@id', '') if isinstance(bron, dict) else ''
            doel_id = doel.get('@id', '') if isinstance(doel, dict) else ''
            bron_type = bron.get('@type', '') if isinstance(bron, dict) else ''
            if bron_id:
                if bron_type == 'http://purl.org/dc/terms/Agent':
                    obj['_from'] = 'agents/' + bron_id.split('/')[-1][:13]
                else:
                    obj['_from'] = 'assets/' + bron_id.split('/')[-1][:36]
            if doel_id:
                obj['_to'] = 'agents/' + doel_id.split('/')[-1][:13]
            if 'HeeftBetrokkene_rol' in obj and '/' in obj['HeeftBetrokkene_rol']:
                obj['rol'] = obj['HeeftBetrokkene_rol'].split('/')[-1]

        # Ensure isActief defaults
        if 'AIMDBStatus_isActief' not in obj:
            obj['AIMDBStatus_isActief'] = True

        return obj

    # -----------------------
    # Deletion path
    # -----------------------
    def _process_deletions(self, resource: str, uuids: set[str], db):
        """Handle deletions: soft delete for assets/agents, hard delete for relations."""
        if resource in ('assets', 'agents'):
            self._soft_delete(resource, uuids, db)
        else:
            self._hard_delete(resource, uuids, db)

    def _soft_delete(self, resource: str, uuids: set[str], db):
        """Set isActief=false on matching documents."""
        for batch in chunk_uuids(uuids, self.batch_size):
            aql = f"""
            FOR doc IN {resource}
              FILTER doc.uuid IN @uuids
              UPDATE doc WITH {{ isActief: false }} IN {resource}
            """
            db.aql.execute(aql, bind_vars={'uuids': batch})

    def _hard_delete(self, resource: str, uuids: set[str], db):
        """Remove matching documents from collection."""
        for batch in chunk_uuids(uuids, self.batch_size):
            aql = f"""
            FOR doc IN {resource}
              FILTER doc.uuid IN @uuids
              REMOVE doc._key IN {resource}
            """
            db.aql.execute(aql, bind_vars={'uuids': batch})