import logging

from pyproj import Transformer

from AssetBuilder import AssetBuilder
from FeedEventCollector import EventCollectionResult


def chunk_uuids(uuids: set[str], batch_size: int) -> list[list[str]]:
    """Split UUIDs into batches of max batch_size."""
    uuid_list = list(uuids)
    return [uuid_list[i : i + batch_size] for i in range(0, len(uuid_list), batch_size)]


class SyncBatchFetcher:
    """Fetches changed objects from EMSON/EMInfra by UUID and upserts into ArangoDB."""

    def __init__(
        self,
        factory,
        eminfra_client,
        emson_client,
        batch_size: int = 1000,
        max_workers: int = 10,
    ):
        self.factory = factory
        self.eminfra_client = eminfra_client
        self.emson_client = emson_client
        self.batch_size = batch_size
        self.max_workers = max_workers

        self.assettype_lookup: dict[str, str] | None = None
        self.beheerders_lookup: dict[str, str] | None = None
        self._uuid_index_ensured = False
        self.transformer = Transformer.from_crs(
            "EPSG:3812", "EPSG:4326", always_xy=True
        )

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
            # Deletions: process directly without fetching from the source API.
            # This covers RELATIE_VERWIJDERD events where the resource no longer exists.
            if result.deletions:
                logging.info(
                    f"  Processing {len(result.deletions)} {resource} deletions"
                )
                self._process_deletions(resource, result.deletions, db)

            # Upsert creations + modifications
            uuids = result.creations | result.modifications
            if uuids:
                logging.info(
                    f"  Upserting {len(uuids)} {resource} objects (creations={len(result.creations)}, modifications={len(result.modifications)})"
                )
                # Relations may reference resources already removed in the source;
                # missing UUIDs are silently ignored rather than raising or deleting.
                ignore_missing = resource in ("assetrelaties", "betrokkenerelaties")
                missing_uuids = self._upsert_resource(
                    resource, uuids, db, ignore_missing=ignore_missing
                )
                if missing_uuids and not ignore_missing:
                    # Missing assets/agents is an error: do not silently finish with inconsistent data
                    missing_list = ", ".join(sorted(missing_uuids))
                    raise RuntimeError(
                        f"{len(missing_uuids)} {resource} UUIDs not found in source: {missing_list}"
                    )

    @staticmethod
    def _uuid_from_uri(uri: str) -> str:
        """Extract a 36-char UUID from a resource URI (handles both / and # separators)."""
        if not uri:
            return ""
        segment = uri.rstrip("/").split("/")[-1].split("#")[-1]
        return segment[:36]

    # -----------------------
    # Upsert path
    # -----------------------
    def _upsert_resource(
        self, resource: str, uuids: set[str], db, ignore_missing: bool = False
    ) -> set[str]:
        """Fetch objects by UUID in batches and upsert into ArangoDB.

        Returns the set of UUIDs that were not found in the source API.
        """
        all_missing: set[str] = set()
        for batch in chunk_uuids(uuids, self.batch_size):
            docs, missing = self._fetch_batch(
                resource, batch, ignore_missing=ignore_missing
            )
            all_missing.update(missing)
            if docs:
                if resource == "assets":
                    self._import_assets(docs, db)
                else:
                    self._import_bulk(resource, docs, db)
        return all_missing

    def _fetch_batch(
        self, resource: str, uuids: list[str], ignore_missing: bool = False
    ) -> tuple[list[dict], set[str]]:
        """Fetch objects by UUID in a single search request.

        Returns (docs, missing_uuids). For agents, uses the eminfra client
        (core/api/otl/agents/search); for all other resources, uses the emson
        client (api/otl/{resource}/search).
        """
        try:
            if resource == "agents":
                _cursor, items = next(
                    self.eminfra_client.get_resource_by_cursor(
                        "agents",
                        page_size=min(self.batch_size, len(uuids)),
                        filters={"uuid": uuids},
                    )
                )
            else:
                _cursor, items = next(
                    self.emson_client.get_resource_by_cursor(
                        resource,
                        page_size=min(self.batch_size, len(uuids)),
                        filters={"uuid": uuids},
                        order_by_direction="ASC",
                    )
                )

            # Determine which UUIDs were found in the response
            found_uuids: set[str] = set()
            for item in items or []:
                uuid_val = item.get("uuid")
                if not uuid_val:
                    uri = item.get("@id", "")
                    uuid_val = self._uuid_from_uri(uri)
                if uuid_val:
                    found_uuids.add(uuid_val)

            missing_uuids = set(uuids) - found_uuids
            if missing_uuids:
                missing_list = ", ".join(sorted(missing_uuids))
                logging.warning(
                    f"    {len(missing_uuids)} {resource} UUIDs not found in source response: {missing_list}"
                )
            return items or [], missing_uuids
        except StopIteration:
            logging.warning(
                f"    No results returned for {len(uuids)} {resource} UUIDs"
            )
            return [], set(uuids)
        except Exception as e:
            logging.error(f"Failed to fetch {resource} batch: {e}")
            return [], set(uuids)

    def _ensure_uuid_index(self, db) -> None:
        if self._uuid_index_ensured:
            return
        collection = db.collection("assets")
        if not any(idx.get("fields") == ["uuid"] for idx in collection.indexes()):
            collection.add_persistent_index(fields=["uuid"], unique=False, sparse=False)
        self._uuid_index_ensured = True

    def _get_asset_builder(self, db) -> AssetBuilder:
        self._ensure_uuid_index(db)
        if self.assettype_lookup is None:
            self.assettype_lookup = {
                at["uri"]: at["_key"] for at in db.collection("assettypes")
            }
        if self.beheerders_lookup is None:
            self.beheerders_lookup = {
                b["referentie"]: b["_key"] for b in db.collection("beheerders")
            }
        return AssetBuilder(
            self.assettype_lookup, self.beheerders_lookup, self.transformer
        )

    def _remove_bestek_edges(self, db, asset_keys: list[str]) -> None:
        refs = ["assets/" + key for key in asset_keys]
        if not refs:
            return
        db.aql.execute(
            "FOR e IN bestekkoppelingen FILTER e._from IN @refs REMOVE e IN bestekkoppelingen",
            bind_vars={"refs": refs},
        )

    def _retarget_edges(self, db, old_key: str, new_key: str) -> None:
        old_ref = "assets/" + old_key
        new_ref = "assets/" + new_key
        for collection in ("assetrelaties", "betrokkenerelaties"):
            db.aql.execute(
                f"FOR e IN {collection} FILTER e._from == @old UPDATE e WITH {{ _from: @new }} IN {collection}",
                bind_vars={"old": old_ref, "new": new_ref},
            )
            db.aql.execute(
                f"FOR e IN {collection} FILTER e._to == @old UPDATE e WITH {{ _to: @new }} IN {collection}",
                bind_vars={"old": old_ref, "new": new_ref},
            )

    def _import_assets(self, raw_docs: list[dict], db) -> None:
        """Build and upsert assets with the same shape as the initial fill."""
        builder = self._get_asset_builder(db)
        asset_docs: list[dict] = []
        edge_docs: list[dict] = []
        for raw in raw_docs:
            try:
                result = builder.build(raw)
            except Exception as e:
                logging.error(
                    "Error processing asset %s: %s", raw.get("@id", "unknown"), e
                )
                raise
            if result is None:
                logging.warning("Skipping asset with unknown @type: %s", raw.get("@id"))
                continue
            doc, edges = result
            doc["uuid"] = doc.get("uuid") or doc["_key"]
            asset_docs.append(doc)
            edge_docs.extend(edges)

        if not asset_docs:
            return

        self._remove_bestek_edges(db, [doc["_key"] for doc in asset_docs])
        db.collection("assets").import_bulk(
            asset_docs, overwrite=False, on_duplicate="update"
        )
        if edge_docs:
            db.collection("bestekkoppelingen").import_bulk(
                edge_docs, overwrite=False, on_duplicate="update"
            )

    def _import_bulk(self, resource: str, docs: list[dict], db):
        """Upsert documents into ArangoDB collection."""
        collection = db.collection(resource)
        # Transform raw API responses into ArangoDB documents with proper _key
        transformed = [self._to_arango_doc(resource, doc) for doc in docs]
        transformed = [d for d in transformed if d is not None]
        if transformed:
            logging.info(
                f"    Upserting {len(transformed)} {resource} documents into ArangoDB"
            )
            collection.import_bulk(transformed, overwrite=False, on_duplicate="update")

    @staticmethod
    def _normalize_keys(obj: dict) -> dict:
        """Normalize keys: remove namespace prefix, replace '.' with '_'."""
        if not isinstance(obj, dict):
            return obj
        result = {}
        for k, v in obj.items():
            colon = k.find(":")
            clean_key = k[colon + 1 :] if colon != -1 else k
            if "." in clean_key:
                clean_key = clean_key.replace(".", "_")
            if isinstance(v, dict):
                v = SyncBatchFetcher._normalize_keys(v)
            elif isinstance(v, list):
                v = [
                    SyncBatchFetcher._normalize_keys(i) if isinstance(i, dict) else i
                    for i in v
                ]
            result[clean_key] = v
        return result

    def _to_arango_doc(self, resource: str, raw: dict) -> dict | None:
        """Transform raw API response into ArangoDB document with _key and uuid fields."""
        if not raw:
            return None

        obj = self._normalize_keys(dict(raw))
        obj.pop("_key", None)

        uri = obj.get("@id", "")
        uuid_val = obj.get("uuid")
        if not uuid_val and uri:
            uuid_val = self._uuid_from_uri(uri)

        if resource == "assets":
            obj["_key"] = uuid_val[:36] if uuid_val else ""
            obj["uuid"] = uuid_val
        elif resource == "agents":
            agent_uuid = self._uuid_from_uri(uri)
            obj["_key"] = agent_uuid[:13] if agent_uuid else ""
            obj["uuid"] = agent_uuid
        elif resource == "assetrelaties":
            rel_uuid = self._uuid_from_uri(uri)
            obj["_key"] = rel_uuid[:36] if rel_uuid else ""
            obj["uuid"] = rel_uuid
            bron = obj.get("RelatieObject_bron", {})
            doel = obj.get("RelatieObject_doel", {})
            bron_id = bron.get("@id", "") if isinstance(bron, dict) else ""
            doel_id = doel.get("@id", "") if isinstance(doel, dict) else ""
            if bron_id:
                obj["_from"] = "assets/" + self._uuid_from_uri(bron_id)
            if doel_id:
                obj["_to"] = "assets/" + self._uuid_from_uri(doel_id)
        elif resource == "betrokkenerelaties":
            rel_uuid = self._uuid_from_uri(uri)
            obj["_key"] = rel_uuid[:36] if rel_uuid else ""
            obj["uuid"] = rel_uuid
            bron = obj.get("RelatieObject_bron", {})
            doel = obj.get("RelatieObject_doel", {})
            bron_id = bron.get("@id", "") if isinstance(bron, dict) else ""
            doel_id = doel.get("@id", "") if isinstance(doel, dict) else ""
            bron_type = bron.get("@type", "") if isinstance(bron, dict) else ""
            if bron_id:
                if bron_type == "http://purl.org/dc/terms/Agent":
                    obj["_from"] = "agents/" + self._uuid_from_uri(bron_id)[:13]
                else:
                    obj["_from"] = "assets/" + self._uuid_from_uri(bron_id)
            if doel_id:
                obj["_to"] = "agents/" + self._uuid_from_uri(doel_id)[:13]
            if "HeeftBetrokkene_rol" in obj and "/" in obj["HeeftBetrokkene_rol"]:
                obj["rol"] = obj["HeeftBetrokkene_rol"].split("/")[-1]

        # Ensure isActief defaults
        if "AIMDBStatus_isActief" not in obj:
            obj["AIMDBStatus_isActief"] = True

        return obj

    # -----------------------
    # Deletion path
    # -----------------------
    def _process_deletions(self, resource: str, uuids: set[str], db):
        """Handle deletions: soft delete for assets/agents, hard delete for relations."""
        if resource in ("assets", "agents"):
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
            db.aql.execute(aql, bind_vars={"uuids": batch})

    def _hard_delete(self, resource: str, uuids: set[str], db):
        """Remove matching documents from collection."""
        for batch in chunk_uuids(uuids, self.batch_size):
            aql = f"""
            FOR doc IN {resource}
              FILTER doc.uuid IN @uuids
              REMOVE doc._key IN {resource}
            """
            db.aql.execute(aql, bind_vars={"uuids": batch})
