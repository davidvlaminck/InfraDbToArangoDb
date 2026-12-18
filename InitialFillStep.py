import logging
import time
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from queue import Queue
from typing import Any, cast

from pyproj import Transformer

from API.clients.eminfra.paging import offset_page_generator_get
from API.clients.emson import EMSONClient
from AssetBuilder import AssetBuilder
from Enums import ResourceEnum, colorama_table
from utils.eminfra_client import EMInfraClient

DEFAULT_PAGE_SIZE = 1000
MAX_WORKERS = 8
RETRY_DELAY_SECONDS = 30
DEFAULT_MAX_GROUP_ATTEMPTS = 10

# Tune bulk import chunking (keeps behavior, reduces memory spikes)
ASSET_IMPORT_CHUNK_SIZE = 1000
BESTEK_IMPORT_CHUNK_SIZE = 2000


class InitialFillStep:
    """Step that performs the initial fill of the ArangoDB.

    Two families of sources exist:

    - EMSON (cursor-based): `assets`, `assetrelaties`, `betrokkenerelaties`
    - EMInfra (page-based): everything else

    The hot path is assets ingestion. For that we keep the logic identical, but we try to keep the
    code understandable by splitting the enrichment work into small helpers.
    """

    def __init__(self, factory, eminfra_client: EMInfraClient, emson_client: EMSONClient,
                 page_size: int = DEFAULT_PAGE_SIZE,
                 use_pipeline: bool = False,
                 pipeline_queue_size: int = 3,
                 max_group_attempts: int = DEFAULT_MAX_GROUP_ATTEMPTS):
        self.factory = factory
        self.eminfra_client = eminfra_client
        self.emson_client = emson_client
        self.default_page_size = page_size

        self.use_pipeline = use_pipeline
        self.pipeline_queue_size = max(1, pipeline_queue_size)

        self.assettype_lookup: dict[str, str] | None = None
        self.relatietype_lookup: dict[str, str] | None = None
        self.beheerders_lookup: dict[str, str] | None = None

        # transformer from Belgian Lambert2008 / EPSG:3812 to WGS84 / EPSG:4326
        self.transformer: Transformer = Transformer.from_crs("EPSG:3812", "EPSG:4326", always_xy=True)

        self.max_group_attempts = max_group_attempts

        # cumulative fill counters (persist across _insert_assets calls / pages)
        self.total_assets_inserted = 0
        self.asset_batch_counter = 0

        # resource handler registry
        self._resource_handlers: dict[str, Callable[[Any, Iterable[dict[str, Any]]], None]] = {
            ResourceEnum.assettypes.value: self._handle_assettypes,
            ResourceEnum.assets.value: self._handle_assets,
            ResourceEnum.relatietypes.value: self._handle_relatietypes,
            ResourceEnum.assetrelaties.value: self._handle_assetrelaties,
            ResourceEnum.agents.value: self._handle_agents,
            ResourceEnum.betrokkenerelaties.value: self._handle_betrokkenerelaties,
            ResourceEnum.toezichtgroepen.value: self._handle_toezichtgroepen,
            ResourceEnum.identiteiten.value: self._handle_identiteiten,
            ResourceEnum.beheerders.value: self._handle_beheerders,
            ResourceEnum.bestekken.value: self._handle_bestekken,
        }

    # -----------------------
    # Public entry
    # -----------------------
    def execute(self, fill_resource_groups: list[list[ResourceEnum]]):
        db = self.factory.create_connection()

        # no longer need to update these
        # if docs:
        #     docs_to_update = self._build_docs_to_update(docs)
        #     self._update_params_collection(db, docs_to_update)

        self.fill_tables(fill_resource_groups=fill_resource_groups)
        self._removed_fill_params(db)

    # -----------------------
    # params helpers
    # -----------------------
    @staticmethod
    def _get_docs_to_update(db) -> list[dict[str, Any]]:
        """Fetch params documents where page == -1."""
        cursor = db.aql.execute(
            """
            FOR doc IN params
                FILTER doc.page == -1
                RETURN doc
            """
        )
        return list(cursor)

    def _build_docs_to_update(self, docs: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
        """
        Build updated params documents: attempt to get last page and last event id
        for every feed referenced in params (params keys like 'feed_<feedname>').
        """
        docs_to_update: list[dict[str, Any]] = []
        for d in docs:
            feed_name = d["_key"][5:]  # strip leading "feed_"
            logging.debug("Updating feed %s", feed_name)

            self_page = None
            page_number = 0

            # pick the latest entry by updated timestamp
            last_entry = None

            logging.debug("Last entry id: %s", last_entry["id"] if last_entry else None)
            if last_entry is not None and self_page is not None:
                docs_to_update.append(
                    {"_id": f"params/feed_{feed_name}", "page": int(page_number), "event_uuid": last_entry["id"]}
                )
        return docs_to_update

    @staticmethod
    def _update_params_collection(db, docs_to_update: list[dict[str, Any]]):
        """Bulk update params collection with new page/event values."""
        if not docs_to_update:
            return
        db.collection("params").update_many(docs_to_update)

    # -----------------------
    # fill resources (parallel batches with retry)
    # -----------------------
    def _fill_resource_worker(self, resource: ResourceEnum) -> ResourceEnum:
        color = colorama_table[resource]
        logging.info("%sFilling %s table", color, resource.value)
        self._fill_resource(resource.value)
        return resource

    def fill_tables(self, fill_resource_groups: list[list[ResourceEnum]]):
        """
        Execute groups of fill tasks. Each group is attempted in parallel.
        Failed tasks are retried up to `self.max_group_attempts` attempts. If exceeded this method
        raises a RuntimeError so the caller (controller) can decide how to proceed.
        """
        for group_index, fill_resource_group in enumerate(fill_resource_groups):
            remaining = list(fill_resource_group)
            attempt = 1

            while remaining:
                logging.info("=== Batch attempt %d with %d task(s) ===", attempt, len(remaining))
                failed: list[ResourceEnum] = []
                max_workers = min(len(remaining), MAX_WORKERS)

                with ThreadPoolExecutor(max_workers=max_workers) as executor:
                    futures = {executor.submit(self._fill_resource_worker, r): r for r in remaining}
                    for future in as_completed(futures):
                        resource = futures[future]
                        color = colorama_table[resource]
                        try:
                            res = future.result()
                            logging.info("%sFinished filling %s table", color, res.value)
                        except Exception as e:
                            logging.error("%sError filling %s: %s", color, resource.value, e)
                            failed.append(resource)

                if failed:
                    logging.warning("%d task(s) failed in attempt %d. Retrying in %s seconds...", len(failed), attempt, RETRY_DELAY_SECONDS)
                    if attempt >= self.max_group_attempts:
                        # escalate to caller (DBPipelineController) so it can retry at a higher level
                        raise RuntimeError(f"Exceeded max attempts ({self.max_group_attempts}) for fill group {group_index}")
                    time.sleep(RETRY_DELAY_SECONDS)
                    remaining = failed
                    attempt += 1
                else:
                    logging.info("✅ All tasks for group %d completed successfully!", group_index)
                    break

    def _fill_resource(self, resource: str):
        """Dispatch to the appropriate client-based filler."""
        if resource in {ResourceEnum.assets.value, ResourceEnum.assetrelaties.value, ResourceEnum.betrokkenerelaties.value}:
            self._fill_resource_using_emson(resource)
        else:
            self._fill_resource_using_em_infra(resource)

    # -----------------------
    # Fill using EMSON (assets / asset relations)
    # -----------------------
    def _fill_resource_using_emson(self, resource: str):
        """Fill an EMSON cursor-based resource.

        This method persists its cursor inside the `params` collection under `fill_<resource>`.

        When `self.use_pipeline` is enabled, it uses a small producer/consumer pipeline:
        - producer: fetches pages sequentially (cursor semantics remain intact)
        - consumer: transforms and writes to Arango

        This overlaps network I/O with CPU/DB work without breaking ordering.
        """
        color = colorama_table[resource]
        logging.info("%sFilling resource: %s", color, resource)

        db = self.factory.create_connection()
        params_key = f"fill_{resource}"
        params_collection = db.collection("params")

        # ensure params doc exists
        params_resource = params_collection.get(params_key)
        if params_resource is None:
            params_collection.insert({"_key": params_key, "fill": True, "from": None})
            params_resource = params_collection.get(params_key)

        if not params_resource.get("fill", True):
            logging.info("%sSkipping %s, already filled.", color, resource)
            return

        start_cursor = params_resource.get("from")

        # Sequential default (existing behavior)
        if not self.use_pipeline:
            cursor = start_cursor
            for cursor, dicts in self.emson_client.get_resource_by_cursor(resource, cursor=cursor, page_size=self.default_page_size):
                if dicts:
                    self._insert_resource_data(db, resource, dicts)

                # persist progress
                db.aql.execute(
                    """
                    UPDATE @key WITH { from: @start_from } IN params
                    """,
                    bind_vars={"key": params_key, "start_from": cursor},
                )
                logging.info("%sInserted %d records for %s. Next cursor: %s", color, len(dicts) if dicts else 0, resource, cursor)

                if cursor is None:
                    logging.info("%sNo more data for %s. Marking as filled.", color, resource)
                    db.aql.execute(
                        """
                        UPDATE @key WITH { from: @start_from, fill: @fill } IN params
                        """,
                        bind_vars={"key": params_key, "start_from": None, "fill": False},
                    )
                    break
            return

        # Pipeline mode: producer fetches cursor sequentially; consumer transforms+writes.
        q: Queue[tuple[str | None, list[dict[str, Any]]] | None] = Queue(maxsize=self.pipeline_queue_size)

        def producer():
            cursor = start_cursor
            for cursor, dicts in self.emson_client.get_resource_by_cursor(resource, cursor=cursor, page_size=self.default_page_size):
                if dicts:
                    q.put((cursor, list(dicts)))
                else:
                    # still update progress cursor even if page empty
                    q.put((cursor, []))

                if cursor is None:
                    break

            q.put(None)  # sentinel

        def consumer():
            while True:
                item = q.get()
                if item is None:
                    return
                cursor, dicts = item

                if dicts:
                    self._insert_resource_data(db, resource, dicts)

                # persist progress
                db.aql.execute(
                    """
                    UPDATE @key WITH { from: @start_from } IN params
                    """,
                    bind_vars={"key": params_key, "start_from": cursor},
                )

                if cursor is None:
                    db.aql.execute(
                        """
                        UPDATE @key WITH { from: @start_from, fill: @fill } IN params
                        """,
                        bind_vars={"key": params_key, "start_from": None, "fill": False},
                    )
                    return

        with ThreadPoolExecutor(max_workers=2) as ex:
            f_prod = ex.submit(producer)
            f_cons = ex.submit(consumer)
            f_prod.result()
            f_cons.result()

        logging.info("%sCompleted filling %s (pipeline mode).", color, resource)
        return

    # -----------------------
    # Fill using EMInfra (all other resources)
    # -----------------------
    def _fill_resource_using_em_infra(self, resource: str):
        color = colorama_table[resource]
        logging.info("%sFilling resource: %s", color, resource)

        db = self.factory.create_connection()
        params_key = f"fill_{resource}"
        params_collection = db.collection("params")

        # ensure params doc exists
        params_resource = params_collection.get(params_key)
        if params_resource is None:
            params_collection.insert({"_key": params_key, "fill": True, "from": None})
            params_resource = params_collection.get(params_key)

        if not params_resource.get("fill", True):
            logging.info("%sSkipping %s, already filled.", color, resource)
            return

        start_from = params_resource.get("from")
        page_size = self.default_page_size
        generator = self._select_eminfra_generator(resource, start_from, page_size)

        for cursor, dicts in generator:
            if dicts:
                self._insert_resource_data(db, resource, dicts)

            # persist progress
            db.aql.execute(
                """
                UPDATE @key WITH { from: @start_from } IN params
                """,
                bind_vars={"key": params_key, "start_from": cursor},
            )

            logging.info("%sInserted %d records for %s. Next cursor: %s", color, len(dicts) if dicts else 0, resource, cursor)

            if cursor is None:
                logging.info("%sNo more data for %s. Marking as filled.", color, resource)
                db.aql.execute(
                    """
                    UPDATE @key WITH { from: @start_from, fill: @fill } IN params
                    """,
                    bind_vars={"key": params_key, "start_from": None, "fill": False},
                )
                return

    def _select_eminfra_generator(self, resource: str, start_from: str | None, page_size: int):
        """Return the appropriate EMInfra generator for the resource."""
        sf = cast(str | None, start_from)
        if resource in {ResourceEnum.agents.value, ResourceEnum.betrokkenerelaties.value}:
            # these require cursor-based iteration with contactInfo expansion
            return self.eminfra_client.get_resource_by_cursor(resource, sf, page_size, expansion_strings=["contactInfo"])
        base = "identiteit" if resource in {ResourceEnum.toezichtgroepen.value, ResourceEnum.identiteiten.value} else "core"
        res = "bestekrefs" if resource == ResourceEnum.bestekken.value else resource
        return offset_page_generator_get(self.eminfra_client.requester, base, res, page_size, sf)

    # -----------------------
    # Data insertion and transformations
    # -----------------------
    def _insert_resource_data(self, db, resource: str, dicts: Iterable[dict[str, Any]]):
        """
        Dispatch to registered handlers to insert or bulk-import records.
        This keeps behavior identical but separates concerns per resource.
        """
        if handler := self._resource_handlers.get(resource):
            handler(db, dicts)
        else:
            raise NotImplementedError(f"Resource '{resource}' not implemented for insertion.")

    # ----- per-resource handlers -----
    def _handle_assettypes(self, db, dicts: Iterable[dict[str, Any]]):
        collection = db.collection("assettypes")
        docs = [
            {
                "_key": r["uuid"][:8],
                "uuid": r["uuid"],
                "naam": r["naam"],
                "label": r["afkorting"],
                "uri": r["uri"],
                "short_uri": r["korteUri"],
                "definitie": r.get("definitie"),
                "actief": r.get("actief"),
            }
            for r in dicts
        ]
        if docs:
            collection.import_bulk(docs, overwrite=False, on_duplicate="update")

    def _handle_assets(self, db, dicts: Iterable[dict[str, Any]]):
        self._insert_assets(db, dicts)

    def _handle_relatietypes(self, db, dicts: Iterable[dict[str, Any]]):
        collection = db.collection("relatietypes")
        docs = [
            {
                "_key": r["uuid"][:4],
                "uuid": r["uuid"],
                "naam": r["naam"],
                "label": r.get("label"),
                "uri": r.get("uri"),
                "short": None if r.get("uri") is None else r["uri"].split("#")[-1],
                "definitie": r.get("definitie"),
                "actief": r.get("actief", True),
                "gericht": r.get("gericht"),
            }
            for r in dicts
        ]
        if docs:
            collection.import_bulk(docs, overwrite=False, on_duplicate="update")

    def _handle_assetrelaties(self, db, dicts: Iterable[dict[str, Any]]):
        self._insert_asset_relations(db, dicts)

    def _insert_asset_relations(self, db, dicts: Iterable[dict[str, Any]]):
        """Insert assetrelaties documents.

        This was historically named `_insert_asset_relations`. During refactoring this method was
        accidentally removed; `_handle_assetrelaties` still calls it.

        Behavior is unchanged:
        - transform keys
        - derive `_from`, `_to`, `_key`
        - resolve `relatietype_key` via lookup
        - bulk upsert
        """
        collection = db.collection("assetrelaties")
        if self.relatietype_lookup is None:
            self.relatietype_lookup = {rt["uri"]: rt["_key"] for rt in db.collection("relatietypes")}

        docs_to_insert = []
        for raw in dicts:
            try:
                obj = self._transform_keys(raw)
                uri = obj.get("@type")
                obj["_key"] = obj.get("@id", "").split("/")[-1][:36]
                obj["_from"] = "assets/" + obj["RelatieObject_bron"].get("@id", "").split("/")[-1][:36]
                obj["_to"] = "assets/" + obj["RelatieObject_doel"].get("@id", "").split("/")[-1][:36]
                if "AIMDBStatus_isActief" not in obj:
                    obj["AIMDBStatus_isActief"] = True

                relatietype_key = self.relatietype_lookup.get(uri) if uri else None
                if relatietype_key:
                    obj["relatietype_key"] = relatietype_key
                    docs_to_insert.append(obj)
                else:
                    print(f"⚠️ No matching relatietype for URI: {uri}")
            except Exception as e:
                logging.error("Error processing assetrelatie %s: %s", raw.get("@id", "unknown"), e)
                raise

        if docs_to_insert:
            collection.import_bulk(docs_to_insert, overwrite=False, on_duplicate="update")

    def _handle_agents(self, db, dicts: Iterable[dict[str, Any]]):
        collection = db.collection("agents")
        docs = []
        for obj in dicts:
            try:
                obj = self._transform_keys(obj)
                obj["_key"] = obj.get("@id", "").split("/")[-1][:13]
                obj["uuid"] = obj.get("@id", "").split("/")[-1][:36]
                docs.append(obj)
            except Exception as e:
                logging.error("Error processing agent %s: %s", obj.get("@id", "unknown"), e)
                raise
        if docs:
            collection.import_bulk(docs, overwrite=False, on_duplicate="update")

    def _handle_betrokkenerelaties(self, db, dicts: Iterable[dict[str, Any]]):
        collection = db.collection("betrokkenerelaties")
        docs = []
        for obj in dicts:
            try:
                obj = self._transform_keys(obj)
                obj["_key"] = obj.get("@id", "").split("/")[-1][:36]

                bron = obj["RelatieObject_bron"]
                doel = obj["RelatieObject_doel"]

                if bron["@type"] == "http://purl.org/dc/terms/Agent":
                    obj["_from"] = "agents/" + bron.get("@id", "").split("/")[-1][:13]
                else:
                    obj["_from"] = "assets/" + bron.get("@id", "").split("/")[-1][:36]

                obj["_to"] = "agents/" + doel.get("@id", "").split("/")[-1][:13]

                if "AIMDBStatus_isActief" not in obj:
                    obj["AIMDBStatus_isActief"] = True

                if "HeeftBetrokkene_rol" in obj and "/" in obj["HeeftBetrokkene_rol"]:
                    obj["rol"] = obj["HeeftBetrokkene_rol"].split("/")[-1]
                docs.append(obj)
            except Exception as e:
                logging.error("Error processing betrokkenrelatie %s: %s", obj.get("@id", "unknown"), e)
                raise
        if docs:
            collection.import_bulk(docs, overwrite=False, on_duplicate="update")

    def _handle_toezichtgroepen(self, db, dicts: Iterable[dict[str, Any]]):
        collection = db.collection("toezichtgroepen")
        docs = [
            {
                "_key": r["uuid"][:8],
                "uuid": r["uuid"],
                "naam": r["naam"],
                "actiefInterval": r.get("actiefInterval"),
                "actief": self.actief_interval_to_actief(r.get("actiefInterval")),
                "contactFiche": r.get("contactFiche"),
                "omschrijving": r.get("omschrijving"),
                "type": r.get("_type"),
            }
            for r in dicts
        ]
        if docs:
            collection.import_bulk(docs, overwrite=False, on_duplicate="update")

    def _handle_identiteiten(self, db, dicts: Iterable[dict[str, Any]]):
        collection = db.collection("identiteiten")
        docs = [
            {
                "_key": r["uuid"][:8],
                "uuid": r["uuid"],
                "type": r.get("_type"),
                "naam": r.get("naam"),
                "voornaam": r.get("voornaam"),
                "gebruikersnaam": r.get("gebruikersnaam"),
                "systeem": r.get("systeem"),
                "voId": r.get("voId"),
                "bron": r.get("bron"),
                "actief": r.get("actief"),
                "contactFiche": r.get("contactFiche"),
                "gebruikersrechtOrganisaties": r.get("gebruikersrechtOrganisaties"),
            }
            for r in dicts
        ]
        if docs:
            collection.import_bulk(docs, overwrite=False, on_duplicate="update")

    def _handle_beheerders(self, db, dicts: Iterable[dict[str, Any]]):
        collection = db.collection("beheerders")
        docs = [
            {
                "_key": r["uuid"][:8],
                "uuid": r["uuid"],
                "type": r.get("_type"),
                "naam": r.get("naam"),
                "referentie": r.get("referentie"),
                "actiefInterval": r.get("actiefInterval"),
                "actief": self.actief_interval_to_actief(r.get("actiefInterval")),
                "contactFiche": r.get("contactFiche"),
            }
            for r in dicts
        ]
        if docs:
            collection.import_bulk(docs, overwrite=False, on_duplicate="update")

    def _handle_bestekken(self, db, dicts: Iterable[dict[str, Any]]):
        collection = db.collection("bestekken")
        docs = [
            {
                "_key": r["uuid"][:8],
                "uuid": r["uuid"],
                "type": r.get("type"),
                "awvId": r.get("awvId"),
                "eDeltaDossiernummer": r.get("eDeltaDossiernummer"),
                "eDeltaBesteknummer": r.get("eDeltaBesteknummer"),
                "aannemerNaam": r.get("aannemerNaam"),
                "aannemerReferentie": r.get("aannemerReferentie"),
                "actief": r.get("actief"),
            }
            for r in dicts
        ]
        if docs:
            collection.import_bulk(docs, overwrite=False, on_duplicate="update")

    # ----- complex handlers reused from previous refactor -----
    def _insert_assets(self, db, dicts: Iterable[dict[str, Any]]):
        """Transform and upsert assets (+ derived bestekkoppelingen).

        Contract (kept stable):
        - Keys are normalized (namespace buckets + '.' -> '_', recursively)
        - Minimal derived fields are added on the asset document:
          - `_key`, `assettype_key`
          - `wkt`, `geometry` (if geometry is present)
          - `toestand`, `naampad_parts`, `naampad_parent`
          - `toezichtgroep_key`, `toezichter_key`, `beheerder_key`
        - Bestek koppelingen are written as edges in `bestekkoppelingen` with `_from/_to`.

        Notes:
        - This is the hottest part of the pipeline. Keep allocations low and flush in chunks.
        """
        collection = db.collection("assets")
        kopp_collection = db.collection("bestekkoppelingen")

        # lazy-load lookups
        if self.assettype_lookup is None:
            self.assettype_lookup = {at["uri"]: at["_key"] for at in db.collection("assettypes")}
        if self.beheerders_lookup is None:
            self.beheerders_lookup = {b["referentie"]: b["_key"] for b in db.collection("beheerders")}

        docs_batch: list[dict[str, Any]] = []
        kopp_batch: list[dict[str, Any]] = []

        unknown_type_uris = 0
        builder = AssetBuilder(self.assettype_lookup, self.beheerders_lookup, self.transformer)

        def flush_batches():
            if docs_batch:
                collection.import_bulk(docs_batch, overwrite=False, on_duplicate="update")
                self.total_assets_inserted += len(docs_batch)
                self.asset_batch_counter += 1
                if self.asset_batch_counter % 100 == 0:
                    try:
                        db_count = list(db.aql.execute("RETURN LENGTH(FOR a IN assets RETURN 1)"))[0]
                        logging.info("  [progress] assets inserted so far: %d (batches=%d, db_count=%d)",
                                     self.total_assets_inserted, self.asset_batch_counter, db_count)
                    except Exception:
                        logging.info("  [progress] assets inserted so far: %d (batches=%d)",
                                     self.total_assets_inserted, self.asset_batch_counter)
                docs_batch.clear()
            if kopp_batch:
                kopp_collection.import_bulk(kopp_batch, overwrite=False, on_duplicate="update")
                kopp_batch.clear()

        for raw in dicts:
            try:
                built = builder.build(raw)
                if built is None:
                    unknown_type_uris += 1
                    continue
                obj, edges = built
                docs_batch.append(obj)
                kopp_batch.extend(edges)
                if len(docs_batch) >= ASSET_IMPORT_CHUNK_SIZE:
                    flush_batches()

            except Exception as e:
                logging.error("Error processing asset %s: %s", raw.get("@id", "unknown"), e)
                raise

        flush_batches()

        if unknown_type_uris:
            logging.warning("Skipped %d asset(s) with unknown @type (missing in assettypes lookup).", unknown_type_uris)

        try:
            db_count = list(db.aql.execute("RETURN LENGTH(FOR a IN assets RETURN 1)"))[0]
            logging.info("Insert complete. Total assets in DB: %d (cumulative inserted: %d)", db_count, self.total_assets_inserted)
        except Exception:
            logging.info("Insert complete. Total cumulative inserted: %d", self.total_assets_inserted)

    @staticmethod
    def _extract_wkt_from_obj(obj: dict[str, Any]) -> str | None:
        """Backwards-compatible wrapper around :class:`AssetBuilder`."""
        return AssetBuilder._extract_wkt_from_obj(obj)

    @staticmethod
    def _fast_point_wgs84_from_wkt3812(
        wkt_string: str,
        transformer: Transformer,
    ) -> dict[str, Any] | None:
        """Backwards-compatible wrapper around :class:`AssetBuilder`."""
        return AssetBuilder._fast_point_wgs84_from_wkt3812(wkt_string, transformer)

    @staticmethod
    def to_short_uri(object_uri: str) -> str:
        """Convert a full URI to a short prefixed form. Mirrors original logic."""
        if object_uri == "http://purl.org/dc/terms/Agent":
            return "dcmi:Agent"
        if "/ns/" in object_uri:
            shorter_uri = object_uri.split("/ns/")[1]
            if object_uri.startswith("https://wegenenverkeer."):
                return shorter_uri
            prefix = object_uri.split("://", 1)[1].split(".")[0]
            return f"{prefix}:{shorter_uri}"
        return object_uri

    @staticmethod
    def _transform_keys(data: dict[str, Any]) -> dict[str, Any]:
        """Transform keys.

        Semantics (must remain identical):
        - At top-level (depth==0): split namespace 'ns:field' into nested dict: result['ns'][field] = value
        - Replace '.' with '_' in field names
        - Recurses inside lists and dicts
        """

        def process(obj: Any, depth: int = 0) -> Any:
            # fast paths
            if isinstance(obj, list):
                return [process(i, depth) for i in obj]
            if not isinstance(obj, dict):
                return obj

            result: dict[str, Any] = {}

            for key, value in obj.items():
                value = process(value, depth + 1)

                if depth == 0:
                    colon = key.find(":")
                    if colon != -1:
                        ns = key[:colon]
                        field = key[colon + 1 :]
                        if "." in field:
                            field = field.replace(".", "_")
                        bucket = result.get(ns)
                        if bucket is None:
                            bucket = {}
                            result[ns] = bucket
                        bucket[field] = value
                        continue

                    # no namespace key at top-level
                    if "." in key:
                        result[key.replace(".", "_")] = value
                    else:
                        result[key] = value
                    continue

                # nested levels: drop namespace prefix if present, replace '.'
                colon = key.find(":")
                clean_key = key[colon + 1 :] if colon != -1 else key
                if "." in clean_key:
                    clean_key = clean_key.replace(".", "_")
                result[clean_key] = value

            return result

        return process(data)

    def actief_interval_to_actief(self, actief_interval: dict[str, Any] | None) -> bool:
        """Return True when the interval indicates active now, else False."""
        if not actief_interval:
            return False
        van = actief_interval.get("van")
        tot = actief_interval.get("tot")
        if van is None:
            return False
        van_date = datetime.fromisoformat(van).astimezone(UTC)
        now = datetime.now(UTC)
        if van_date < now:
            if tot is None:
                return True
            tot_date = datetime.fromisoformat(tot).astimezone(UTC)
            if tot_date > now:
                return True
        return False

    # -----------------------
    # Cleanup
    # -----------------------
    def _removed_fill_params(self, db):
        """Remove all params docs that start with 'fill_'."""
        db.aql.execute(
            """
            FOR doc IN params
                FILTER LIKE(doc._key, "fill_%", true)
                REMOVE doc IN params
            """
        )
