import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import datetime
from zoneinfo import ZoneInfo

from utils.eminfra_client import EMInfraClient
from API.clients.emson import EMSONClient
from API.auth.enums import AuthType, Environment
from ArangoDBConnectionFactory import ArangoDBConnectionFactory
from CreateDBStep import CreateDBStep
from CreateIndicesStep import CreateIndicesStep
from CaptureCheckpointsStep import CaptureCheckpointsStep
from Enums import DBStep, ResourceEnum
from ExtraFillStep import ExtraFillStep
from GenericDbFunctions import get_db_step, set_db_step
from InitialFillStep import InitialFillStep
from SyncBatchFetcher import SyncBatchFetcher
from FeedEventCollector import FeedEventCollectorFactory
from FeedproxyPagination import FeedproxyPagination


class DBPipelineController:
    """Manages the linear DB pipeline from initial fill to final syncing process."""
    def __init__(self, settings_path: Path, auth_type=AuthType.JWT, env=Environment.PRD, cookie: str | None = None):
        self.settings = self.load_settings(settings_path)
        factory, eminfra_client, emson_client = self.settings_to_clients(auth_type=auth_type, env=env, cookie=cookie)

        self.factory = factory
        self.eminfra_client = eminfra_client
        self.emson_client = emson_client

        self.pipeline_connection = None
        self.test_connection()

        self.feed_resources = {ResourceEnum.assets, ResourceEnum.assetrelaties,
                               ResourceEnum.betrokkenerelaties, ResourceEnum.agents}

        self.fill_resource_groups = [
            [ResourceEnum.assettypes, ResourceEnum.relatietypes, ResourceEnum.toezichtgroepen, ResourceEnum.bestekken,
             ResourceEnum.identiteiten, ResourceEnum.beheerders],
            [ResourceEnum.assetrelaties, ResourceEnum.assets, ResourceEnum.agents, ResourceEnum.betrokkenerelaties,]
        ]

    def settings_to_clients(self, auth_type, env, cookie: str | None = None) -> tuple[ArangoDBConnectionFactory, EMInfraClient, EMSONClient]:
        # Environment.value is a string like 'prd' (historically this used to be a 1-tuple).
        env_key = env.value[0] if isinstance(env.value, tuple) else env.value
        db_settings = self.settings['databases'][str(env_key)]

        eminfra_client = EMInfraClient(env=env, auth_type=auth_type, cookie=cookie)
        emson_client = EMSONClient(env=env, auth_type=auth_type, cookie=cookie)

        db_name = db_settings['database']
        username = db_settings['user']
        password = db_settings['password']
        hosts = db_settings.get('hosts')
        if isinstance(hosts, str):
            hosts = [hosts]
        elif not hosts:
            hosts = ['http://127.0.0.1:8529']
        factory = ArangoDBConnectionFactory(db_name, username, password, hosts=hosts)

        return factory, eminfra_client, emson_client

    @staticmethod
    def load_settings(settings_path: Path) -> dict[str, object]:
        import json
        with open(settings_path, 'r') as file:
            return json.load(file)

    def get_sync_settings(self) -> dict:
        """Get sync configuration with defaults."""
        defaults = {
            "enabled": True,
            "interval_hours": 24,
            "batch_size": 1000,
            "max_retries": 10,
            "retry_base_delay_seconds": 30
        }
        sync_config = self.settings.get("sync", {})
        # Merge with defaults
        return {**defaults, **sync_config}

    def run(self):
        db = self.factory.create_connection()
        while True:
            try:
                current_step = get_db_step(db)
                logging.info(f"Current DB step: {current_step}")
                if current_step is None or current_step == DBStep.CREATE_DB:
                    logging.info("[0] Creating the database...")
                    self._create_db()
                elif current_step == DBStep.CAPTURE_CHECKPOINTS:
                    logging.info("[1] Capturing feedproxy checkpoints...")
                    self._run_capture_checkpoints()
                elif current_step == DBStep.INITIAL_FILL:
                    logging.info("[2] Filling the database...")
                    self._run_fill()
                elif current_step == DBStep.EXTRA_DATA_FILL:
                    logging.info("[3] Do some additional filling...")
                    self._run_extra_fill()
                elif current_step == DBStep.CREATE_INDEXES:
                    logging.info("[4] Adding indices and graphs...")
                    self._run_indices()
                elif current_step == DBStep.APPLY_CONSTRAINTS:
                    logging.info("[5] Applying constraints...")
                    self._run_constraints()
                elif current_step == DBStep.DAILY_SYNC:
                    logging.info("[6] Running daily sync...")
                    self._run_daily_sync()
                elif current_step == DBStep.CREATE_DERIVED_DATA:
                    logging.info("[7] Creating derived data (instal roots, technieken)...")
                    self._run_create_derived_data()
                elif current_step == DBStep.CREATE_BACKUP:
                    logging.info("[8] Creating backup...")
                    self._run_backup()
                elif current_step == DBStep.SLEEP:
                    logging.info("[9] Sleeping before next sync cycle...")
                    self._run_sleep()
                elif current_step == DBStep.STOP:
                    logging.info("[9] Stopping...")
                    # Add finished_at document to params collection
                    try:
                        params_col = db.collection('params')
                        # Use Europe/Brussels timezone for the finished timestamp (CET/CEST)
                        tz = ZoneInfo("Europe/Brussels")
                        now_dt = datetime.datetime.now(tz)

                        # ISO format with offset
                        now = now_dt.isoformat()
                        params_col.insert({'_key': 'finished_at', 'value': now}, overwrite=True)
                        try:
                            tzname = now_dt.tzname()
                        except Exception:
                            tzname = None
                        try:
                            offset = now_dt.utcoffset()
                            offset_s = str(offset)
                        except Exception:
                            offset_s = None
                        logging.info(f"Added finished_at to params collection: {now} (tz: {tzname}, offset: {offset_s})")
                    except Exception as e:
                        logging.error(f"Failed to add finished_at to params collection: {e}")
                        continue
                    break
            except Exception as e:
                logging.error(f"Error during DB pipeline execution: {e}", exc_info=True)
                time.sleep(10)

    def _create_db(self):
        step_runner = CreateDBStep(self.factory)
        step_runner.execute()
        set_db_step(self.pipeline_connection, step=DBStep.CAPTURE_CHECKPOINTS)

    def _run_fill(self):
        # determine max attempts (default 10)
        try:
            max_attempts = int(self.settings.get("max_group_attempts", 10)) if isinstance(self.settings, dict) else 10
        except Exception:
            max_attempts = 10

        step_runner = InitialFillStep(
            self.factory,
            eminfra_client=self.eminfra_client,
            emson_client=self.emson_client,
            max_group_attempts=max_attempts,
        )
        # Let exceptions propagate so the outer run() loop can handle/backoff/retry
        step_runner.execute(fill_resource_groups=self.fill_resource_groups)
        set_db_step(self.pipeline_connection, step=DBStep.EXTRA_DATA_FILL)

    def _run_extra_fill(self):
        step_runner = ExtraFillStep(self.factory, eminfra_client=self.eminfra_client)
        step_runner.execute()
        set_db_step(self.pipeline_connection, step=DBStep.CREATE_INDEXES)

    def _run_indices(self):
        step_runner = CreateIndicesStep(self.factory)
        step_runner.execute()
        set_db_step(self.pipeline_connection, step=DBStep.APPLY_CONSTRAINTS)

    def _run_constraints(self):
        logging.debug("Constraints are currently handled in the CreateIndicesStep.")
        set_db_step(self.pipeline_connection, step=DBStep.DAILY_SYNC)

    def _run_create_derived_data(self):
        logging.info("[7] Adding additional assets/attributes, for example root elements")
        db = self.factory.create_connection()
        self._add_additional_content(db)
        set_db_step(self.pipeline_connection, step=DBStep.CREATE_BACKUP)

    def _run_capture_checkpoints(self):
        """Capture feedproxy checkpoints before initial fill."""
        sync_settings = self.get_sync_settings()
        step_runner = CaptureCheckpointsStep(
            self.factory,
            self.eminfra_client,
            max_retries=sync_settings.get("max_retries", 10),
            retry_base_delay=sync_settings.get("retry_base_delay_seconds", 30.0),
        )
        step_runner.execute()

    def _run_daily_sync(self):
        """Run daily feedproxy sync loop: collect events from checkpoint to latest, fetch objects, upsert into ArangoDB."""
        sync_settings = self.get_sync_settings()
        interval_hours = sync_settings.get("interval_hours", 24)
        batch_size = sync_settings.get("batch_size", 1000)
        max_retries = sync_settings.get("max_retries", 10)
        retry_base_delay = sync_settings.get("retry_base_delay_seconds", 30.0)

        resources = ['assets', 'agents', 'assetrelaties', 'betrokkenerelaties']

        for attempt in range(1, max_retries + 1):
            try:
                logging.info(f"Daily sync attempt {attempt}/{max_retries}")

                # Get checkpoints from params collection
                db = self.factory.create_connection()
                params = db.collection('params')
                checkpoints = {}
                for resource in resources:
                    doc = params.get(f'sync_{resource}')
                    if doc:
                        checkpoints[resource] = {'event_uuid': doc.get('event_uuid'), 'page': doc.get('page')}

                logging.info(f"Starting daily sync for resources: {resources}")
                logging.info(f"Checkpoints: {checkpoints}")

                pagination = FeedproxyPagination(self.eminfra_client)
                factory = FeedEventCollectorFactory(self.eminfra_client, pagination)
                fetcher = SyncBatchFetcher(
                    self.factory,
                    self.eminfra_client,
                    self.emson_client,
                    batch_size=batch_size,
                    max_workers=10,
                )

                # Phase 1: assets + agents (parallel)
                phase1_resources = ['assets', 'agents']
                logging.info("Phase 1: syncing assets + agents")
                phase1_checkpoints = {r: checkpoints.get(r, {}) for r in phase1_resources}
                phase1_results = factory.collect_all(phase1_checkpoints, resources=phase1_resources)
                for resource, result in phase1_results.items():
                    logging.info(f"  {resource}: {result.summary()}")
                fetcher.process_events(phase1_results, db)

                # Phase 2: assetrelaties + betrokkenerelaties (parallel, after phase 1)
                phase2_resources = ['assetrelaties', 'betrokkenerelaties']
                logging.info("Phase 2: syncing assetrelaties + betrokkenerelaties")
                phase2_checkpoints = {r: checkpoints.get(r, {}) for r in phase2_resources}
                phase2_results = factory.collect_all(phase2_checkpoints, resources=phase2_resources)
                for resource, result in phase2_results.items():
                    logging.info(f"  {resource}: {result.summary()}")
                fetcher.process_events(phase2_results, db)

                results = {**phase1_results, **phase2_results}

                # Update checkpoints to latest event UUIDs
                pagination = FeedproxyPagination(self.eminfra_client)
                for resource in resources:
                    latest_page = pagination._get_latest_page(resource)
                    if latest_page:
                        feed_page = self.eminfra_client.feed_service.get_feedproxy_page(
                            feed_name=resource, page_num=latest_page, page_size=100
                        )
                        if feed_page.entries:
                            latest_uuid = feed_page.entries[0].id
                            params.update({
                                '_key': f'sync_{resource}',
                                'event_uuid': latest_uuid,
                                'page': latest_page,
                                'last_sync': datetime.datetime.now(datetime.timezone.utc).isoformat(),
                            })
                            logging.info(f"Updated checkpoint for {resource}: page={latest_page}, uuid={latest_uuid}")

                logging.info("Daily sync complete. Transitioning to CREATE_DERIVED_DATA.")
                set_db_step(self.pipeline_connection, step=DBStep.CREATE_DERIVED_DATA)
                return

            except Exception as e:
                delay = retry_base_delay * (2 ** (attempt - 1))
                logging.error(f"Daily sync attempt {attempt} failed: {e}")
                if attempt < max_retries:
                    logging.info(f"Retrying in {delay:.1f} seconds...")
                    time.sleep(delay)
                else:
                    logging.error(f"Daily sync failed after {max_retries} attempts. Giving up.")
                    raise

    def _run_sleep(self):
        """Sleep before next daily sync cycle."""
        sync_settings = self.get_sync_settings()
        interval_hours = sync_settings.get("interval_hours", 24)
        sleep_seconds = interval_hours * 3600
        logging.info(f"[8] Sleeping {interval_hours}h ({sleep_seconds}s) before next daily sync.")
        time.sleep(sleep_seconds)
        set_db_step(self.pipeline_connection, step=DBStep.DAILY_SYNC)

    def _run_backup(self):
        import subprocess, sys
        script = Path(__file__).parent / "scripts" / "backup_arangodb.py"
        subprocess.run([sys.executable, str(script)], check=True)
        set_db_step(self.pipeline_connection, step=DBStep.SLEEP)

    def _add_additional_content(self, db):
        self._create_instal_root_assets(db)
        self._update_instal_root_technieken(db)

    def _create_instal_root_assets(self, db):
        """Create root installation assets for each unique root name in naampad_parts."""
        aql_path = Path(__file__).parent / "create_instal_root_assets.aql"
        if not aql_path.exists():
            logging.error(f"AQL file not found: {aql_path}")
            return

        with open(aql_path, 'r') as f:
            aql = f.read()

        try:
            result = list(db.aql.execute(aql))
            count = result[0] if result else 0
            logging.info(f"✅ Created/updated {count} root installation assets (Instal)")
        except Exception as e:
            logging.error(f"Failed to create root installation assets: {e}")
            raise

    def _update_instal_root_technieken(self, db):
        """Update root installation assets with technieken attribute based on name."""
        aql_path = Path(__file__).parent / "update_instal_root_technieken.aql"
        if not aql_path.exists():
            logging.error(f"AQL file not found: {aql_path}")
            return

        with open(aql_path, 'r') as f:
            aql = f.read()

        try:
            result = list(db.aql.execute(aql))
            count = result[0] if result else 0
            logging.info(f"✅ Updated technieken for {count} root installation assets")
        except Exception as e:
            logging.error(f"Failed to update technieken for root installation assets: {e}")
            raise

    def test_connection(self):
        try:
            db = self.factory.create_connection()
            self.pipeline_connection = db
            logging.info(f"✅ Successfully connected to database: {db.name}. Interact with it at http://localhost:8529")
        except Exception as e:
            logging.error(f"❌ Failed to connect to database: {e}")
            raise e

    def close(self) -> None:
        """Close all HTTP sessions and ArangoDB client connections.

        Each DBPipelineController creates an ArangoClient (which holds one
        requests.Session) and two JWTRequester instances (each extending
        requests.Session).  If these are not explicitly closed the underlying
        sockets/file-descriptors leak.  In the long-running loop runner a new
        controller is created every iteration, so this method must be called
        when the controller is no longer needed.
        """
        for attr in ("eminfra_client", "emson_client"):
            requester = getattr(self, attr, None)
            if requester is not None and hasattr(requester.requester, "close"):
                try:
                    requester.requester.close()
                except Exception as e:
                    logging.warning(f"Error closing requester for {attr}: {e}")
        try:
            self.factory.close()
        except Exception as e:
            logging.warning(f"Error closing ArangoDB client: {e}")
