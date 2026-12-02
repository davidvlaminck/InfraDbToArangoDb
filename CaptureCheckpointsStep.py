import logging
import time
from typing import Dict, Any
from Enums import ResourceEnum, DBStep
from GenericDbFunctions import set_db_step


class CaptureCheckpointsStep:
    """Captures feedproxy checkpoints before initial fill."""

    SYNC_RESOURCES = [
        ResourceEnum.assets,
        ResourceEnum.agents,
        ResourceEnum.assetrelaties,
        ResourceEnum.betrokkenerelaties,
    ]

    def __init__(self, factory, eminfra_client, max_retries: int = 10, retry_base_delay: float = 30.0):
        self.factory = factory
        self.eminfra_client = eminfra_client
        self.max_retries = max_retries
        self.retry_base_delay = retry_base_delay

    def execute(self):
        db = self.factory.create_connection()
        logging.info("[1] Capturing feedproxy checkpoints...")

        for resource in self.SYNC_RESOURCES:
            self._capture_checkpoint_for_resource(db, resource)

        logging.info("[1] All checkpoints captured successfully")
        set_db_step(db, step=DBStep.INITIAL_FILL)

    def _capture_checkpoint_for_resource(self, db, resource: ResourceEnum):
        feed_name = resource.value
        logging.info(f"  Capturing checkpoint for {feed_name}...")

        feed_page = self._get_latest_feed_page(feed_name)

        if not feed_page.entries:
            logging.warning(f"  No entries found in latest feed page for {feed_name}")
            event_uuid = None
            page_number = 0
        else:
            latest_entry = feed_page.entries[0]
            event_uuid = latest_entry.id
            page_number = self._extract_page_number(feed_page.id)
            logging.info(f"  Latest event for {feed_name}: {event_uuid} (page {page_number})")

        self._save_checkpoint(db, feed_name, page_number, event_uuid)

    def _get_latest_feed_page(self, feed_name: str):
        """Get the latest feedproxy page with retry logic."""
        last_exception = None
        for attempt in range(1, self.max_retries + 1):
            try:
                return self.eminfra_client.feed_service.get_feedproxy_page(
                    feed_name=feed_name,
                    page_num=-1,
                    page_size=1
                )
            except Exception as e:
                last_exception = e
                delay = self.retry_base_delay * (2 ** (attempt - 1))
                logging.warning(
                    f"  Attempt {attempt}/{self.max_retries} failed for {feed_name}: {e}. "
                    f"Retrying in {delay:.0f}s..."
                )
                if attempt < self.max_retries:
                    time.sleep(delay)

        raise RuntimeError(
            f"Failed to get latest feed page for {feed_name} after {self.max_retries} attempts"
        ) from last_exception

    def _extract_page_number(self, feed_page_id: str) -> int:
        """Extract page number from feed page ID (URL)."""
        try:
            parts = feed_page_id.rstrip('/').split('/')
            return int(parts[-1])
        except (ValueError, IndexError):
            logging.warning(f"  Could not extract page number from feed page ID: {feed_page_id}")
            return 0

    def _save_checkpoint(self, db, feed_name: str, page_number: int, event_uuid: str | None):
        """Save checkpoint to params collection."""
        params_col = db.collection('params')
        doc = {
            '_key': f'sync_{feed_name}',
            'page': page_number,
            'event_uuid': event_uuid,
            'last_sync': None
        }
        params_col.insert(doc, overwrite=True)
        logging.info(f"  Saved checkpoint for {feed_name}: page={page_number}, event_uuid={event_uuid}")