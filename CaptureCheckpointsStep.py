import logging
import time
from typing import Dict, Any
from Enums import ResourceEnum, DBStep
from GenericDbFunctions import set_db_step
from FeedproxyPagination import FeedproxyPagination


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
        self.pagination = FeedproxyPagination(eminfra_client, max_retries, retry_base_delay)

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

        # Get the page range from beginning to latest
        page_range = self.pagination.get_page_range(feed_name, checkpoint_event_uuid=None, checkpoint_page=0)

        if page_range.end_page < 1:
            logging.warning(f"  No pages found for {feed_name}")
            event_uuid = None
            page_number = 0
        else:
            # Get the first entry on the LAST page (newest overall)
            feed_page = self._get_feed_page(feed_name, page_range.end_page)
            if not feed_page.entries:
                logging.warning(f"  No entries found on last page ({page_range.end_page}) for {feed_name}")
                event_uuid = None
                page_number = page_range.end_page
            else:
                latest_entry = feed_page.entries[0]  # First entry on last page = newest overall
                event_uuid = latest_entry.id
                event_updated = latest_entry.updated
                event_type = latest_entry._type
                page_number = page_range.end_page
                logging.info(f"  Latest event for {feed_name}:")
                logging.info(f"    UUID: {event_uuid}")
                logging.info(f"    Updated: {event_updated}")
                logging.info(f"    Type: {event_type}")
                logging.info(f"    Page: {page_number}")

        self._save_checkpoint(db, feed_name, page_number, event_uuid)

    def _get_feed_page(self, feed_name: str, page_num: int):
        """Get a specific feed page with retry logic."""
        last_exception = None
        for attempt in range(1, self.max_retries + 1):
            try:
                return self.eminfra_client.feed_service.get_feedproxy_page(
                    feed_name=feed_name,
                    page_num=page_num,
                    page_size=100
                )
            except Exception as e:
                last_exception = e
                delay = self.retry_base_delay * (2 ** (attempt - 1))
                logging.warning(
                    f"  Attempt {attempt}/{self.max_retries} failed for {feed_name} page {page_num}: {e}. "
                    f"Retrying in {delay:.0f}s..."
                )
                if attempt < self.max_retries:
                    time.sleep(delay)

        raise RuntimeError(
            f"Failed to get feed page {page_num} for {feed_name} after {self.max_retries} attempts"
        ) from last_exception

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