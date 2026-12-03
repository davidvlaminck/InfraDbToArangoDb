import logging
from typing import Iterator, Optional
from dataclasses import dataclass

from utils.eminfra_client import EMInfraClient


@dataclass
class FeedPageRange:
    """Represents a range of feed pages to process."""
    start_page: int
    end_page: int
    checkpoint_event_uuid: Optional[str]


class FeedproxyPagination:
    """Handles feedproxy pagination with binary search for checkpoint."""

    def __init__(self, eminfra_client: EMInfraClient, max_retries: int = 10, retry_base_delay: float = 30.0):
        self.eminfra_client = eminfra_client
        self.max_retries = max_retries
        self.retry_base_delay = retry_base_delay

    def get_page_range(self, feed_name: str, checkpoint_event_uuid: Optional[str], checkpoint_page: int = 0) -> FeedPageRange:
        """
        Get the range of pages to process from checkpoint to latest.

        Uses binary search to find the page containing the checkpoint event_uuid.

        Args:
            feed_name: Name of the feed (e.g., 'assets', 'agents')
            checkpoint_event_uuid: The event UUID to find, or None to sync from beginning
            checkpoint_page: The page number from the stored checkpoint (0 if unknown)

        Returns:
            FeedPageRange with start_page, end_page, and checkpoint_event_uuid
        """
        if not checkpoint_event_uuid:
            logging.info(f"  No checkpoint for {feed_name}, syncing from latest event")
            return FeedPageRange(start_page=1, end_page=self._get_latest_page(feed_name), checkpoint_event_uuid=None)

        latest_page = self._get_latest_page(feed_name)
        logging.info(f"  Latest page for {feed_name}: {latest_page}")

        if checkpoint_page > 0 and checkpoint_page <= latest_page:
            found_page = self._binary_search_checkpoint(feed_name, checkpoint_event_uuid, checkpoint_page, latest_page)
            if found_page:
                logging.info(f"  Found checkpoint on page {found_page}")
                return FeedPageRange(start_page=found_page, end_page=latest_page, checkpoint_event_uuid=checkpoint_event_uuid)

        logging.warning(f"  Checkpoint not found in expected range for {feed_name}, syncing from latest event")
        raise RuntimeError(f"Checkpoint not found for {feed_name}; refusing full resync")

    def _get_latest_page(self, feed_name: str) -> int:
        """Find the actual last page number via binary search."""
        import time
        
        # First, find an upper bound that returns 400/out of bounds
        high = 1
        while True:
            try:
                self.eminfra_client.feed_service.get_feedproxy_page(
                    feed_name=feed_name,
                    page_num=high,
                    page_size=100
                )
                high *= 2
            except Exception as e:
                if 'out of bounds' in str(e) or '400' in str(e):
                    break
                # Other error, just use this as upper bound
                break
        
        # Binary search between 1 and high-1
        low = 1
        last_valid = 1
        while low <= high:
            mid = (low + high) // 2
            try:
                feed_page = self.eminfra_client.feed_service.get_feedproxy_page(
                    feed_name=feed_name,
                    page_num=mid,
                    page_size=100
                )
                if feed_page.entries:
                    last_valid = mid
                    low = mid + 1
                else:
                    high = mid - 1
            except Exception as e:
                if 'out of bounds' in str(e) or '400' in str(e):
                    high = mid - 1
                else:
                    # Other error, treat as invalid
                    high = mid - 1
        
        logging.info(f"  Last page for {feed_name}: {last_valid}")
        return last_valid

    def _binary_search_checkpoint(self, feed_name: str, checkpoint_event_uuid: str, low: int, high: int) -> Optional[int]:
        """
        Binary search to find the page containing the checkpoint event_uuid.

        Args:
            feed_name: Name of the feed
            checkpoint_event_uuid: Event UUID to find
            low: Lower bound page (inclusive)
            high: Upper bound page (inclusive)

        Returns:
            Page number containing the checkpoint, or None if not found
        """
        import time

        while low <= high:
            mid = (low + high) // 2
            logging.debug(f"  Binary search: checking page {mid} (range {low}-{high})")

            try:
                feed_page = self.eminfra_client.feed_service.get_feedproxy_page(
                    feed_name=feed_name,
                    page_num=mid,
                    page_size=100
                )

                if not feed_page.entries:
                    logging.debug(f"  Page {mid} has no entries, searching lower")
                    high = mid - 1
                    continue

                page_first_event = feed_page.entries[0].id

                if page_first_event == checkpoint_event_uuid:
                    return mid

                # Broaden: checkpoint may be any entry on the page
                if any(e.id == checkpoint_event_uuid for e in feed_page.entries):
                    return mid

                if self._is_event_newer(page_first_event, checkpoint_event_uuid):
                    logging.debug(f"  Page {mid} event is newer than checkpoint, searching higher")
                    low = mid + 1
                else:
                    logging.debug(f"  Page {mid} event is older than checkpoint, searching lower")
                    high = mid - 1

            except Exception as e:
                delay = self.retry_base_delay
                logging.warning(f"  Binary search page {mid} failed: {e}. Retrying in {delay:.0f}s...")
                time.sleep(delay)

        return None

    def _is_event_newer(self, event_a: str, event_b: str) -> bool:
        """
        Compare two event UUIDs to determine which is newer.
        Uses string comparison as UUIDs are time-ordered (version 1 UUIDs).
        """
        return event_a > event_b

    def _extract_page_number(self, feed_page_id: str) -> int:
        """Extract page number from feed page ID (URL)."""
        try:
            parts = feed_page_id.rstrip('/').split('/')
            return int(parts[-1])
        except (ValueError, IndexError):
            logging.warning(f"  Could not extract page number from feed page ID: {feed_page_id}")
            return 1

    def iterate_pages(self, feed_name: str, start_page: int, end_page: int) -> Iterator[tuple[int, object]]:
        """
        Iterate through feed pages from start_page to end_page (inclusive).

        Yields:
            (page_number, feed_page) tuples
        """
        import time

        for page_num in range(start_page, end_page + 1):
            last_exception = None
            for attempt in range(1, self.max_retries + 1):
                try:
                    feed_page = self.eminfra_client.feed_service.get_feedproxy_page(
                        feed_name=feed_name,
                        page_num=page_num,
                        page_size=100
                    )
                    yield page_num, feed_page
                    break
                except Exception as e:
                    last_exception = e
                    delay = self.retry_base_delay * (2 ** (attempt - 1))
                    logging.warning(
                        f"  Page {page_num} attempt {attempt}/{self.max_retries} failed: {e}. "
                        f"Retrying in {delay:.0f}s..."
                    )
                    if attempt < self.max_retries:
                        time.sleep(delay)
            else:
                raise RuntimeError(
                    f"Failed to fetch page {page_num} for {feed_name} after {self.max_retries} attempts"
                ) from last_exception