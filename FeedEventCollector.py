import logging
from typing import Iterator, Optional
from dataclasses import dataclass
from collections import defaultdict

from utils.eminfra_client import EMInfraClient
from FeedproxyPagination import FeedproxyPagination, FeedPageRange


@dataclass
class EventCollectionResult:
    """Result of event collection for a resource."""
    creations: set[str]
    modifications: set[str]
    deletions: set[str]

    def all_uuids(self) -> set[str]:
        return self.creations | self.modifications | self.deletions

    def has_changes(self) -> bool:
        return bool(self.creations or self.modifications or self.deletions)

    def summary(self) -> str:
        return f"creations={len(self.creations)}, modifications={len(self.modifications)}, deletions={len(self.deletions)}"


class FeedEventCollector:
    """Collects feed events for a resource from checkpoint to latest."""

    def __init__(self, eminfra_client: EMInfraClient, pagination: FeedproxyPagination):
        self.eminfra_client = eminfra_client
        self.pagination = pagination

    def collect_events(
        self,
        feed_name: str,
        checkpoint_event_uuid: Optional[str],
        checkpoint_page: int = 0
    ) -> EventCollectionResult:
        """
        Collect all events from checkpoint to latest.

        Args:
            feed_name: Name of the feed (e.g., 'assets', 'agents')
            checkpoint_event_uuid: The event UUID to start from (exclusive), or None for full sync
            checkpoint_page: The page number from the stored checkpoint

        Returns:
            EventCollectionResult with sets of UUIDs per event type
        """
        page_range = self.pagination.get_page_range(
            feed_name=feed_name,
            checkpoint_event_uuid=checkpoint_event_uuid,
            checkpoint_page=checkpoint_page
        )

        logging.info(f"  Collecting events for {feed_name} from page {page_range.start_page} to {page_range.end_page}")

        creations = set()
        modifications = set()
        deletions = set()
        seen_uuids = set()  # For deduplication

        pages_processed = 0
        total_entries = 0
        for page_num, feed_page in self.pagination.iterate_pages(
            feed_name=feed_name,
            start_page=page_range.start_page,
            end_page=page_range.end_page
        ):
            pages_processed += 1
            entry_count = len(feed_page.entries) if feed_page.entries else 0
            total_entries += entry_count
            logging.info(f"    Page {page_num}: {entry_count} entries (cumulative: {total_entries})")
            page_creations, page_modifications, page_deletions = self._process_feed_page(
                feed_page, checkpoint_event_uuid if pages_processed == 1 else None
            )

            # Deduplicate across pages
            for uuid in page_creations:
                if uuid not in seen_uuids:
                    creations.add(uuid)
                    seen_uuids.add(uuid)
            for uuid in page_modifications:
                if uuid not in seen_uuids:
                    modifications.add(uuid)
                    seen_uuids.add(uuid)
            for uuid in page_deletions:
                if uuid not in seen_uuids:
                    deletions.add(uuid)
                    seen_uuids.add(uuid)

            if pages_processed % 50 == 0:
                logging.info(f"    Processed {pages_processed} pages...")

        result = EventCollectionResult(
            creations=creations,
            modifications=modifications,
            deletions=deletions
        )

        logging.info(f"  Collected events for {feed_name}: {result.summary()} (pages={pages_processed}, total_entries={total_entries})")
        return result

    def _process_feed_page(self, feed_page, checkpoint_event_uuid: Optional[str]) -> tuple[set, set, set]:
        """Process a single feed page and extract UUIDs by event type."""
        creations = set()
        modifications = set()
        deletions = set()

        if not feed_page.entries:
            return creations, modifications, deletions

        for entry in feed_page.entries:
            # Skip entries before checkpoint (only on first page)
            if checkpoint_event_uuid and entry.id == checkpoint_event_uuid:
                continue

            event_type = self._classify_event(entry)

            if event_type == 'creation':
                creations.add(entry.id)
            elif event_type == 'modification':
                modifications.add(entry.id)
            elif event_type == 'deletion':
                deletions.add(entry.id)

        return creations, modifications, deletions

    def _classify_event(self, entry) -> str:
        """
        Classify event based on entry content.

        For relations: RELATIE_VERWIJDERD -> deletion, everything else -> modification (upsert).
        For assets/agents: deletion if deleted flag or Delete type, otherwise modification.
        Creation vs modification distinction is unnecessary since upsert with overwrite=True handles both.
        """
        # Check entry _type for RELATIE_VERWIJDERD (relation deletion) or other delete markers
        if hasattr(entry, '_type') and entry._type:
            entry_type = str(entry._type).upper()
            if entry_type == 'RELATIE_VERWIJDERD':
                return 'deletion'

        # Default to modification (will be upserted with overwrite=True)
        return 'modification'


class AssetFeedEventCollector(FeedEventCollector):
    """Event collector for assets feed."""
    pass


class AgentFeedEventCollector(FeedEventCollector):
    """Event collector for agents feed."""
    pass


class AssetRelatieFeedEventCollector(FeedEventCollector):
    """Event collector for assetrelaties feed."""
    pass


class BetrokkeneRelatieFeedEventCollector(FeedEventCollector):
    """Event collector for betrokkenerelaties feed."""
    pass


class FeedEventCollectorFactory:
    """Factory for creating resource-specific event collectors."""

    COLLECTORS = {
        'assets': AssetFeedEventCollector,
        'agents': AgentFeedEventCollector,
        'assetrelaties': AssetRelatieFeedEventCollector,
        'betrokkenerelaties': BetrokkeneRelatieFeedEventCollector,
    }

    def __init__(self, eminfra_client: EMInfraClient, pagination: FeedproxyPagination):
        self.eminfra_client = eminfra_client
        self.pagination = pagination

    def create_collector(self, feed_name: str) -> FeedEventCollector:
        """Create collector for the given feed name."""
        collector_class = self.COLLECTORS.get(feed_name, FeedEventCollector)
        return collector_class(self.eminfra_client, self.pagination)

    def collect_all(
        self,
        checkpoints: dict[str, dict],
        resources: Optional[list[str]] = None
    ) -> dict[str, EventCollectionResult]:
        """
        Collect events for multiple resources.

        Args:
            checkpoints: Dict of {feed_name: {event_uuid, page}} from params collection
            resources: Optional list of resources to collect (default: all)

        Returns:
            Dict of {feed_name: EventCollectionResult}
        """
        if resources is None:
            resources = list(self.COLLECTORS.keys())

        results = {}
        for resource in resources:
            checkpoint = checkpoints.get(resource, {})
            checkpoint_uuid = checkpoint.get('event_uuid')
            checkpoint_page = checkpoint.get('page', 0)

            collector = self.create_collector(resource)
            results[resource] = collector.collect_events(
                feed_name=resource,
                checkpoint_event_uuid=checkpoint_uuid,
                checkpoint_page=checkpoint_page
            )

        return results