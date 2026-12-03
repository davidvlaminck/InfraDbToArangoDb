import json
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
            # Debug: dump full page to JSON file
            try:
                import json as _json
                dump_path = f"/tmp/kilo/feed_page_{feed_name}_{page_num}.json"
                import os
                os.makedirs("/tmp/kilo", exist_ok=True)
                with open(dump_path, "w", encoding="utf-8") as f:
                    _json.dump(feed_page, f, default=lambda o: getattr(o, "__dict__", str(o)), indent=2, ensure_ascii=False)
                logging.info(f"    Dumped page to {dump_path}")
            except Exception as e:
                logging.warning(f"    Failed to dump page: {e}")
            page_creations, page_modifications, page_deletions = self._process_feed_page(
                feed_page, checkpoint_event_uuid if pages_processed == 1 else None
            )

            creations.update(page_creations)
            modifications.update(page_modifications)
            deletions.update(page_deletions)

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

        # Determine checkpoint updated timestamp (if checkpoint present on this page)
        checkpoint_updated = None
        if checkpoint_event_uuid:
            for entry in feed_page.entries:
                if entry.id == checkpoint_event_uuid:
                    checkpoint_updated = getattr(entry, 'updated', None)
                    break

        for entry in feed_page.entries:
            # Skip the checkpoint entry itself
            if checkpoint_event_uuid and entry.id == checkpoint_event_uuid:
                continue

            # Only process entries more recent than the checkpoint
            if checkpoint_updated is not None:
                entry_updated = getattr(entry, 'updated', None)
                if entry_updated is not None and not (entry_updated > checkpoint_updated):
                    continue

            resource_uuids = self._extract_resource_uuids(entry)
            event_type = self._classify_event(entry)

            target = None
            if event_type == 'creation':
                target = creations
            elif event_type == 'modification':
                target = modifications
            elif event_type == 'deletion':
                target = deletions

            if target is not None:
                target.update(resource_uuids)

        return creations, modifications, deletions

    def _extract_resource_uuids(self, entry) -> set[str]:
        content = entry.content
        if hasattr(content, '__dict__'):
            content = content.__dict__
        if isinstance(content, str):
            try:
                content = json.loads(content)
            except (json.JSONDecodeError, TypeError):
                return set()
        if isinstance(content, dict):
            content = content.get('value', content)
        if hasattr(content, '__dict__'):
            content = content.__dict__
        if isinstance(content, dict):
            content = content.get('value', content) if 'value' in content else content
        if not isinstance(content, dict):
            return set()
        uuids = None
        for key in ('uuids', 'agent-uuids', 'betrokkene-relatie-uuids', 'relation-uuids', 'asset-uuids'):
            if key in content:
                uuids = content.get(key)
                break
        if uuids is None:
            for v in content.values():
                if isinstance(v, list) and v and all(isinstance(x, str) and '-' in x for x in v):
                    uuids = v
                    break
        if not isinstance(uuids, (list, tuple, set)):
            return set()
        return {u[:36] for u in uuids if isinstance(u, str)}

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
            else:
                return 'modification'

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