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


@dataclass
class BatchCollectionResult:
    """Result of collecting a single batch of feed pages."""
    result: EventCollectionResult
    next_page: int
    new_checkpoint_uuid: Optional[str]
    new_checkpoint_updated: Optional[str]
    reached_end: bool

    def summary(self) -> str:
        return (
            f"{self.result.summary()}, next_page={self.next_page}, "
            f"checkpoint={self.new_checkpoint_uuid}, reached_end={self.reached_end}"
        )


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

    def collect_batch(
        self,
        feed_name: str,
        checkpoint_event_uuid: Optional[str],
        checkpoint_page: int = 0,
        batch_pages: int = 20,
        checkpoint_updated: Optional[str] = None,
        start_page: Optional[int] = None,
    ) -> BatchCollectionResult:
        """
        Collect a single window of up to ``batch_pages`` feed pages.

        Pages are fetched in increasing page-number order (newest -> oldest).
        When ``start_page`` is given the batch resumes from that exact page and
        the checkpoint UUID/timestamp is only used to skip already-processed
        entries on the first page. Otherwise the start page is resolved from the
        checkpoint via :meth:`FeedproxyPagination.get_page_range`.

        The new checkpoint is the entry with the latest ``updated`` timestamp
        among all entries processed in this batch, so a crash mid-batch
        reprocesses at most ``batch_pages`` pages on the next run.

        Args:
            feed_name: Name of the feed (e.g. 'assets', 'agents').
            checkpoint_event_uuid: Event UUID to start after (exclusive), or None.
            checkpoint_page: Page number from the stored checkpoint.
            batch_pages: Maximum number of pages to collect in this batch.
            checkpoint_updated: The ``updated`` timestamp of the checkpoint
                entry, used to skip already-processed entries when the
                checkpoint is mid-page.
            start_page: Explicit page to start from. When provided, binary
                search is skipped and this page is used directly.

        Returns:
            BatchCollectionResult with the collected events, the next page to
            resume from, the new checkpoint UUID/timestamp and whether the end
            of the feed was reached.
        """
        latest_page = self.pagination._get_latest_page(feed_name)
        if start_page is not None:
            resolved_start = start_page
        elif checkpoint_event_uuid:
            page_range = self.pagination.get_page_range(
                feed_name=feed_name,
                checkpoint_event_uuid=checkpoint_event_uuid,
                checkpoint_page=checkpoint_page,
            )
            resolved_start = page_range.start_page
        else:
            resolved_start = latest_page

        end_page = min(resolved_start + batch_pages - 1, latest_page)
        reached_end = end_page >= latest_page

        logging.info(
            f"  Collecting batch for {feed_name}: pages {resolved_start}..{end_page} "
            f"(latest={latest_page})"
        )

        creations = set()
        modifications = set()
        deletions = set()

        latest_uuid: Optional[str] = None
        latest_updated: Optional[str] = None
        pages_processed = 0

        for page_num, feed_page in self.pagination.iterate_pages(
            feed_name=feed_name,
            start_page=resolved_start,
            end_page=end_page,
        ):
            pages_processed += 1
            page_creations, page_modifications, page_deletions = self._process_feed_page(
                feed_page,
                checkpoint_event_uuid if pages_processed == 1 else None,
                checkpoint_updated if pages_processed == 1 else None,
            )
            creations.update(page_creations)
            modifications.update(page_modifications)
            deletions.update(page_deletions)

            page_uuid, page_updated = self._latest_entry_on_page(feed_page)
            if page_uuid is not None and self._is_newer(page_updated, latest_updated):
                latest_uuid = page_uuid
                latest_updated = page_updated

        next_page = end_page + 1
        result = EventCollectionResult(
            creations=creations,
            modifications=modifications,
            deletions=deletions,
        )
        batch = BatchCollectionResult(
            result=result,
            next_page=next_page,
            new_checkpoint_uuid=latest_uuid,
            new_checkpoint_updated=latest_updated,
            reached_end=reached_end,
        )
        logging.info(f"  Collected batch for {feed_name}: {batch.summary()} (pages={pages_processed})")
        return batch

    @staticmethod
    def _latest_entry_on_page(feed_page) -> tuple[Optional[str], Optional[str]]:
        """Return the (id, updated) of the entry with the latest ``updated`` timestamp."""
        latest_uuid: Optional[str] = None
        latest_updated: Optional[str] = None
        for entry in feed_page.entries or []:
            updated = getattr(entry, "updated", None)
            if FeedEventCollector._is_newer(updated, latest_updated):
                latest_uuid = entry.id
                latest_updated = updated
        return latest_uuid, latest_updated

    @staticmethod
    def _is_newer(candidate: Optional[str], current: Optional[str]) -> bool:
        """Return True if ``candidate`` is a newer timestamp than ``current``."""
        if candidate is None:
            return False
        if current is None:
            return True
        return candidate > current

    def _process_feed_page(
        self,
        feed_page,
        checkpoint_event_uuid: Optional[str],
        checkpoint_updated: Optional[str] = None,
    ) -> tuple[set, set, set]:
        """Process a single feed page and extract UUIDs by event type."""
        creations = set()
        modifications = set()
        deletions = set()

        if not feed_page.entries:
            return creations, modifications, deletions

        # Determine checkpoint updated timestamp (if checkpoint present on this page)
        if checkpoint_updated is None and checkpoint_event_uuid:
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

    def collect_batch(
        self,
        feed_name: str,
        checkpoint: dict,
        batch_pages: int = 20,
        start_page: Optional[int] = None,
    ):
        """Collect a single batch for one resource using its stored checkpoint."""
        collector = self.create_collector(feed_name)
        return collector.collect_batch(
            feed_name=feed_name,
            checkpoint_event_uuid=checkpoint.get('event_uuid'),
            checkpoint_page=checkpoint.get('page', 0) or 0,
            batch_pages=batch_pages,
            checkpoint_updated=checkpoint.get('updated'),
            start_page=start_page,
        )
