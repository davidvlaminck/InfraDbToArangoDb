# 05: Create Feed Event Collector for Sync

**What to build:** Event collector classes (similar to PostGIS pattern) that:
- For each resource (assets, agents, assetrelaties, betrokkenerelaties): collect events from checkpoint to latest
- Parse feed pages, extract UUIDs per event type
- Handle event types: creation, modification, deletion
- Deduplicate UUIDs across event types
- Return dict: {event_type: set(uuids)}

**Blocked by:** 04-feedproxy-binary-search

**Status:** ready-for-agent

- [ ] Base FeedEventsCollector class
- [ ] AssetFeedEventsCollector (handles all asset event types)
- [ ] AgentFeedEventsCollector
- [ ] AssetRelatieFeedEventsCollector
- [ ] BetrokkeneRelatieFeedEventsCollector
- [ ] Unit tests with mocked feed pages