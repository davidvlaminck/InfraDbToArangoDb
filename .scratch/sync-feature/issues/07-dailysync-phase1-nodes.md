# 07: Implement DailySyncStep - Phase 1 (Nodes)

**What to build:** DailySyncStep class with phase 1 (parallel assets + agents):
- Reads checkpoints from params (sync_assets, sync_agents)
- Collects events for assets and agents in parallel
- Fetches changed objects in batches (1000 UUIDs)
- Upserts using existing InitialFillStep._handle_assets and _handle_agents logic
- Updates checkpoints in params after successful upsert
- Handles deletions: fetched objects have isActief=false

**Blocked by:** 03-capture-checkpoints-step, 05-feed-event-collector, 06-sync-batch-fetcher

**Status:** ready-for-agent

- [ ] DailySyncStep class with execute() method
- [ ] Phase 1: parallel sync of assets and agents
- [ ] Uses import_bulk(overwrite=False, on_duplicate='update')
- [ ] Updates sync_<resource> checkpoints in params
- [ ] Retries failed batches indefinitely
- [ ] Integration test with mocked EMInfra/ArangoDB