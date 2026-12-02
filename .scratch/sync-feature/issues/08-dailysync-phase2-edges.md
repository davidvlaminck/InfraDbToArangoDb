# 08: Implement DailySyncStep - Phase 2 (Edges)

**What to build:** Phase 2 of DailySyncStep (parallel assetrelaties + betrokkenerelaties):
- Runs after phase 1 completes successfully
- Reads checkpoints from params (sync_assetrelaties, sync_betrokkenerelaties)
- Collects events for both relation types in parallel
- Fetches changed relation objects in batches
- For each relation:
  - If deletion event: hard delete edge document from ArangoDB
  - Else: upsert using existing InitialFillStep._handle_assetrelaties and _handle_betrokkenerelaties
- Updates checkpoints in params after successful upsert

**Blocked by:** 07-dailysync-phase1-nodes

**Status:** ready-for-agent

- [ ] Phase 2: parallel sync of assetrelaties and betrokkenerelaties
- [ ] Hard delete edges on deletion events
- [ ] Upsert using existing handlers
- [ ] Updates sync_<resource> checkpoints
- [ ] Handles missing referenced nodes gracefully
- [ ] Integration test with mocked data