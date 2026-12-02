# 03: Create CaptureCheckpointsStep Class

**What to build:** New class `CaptureCheckpointsStep` that:
- Runs after CREATE_DB, before INITIAL_FILL
- For each of 4 resources (assets, agents, assetrelaties, betrokkenerelaties):
  - Calls `feedproxy/feed/{resource}` with page_num=-1 to get latest page
  - Extracts latest event UUID and page number from response
  - Stores in `params` collection as `sync_<resource>` document with fields: `page`, `event_uuid`, `last_sync` (null initially)

**Blocked by:** 01-add-dbstep-enum

**Status:** ready-for-agent

- [ ] Class created with execute() method
- [ ] Uses EMInfraClient.feed_service.get_feedproxy_page()
- [ ] Creates params documents for all 4 sync resources
- [ ] Handles API errors with retry logic
- [ ] Unit test with mocked feedproxy response