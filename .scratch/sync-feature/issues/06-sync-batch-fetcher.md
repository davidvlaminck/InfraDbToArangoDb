# 06: Implement Sync Batch Fetcher (EMSON)

**What to build:** Batch fetcher that:
- Takes list of UUIDs (max 1000 per batch, API limit)
- Calls EMSON search endpoint with UUID filter for assets/agents/assetrelaties/betrokkenerelaties
- Returns transformed objects ready for upsert
- Handles pagination if more than 1000 UUIDs
- Retries on network errors with exponential backoff

**Blocked by:** 05-feed-event-collector

**Status:** ready-for-agent

- [ ] Batch fetch function for assets
- [ ] Batch fetch function for agents (with contactInfo expansion)
- [ ] Batch fetch function for assetrelaties
- [ ] Batch fetch function for betrokkenerelaties
- [ ] Exponential backoff retry logic
- [ ] Unit tests with mocked EMSON responses