# 02: Add Sync Configuration to Settings

**What to build:** Add `sync` section to `settings_arangodb.json` with:
- `enabled: true`
- `interval_hours: 24`
- `batch_size: 1000`
- `max_retries: 10`
- `retry_base_delay_seconds: 30`
- `pause_window: {start: "03:00", end: "07:30"}` (optional, like PostGIS)

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] Settings file updated with sync configuration
- [ ] DBPipelineController reads sync settings
- [ ] Default values work when section missing