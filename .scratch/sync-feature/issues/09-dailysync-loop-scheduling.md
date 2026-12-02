# 09: Implement DailySyncStep - Infinite Loop & Scheduling

**What to build:** Complete DailySyncStep with infinite loop:
- After phase 1 and 2 complete, runs CREATE_DERIVED_DATA logic (recreate instal roots)
- Sleeps for configured interval_hours (default 24h)
- Optionally respects pause_window (03:00-07:30) like PostGIS
- Logs sync status: last_run, next_run, duration, records_processed
- Updates sync_status document in params for monitoring
- Graceful shutdown handling (SIGTERM)

**Blocked by:** 08-dailysync-phase2-edges

**Status:** ready-for-agent

- [ ] Infinite loop with configurable sleep
- [ ] Pause window support (optional)
- [ ] Sync status tracking in params
- [ ] Graceful shutdown on SIGTERM
- [ ] Comprehensive logging
- [ ] Integration test for full cycle