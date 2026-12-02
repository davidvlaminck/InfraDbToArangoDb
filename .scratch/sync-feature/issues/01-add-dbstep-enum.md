# 01: Add DBStep Enum Values

**What to build:** Add new pipeline step enum values to `Enums.py`:
- `CAPTURE_CHECKPOINTS = "0b_capture_checkpoints"` (after CREATE_DB, before INITIAL_FILL)
- `CREATE_DERIVED_DATA = "5_create_derived_data"` (renamed from SYNC)
- `DAILY_SYNC = "5a_daily_sync"` (after CREATE_DERIVED_DATA, infinite loop)

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] Enum values added with correct ordering
- [ ] Existing `SYNC` value renamed to `CREATE_DERIVED_DATA`
- [ ] Pipeline controller recognizes new steps