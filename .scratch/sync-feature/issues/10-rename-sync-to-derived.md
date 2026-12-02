# 10: Rename SYNC Step to CREATE_DERIVED_DATA

**What to build:** Rename existing SYNC step functionality:
- In DBPipelineController: rename _run_sync() to _run_create_derived_data()
- Update step transition: after APPLY_CONSTRAINTS → CREATE_DERIVED_DATA (was SYNC)
- Keep existing AQL execution: create_instal_root_assets.aql and update_instal_root_technieken.aql
- This step runs after each daily sync completes (in DAILY_SYNC loop)

**Blocked by:** 01-add-dbstep-enum

**Status:** ready-for-agent

- [ ] Method renamed in DBPipelineController
- [ ] Step transition updated in run() loop
- [ ] Existing AQL execution preserved
- [ ] Called from DAILY_SYNC after each sync cycle