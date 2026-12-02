# 11: Integrate Pipeline Steps in DBPipelineController

**What to build:** Wire up new pipeline steps in DBPipelineController.run():
- Add CAPTURE_CHECKPOINTS case after CREATE_DB
- Add CREATE_DERIVED_DATA case (replaces SYNC)
- Add DAILY_SYNC case after CREATE_DERIVED_DATA
- Pass factory, eminfra_client to new step constructors
- Ensure proper step transitions

**Blocked by:** 01-add-dbstep-enum, 03-capture-checkpoints-step, 09-dailysync-loop-scheduling, 10-rename-sync-to-derived

**Status:** ready-for-agent

- [ ] run() loop handles all new step enum values
- [ ] Step constructors receive correct dependencies
- [ ] Transitions: CREATE_DB → CAPTURE_CHECKPOINTS → INITIAL_FILL → ... → CREATE_DERIVED_DATA → DAILY_SYNC → CREATE_BACKUP → STOP
- [ ] Error handling and logging for new steps