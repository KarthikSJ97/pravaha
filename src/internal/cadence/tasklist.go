package cadence

// FrontendService is the YARPC outbound name for Cadence frontend (TChannel).
const FrontendService = "cadence-frontend"

// DefaultTaskList is the shared Phase 5 task list (ADR 0018).
const DefaultTaskList = "pravaha-lifecycle"

// DefaultClientName is the TChannel/YARPC client identity for Pravaha workers.
const DefaultClientName = "pravaha-cadence-worker"
