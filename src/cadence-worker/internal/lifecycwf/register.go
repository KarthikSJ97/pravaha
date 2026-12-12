package lifecycwf

import (
	"go.uber.org/cadence/activity"
	"go.uber.org/cadence/worker"
	"go.uber.org/cadence/workflow"
)

// Register attaches CompactWorkflow, RetentionWorkflow, and activities.
func Register(w worker.Worker, acts *Activities) {
	if acts == nil {
		acts = &Activities{}
	}
	w.RegisterWorkflowWithOptions(CompactWorkflow, workflow.RegisterOptions{Name: CompactWorkflowName})
	w.RegisterWorkflowWithOptions(RetentionWorkflow, workflow.RegisterOptions{Name: RetentionWorkflowName})
	w.RegisterActivityWithOptions(acts.PlanCompact, activity.RegisterOptions{Name: "CompactPlan"})
	w.RegisterActivityWithOptions(acts.PlanRetention, activity.RegisterOptions{Name: "RetentionPlan"})
	w.RegisterActivityWithOptions(acts.Submit, activity.RegisterOptions{Name: SubmitName})
}
