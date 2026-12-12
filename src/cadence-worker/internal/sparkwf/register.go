package sparkwf

import (
	"go.uber.org/cadence/activity"
	"go.uber.org/cadence/worker"
	"go.uber.org/cadence/workflow"
)

// Register attaches SparkETLWorkflow and its activities.
func Register(w worker.Worker, acts *Activities) {
	if acts == nil {
		acts = &Activities{}
	}
	w.RegisterWorkflowWithOptions(Workflow, workflow.RegisterOptions{Name: WorkflowName})
	w.RegisterActivityWithOptions(acts.Plan, activity.RegisterOptions{Name: PlanName})
	w.RegisterActivityWithOptions(acts.Submit, activity.RegisterOptions{Name: SubmitName})
}
