package replaywf

import (
	"go.uber.org/cadence/activity"
	"go.uber.org/cadence/worker"
	"go.uber.org/cadence/workflow"
)

// Register attaches ReplayWorkflow and its activities.
func Register(w worker.Worker, acts *Activities) {
	if acts == nil {
		acts = &Activities{}
	}
	w.RegisterWorkflowWithOptions(Workflow, workflow.RegisterOptions{Name: WorkflowName})
	w.RegisterActivityWithOptions(acts.Plan, activity.RegisterOptions{Name: PlanName})
	w.RegisterActivityWithOptions(acts.Publish, activity.RegisterOptions{Name: PublishName})
}
