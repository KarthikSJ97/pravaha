package ping

import (
	"context"
	"time"

	"go.uber.org/cadence/activity"
	"go.uber.org/cadence/worker"
	"go.uber.org/cadence/workflow"
)

const (
	WorkflowName = "PingWorkflow"
	ActivityName = "PingActivity"
	Result       = "pong"
)

// Workflow is a slice-2 skeleton so the worker starts pollers (Cadence skips empty workers).
func Workflow(ctx workflow.Context) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ScheduleToStartTimeout: 10 * time.Second,
		StartToCloseTimeout:    10 * time.Second,
	})
	var out string
	err := workflow.ExecuteActivity(ctx, Activity).Get(ctx, &out)
	return out, err
}

// Activity returns a fixed pong; no side effects.
func Activity(ctx context.Context) (string, error) {
	_ = ctx
	return Result, nil
}

// Register attaches PingWorkflow / PingActivity on the worker task list.
func Register(w worker.Worker) {
	w.RegisterWorkflowWithOptions(Workflow, workflow.RegisterOptions{Name: WorkflowName})
	w.RegisterActivityWithOptions(Activity, activity.RegisterOptions{Name: ActivityName})
}
