package ping

import (
	"context"
	"time"

	"go.uber.org/cadence/activity"
	"go.uber.org/cadence/worker"
	"go.uber.org/cadence/workflow"
)

const (
	WorkflowName       = "PingWorkflow"
	ResumeWorkflowName = "ResumeProbeWorkflow"
	ActivityName       = "PingActivity"
	Result             = "pong"
	ResumeSleep        = 20 * time.Second
)

func pingActivityOptions() workflow.ActivityOptions {
	return workflow.ActivityOptions{
		ScheduleToStartTimeout: 30 * time.Second,
		StartToCloseTimeout:    10 * time.Second,
		RetryPolicy: &workflow.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumAttempts:    3,
		},
	}
}

// Workflow is a slice-2 skeleton so the worker starts pollers (Cadence skips empty workers).
func Workflow(ctx workflow.Context) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, pingActivityOptions())
	var out string
	err := workflow.ExecuteActivity(ctx, Activity).Get(ctx, &out)
	return out, err
}

// ResumeProbeWorkflow pings, sleeps, then pings again so a worker restart can land mid-flight.
func ResumeProbeWorkflow(ctx workflow.Context) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, pingActivityOptions())
	var first, second string
	if err := workflow.ExecuteActivity(ctx, Activity).Get(ctx, &first); err != nil {
		return "", err
	}
	if err := workflow.Sleep(ctx, ResumeSleep); err != nil {
		return "", err
	}
	if err := workflow.ExecuteActivity(ctx, Activity).Get(ctx, &second); err != nil {
		return "", err
	}
	return "resumed:" + first + ":" + second, nil
}

// Activity returns a fixed pong; no side effects.
func Activity(ctx context.Context) (string, error) {
	_ = ctx
	return Result, nil
}

// Register attaches PingWorkflow, ResumeProbeWorkflow, and PingActivity.
func Register(w worker.Worker) {
	w.RegisterWorkflowWithOptions(Workflow, workflow.RegisterOptions{Name: WorkflowName})
	w.RegisterWorkflowWithOptions(ResumeProbeWorkflow, workflow.RegisterOptions{Name: ResumeWorkflowName})
	w.RegisterActivityWithOptions(Activity, activity.RegisterOptions{Name: ActivityName})
}
