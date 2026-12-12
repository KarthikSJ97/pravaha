package replaywf

import (
	"time"

	"go.uber.org/cadence/workflow"
)

// Workflow plans isolated replay namespaces then publishes the dataset (ADR 0019).
func Workflow(ctx workflow.Context, in Input) (Result, error) {
	var acts *Activities
	planCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ScheduleToStartTimeout: time.Minute,
		StartToCloseTimeout:    30 * time.Second,
		RetryPolicy: &workflow.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumAttempts:    3,
		},
	})
	var planned Result
	if err := workflow.ExecuteActivity(planCtx, acts.Plan, in).Get(planCtx, &planned); err != nil {
		return Result{}, err
	}

	pubCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ScheduleToStartTimeout: time.Minute,
		StartToCloseTimeout:    10 * time.Minute,
		HeartbeatTimeout:       30 * time.Second,
		RetryPolicy: &workflow.RetryPolicy{
			InitialInterval: time.Second,
			MaximumAttempts: 1,
		},
	})
	var published Result
	if err := workflow.ExecuteActivity(pubCtx, acts.Publish, in).Get(pubCtx, &published); err != nil {
		return planned, err
	}
	return published, nil
}
