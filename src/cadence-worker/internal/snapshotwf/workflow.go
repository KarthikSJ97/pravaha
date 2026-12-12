package snapshotwf

import (
	"time"

	"go.uber.org/cadence/workflow"
)

// Workflow records OSM snapshot bootstrap contract (ADR 0023). It does not download.
func Workflow(ctx workflow.Context, in Input) (Result, error) {
	var acts *Activities
	opts := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ScheduleToStartTimeout: time.Minute,
		StartToCloseTimeout:    30 * time.Second,
		RetryPolicy: &workflow.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumAttempts:    3,
		},
	})
	var planned Result
	if err := workflow.ExecuteActivity(opts, acts.Plan, in).Get(opts, &planned); err != nil {
		return Result{}, err
	}
	var got Result
	if err := workflow.ExecuteActivity(opts, acts.Check, in).Get(opts, &got); err != nil {
		return planned, err
	}
	return got, nil
}
