package reconcilwf

import (
	"time"

	"go.uber.org/cadence/workflow"
)

// Workflow plans lake paths then reads Spark DQ + sink/ETL manifests (ADR 0021).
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

	checkCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ScheduleToStartTimeout: time.Minute,
		StartToCloseTimeout:    2 * time.Minute,
		RetryPolicy: &workflow.RetryPolicy{
			InitialInterval:    2 * time.Second,
			BackoffCoefficient: 2,
			MaximumAttempts:    3,
		},
	})
	var got Result
	if err := workflow.ExecuteActivity(checkCtx, acts.Check, in).Get(checkCtx, &got); err != nil {
		return planned, err
	}
	return got, nil
}
