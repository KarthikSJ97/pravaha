package lifecycwf

import (
	"time"

	"go.uber.org/cadence/workflow"
)

func activityOpts(ctx workflow.Context, startToClose time.Duration) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ScheduleToStartTimeout: time.Minute,
		StartToCloseTimeout:    startToClose,
		HeartbeatTimeout:       2 * time.Minute,
		RetryPolicy: &workflow.RetryPolicy{
			InitialInterval:    2 * time.Second,
			BackoffCoefficient: 2,
			MaximumAttempts:    2,
		},
	})
}

// CompactWorkflow inventories Silver/Gold, then optionally compact-applies one partition.
func CompactWorkflow(ctx workflow.Context, in Input) (Result, error) {
	var acts *Activities
	planCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ScheduleToStartTimeout: time.Minute,
		StartToCloseTimeout:    30 * time.Second,
		RetryPolicy: &workflow.RetryPolicy{
			InitialInterval: time.Second,
			MaximumAttempts: 3,
		},
	})
	var planned Result
	if err := workflow.ExecuteActivity(planCtx, acts.PlanCompact, in).Get(planCtx, &planned); err != nil {
		return Result{}, err
	}

	submitCtx := activityOpts(ctx, 30*time.Minute)
	var inv JobResult
	if err := workflow.ExecuteActivity(submitCtx, acts.Submit, SubmitInput{
		Kind:  "compact-inventory",
		Input: in,
	}).Get(submitCtx, &inv); err != nil {
		return planned, err
	}
	out := planned
	out.Jobs = []JobResult{inv}
	if !in.Apply {
		return out, nil
	}
	var applied JobResult
	if err := workflow.ExecuteActivity(submitCtx, acts.Submit, SubmitInput{
		Kind:  "compact-apply",
		Input: in,
	}).Get(submitCtx, &applied); err != nil {
		out.Jobs = append(out.Jobs, applied)
		return out, err
	}
	out.Jobs = append(out.Jobs, applied)
	out.Apply = true
	return out, nil
}

// RetentionWorkflow dry-runs (default) or applies bounded delete of original parts.
func RetentionWorkflow(ctx workflow.Context, in Input) (Result, error) {
	var acts *Activities
	planCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ScheduleToStartTimeout: time.Minute,
		StartToCloseTimeout:    30 * time.Second,
		RetryPolicy: &workflow.RetryPolicy{
			InitialInterval: time.Second,
			MaximumAttempts: 3,
		},
	})
	var planned Result
	if err := workflow.ExecuteActivity(planCtx, acts.PlanRetention, in).Get(planCtx, &planned); err != nil {
		return Result{}, err
	}
	submitCtx := activityOpts(ctx, 10*time.Minute)
	var got JobResult
	if err := workflow.ExecuteActivity(submitCtx, acts.Submit, SubmitInput{
		Kind:  "retention",
		Input: in,
	}).Get(submitCtx, &got); err != nil {
		return planned, err
	}
	planned.Jobs = []JobResult{got}
	planned.Apply = in.Apply
	return planned, nil
}
