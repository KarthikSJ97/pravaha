package sparkwf

import (
	"time"

	"go.uber.org/cadence/workflow"
)

// Workflow plans then submits existing Spark ETL jobs (ADR 0020).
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

	submitCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ScheduleToStartTimeout: time.Minute,
		StartToCloseTimeout:    30 * time.Minute,
		HeartbeatTimeout:       2 * time.Minute,
		RetryPolicy: &workflow.RetryPolicy{
			InitialInterval:    10 * time.Second,
			BackoffCoefficient: 2,
			MaximumAttempts:    2,
		},
	})
	hdfs := in.HDFSRoot
	if hdfs == "" {
		hdfs = "/hdfs"
	}
	out := planned
	out.Jobs = make([]JobResult, 0, len(planned.Jobs))
	for _, job := range planned.Jobs {
		var got JobResult
		err := workflow.ExecuteActivity(submitCtx, acts.Submit, SubmitInput{
			RunID:      planned.RunID,
			IngestDate: planned.IngestDate,
			PathPrefix: planned.PathPrefix,
			HDFSRoot:   hdfs,
			JobID:      job.JobID,
		}).Get(submitCtx, &got)
		if err != nil {
			return out, err
		}
		if got.CheckpointPath == "" {
			got.CheckpointPath = job.CheckpointPath
		}
		if got.ManifestPath == "" {
			got.ManifestPath = job.ManifestPath
		}
		if got.Script == "" {
			got.Script = job.Script
		}
		out.Jobs = append(out.Jobs, got)
	}
	return out, nil
}
