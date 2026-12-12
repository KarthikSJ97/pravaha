package reconcilwf

import "context"

// Activities holds the lake root for ReconcileCheck.
type Activities struct {
	HDFSRoot string
}

func (a *Activities) hdfsRoot(in Input) string {
	if in.HDFSRoot != "" {
		return in.HDFSRoot
	}
	if a != nil && a.HDFSRoot != "" {
		return a.HDFSRoot
	}
	return "/hdfs"
}

// Plan is ReconcilePlan.
func (a *Activities) Plan(ctx context.Context, in Input) (Result, error) {
	_ = ctx
	return Plan(in)
}

// Check is ReconcileCheck: read DQ reports, ETL manifests, and sink batches.
func (a *Activities) Check(ctx context.Context, in Input) (Result, error) {
	_ = ctx
	planned, err := Plan(in)
	if err != nil {
		return Result{}, err
	}
	return Evaluate(a.hdfsRoot(in), planned)
}
