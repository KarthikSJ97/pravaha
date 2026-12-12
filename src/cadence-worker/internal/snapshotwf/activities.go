package snapshotwf

import "context"

// Activities is injected by the worker (stateless for slice 8).
type Activities struct{}

func (a *Activities) Plan(ctx context.Context, in Input) (Result, error) {
	_ = ctx
	return Plan(in)
}

func (a *Activities) Check(ctx context.Context, in Input) (Result, error) {
	_ = ctx
	planned, err := Plan(in)
	if err != nil {
		return Result{}, err
	}
	return Check(in, planned)
}
