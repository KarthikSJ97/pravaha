package cworker

import "testing"

func TestOptionsDefault(t *testing.T) {
	opts := Options(0)
	if opts.MaxConcurrentActivityExecutionSize != 10 {
		t.Fatalf("got %d", opts.MaxConcurrentActivityExecutionSize)
	}
	opts = Options(7)
	if opts.MaxConcurrentActivityExecutionSize != 7 {
		t.Fatalf("got %d", opts.MaxConcurrentActivityExecutionSize)
	}
}

func TestNewRequiresArgs(t *testing.T) {
	if _, err := New(nil, "pravaha", "pravaha-lifecycle", Options(10), nil, nil, nil, nil); err == nil {
		t.Fatal("expected nil service error")
	}
}
