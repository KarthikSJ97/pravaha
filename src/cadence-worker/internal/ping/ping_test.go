package ping

import (
	"context"
	"testing"

	"go.uber.org/cadence/testsuite"
)

func TestActivity(t *testing.T) {
	got, err := Activity(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got != Result {
		t.Fatalf("got %q", got)
	}
}

func TestWorkflow(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(Workflow)
	env.RegisterActivity(Activity)
	env.ExecuteWorkflow(Workflow)
	if !env.IsWorkflowCompleted() {
		t.Fatalf("workflow error: %v", env.GetWorkflowError())
	}
	var got string
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatal(err)
	}
	if got != Result {
		t.Fatalf("got %q", got)
	}
}
