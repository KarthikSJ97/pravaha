package ping

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/mock"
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

func TestWorkflowRetriesActivity(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(Workflow)
	env.RegisterActivity(Activity)
	attempts := 0
	env.OnActivity(Activity, mock.Anything).Return(func(ctx context.Context) (string, error) {
		_ = ctx
		attempts++
		if attempts == 1 {
			return "", fmt.Errorf("transient")
		}
		return Result, nil
	})
	env.ExecuteWorkflow(Workflow)
	if !env.IsWorkflowCompleted() {
		t.Fatalf("workflow error: %v", env.GetWorkflowError())
	}
	var got string
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatal(err)
	}
	if got != Result || attempts != 2 {
		t.Fatalf("got %q attempts %d", got, attempts)
	}
}

func TestWorkflowFailsAfterRetries(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(Workflow)
	env.RegisterActivity(Activity)
	env.OnActivity(Activity, mock.Anything).Return("", fmt.Errorf("permanent"))
	env.ExecuteWorkflow(Workflow)
	if env.GetWorkflowError() == nil {
		t.Fatal("expected failure after retries")
	}
}

func TestResumeProbeWorkflow(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(ResumeProbeWorkflow)
	env.RegisterActivity(Activity)
	env.ExecuteWorkflow(ResumeProbeWorkflow)
	if !env.IsWorkflowCompleted() {
		t.Fatalf("workflow error: %v", env.GetWorkflowError())
	}
	var got string
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatal(err)
	}
	if got != "resumed:pong:pong" {
		t.Fatalf("got %q", got)
	}
}
