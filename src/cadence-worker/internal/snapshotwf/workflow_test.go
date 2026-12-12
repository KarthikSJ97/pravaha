package snapshotwf

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"go.uber.org/cadence/testsuite"
)

func TestWorkflowPlanAndCheck(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(Workflow)
	acts := &Activities{}
	env.RegisterActivity(acts.Plan)
	env.RegisterActivity(acts.Check)

	env.OnActivity(acts.Check, mock.Anything, mock.Anything).Return(Result{
		Region: DefaultRegion, Present: false, SnapshotTopic: "pravaha.osm.raw.snapshot",
	}, nil).Once()

	env.ExecuteWorkflow(Workflow, Input{})
	if !env.IsWorkflowCompleted() {
		t.Fatalf("workflow error: %v", env.GetWorkflowError())
	}
	var got Result
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatal(err)
	}
	if got.Region != DefaultRegion {
		t.Fatalf("%+v", got)
	}
}

func TestWorkflowInvalidRegion(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(Workflow)
	acts := &Activities{}
	env.RegisterActivity(acts.Plan)
	env.RegisterActivity(acts.Check)
	env.ExecuteWorkflow(Workflow, Input{Region: "NO"})
	if env.GetWorkflowError() == nil {
		t.Fatal("expected plan failure")
	}
}
