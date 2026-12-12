package reconcilwf

import (
	"fmt"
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

	in := Input{RunID: "cadence-spark-a", IngestDate: "2026-12-12"}
	env.OnActivity(acts.Check, mock.Anything, mock.Anything).Return(Result{
		RunID:      "cadence-spark-a",
		IngestDate: "2026-12-12",
		PathPrefix: "pravaha",
		Passed:     true,
		Jobs: []JobResult{{
			JobID:  JobBronzeToSilver,
			Passed: true,
		}},
	}, nil).Once()

	env.ExecuteWorkflow(Workflow, in)
	if !env.IsWorkflowCompleted() {
		t.Fatalf("workflow error: %v", env.GetWorkflowError())
	}
	var got Result
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatal(err)
	}
	if !got.Passed {
		t.Fatalf("%+v", got)
	}
}

func TestWorkflowRetriesCheck(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(Workflow)
	acts := &Activities{}
	env.RegisterActivity(acts.Plan)
	env.RegisterActivity(acts.Check)

	in := Input{RunID: "cadence-spark-a", IngestDate: "2026-12-12"}
	env.OnActivity(acts.Check, mock.Anything, mock.Anything).Return(Result{}, fmt.Errorf("transient")).Once()
	env.OnActivity(acts.Check, mock.Anything, mock.Anything).Return(Result{
		RunID: "cadence-spark-a", Passed: true,
	}, nil).Once()

	env.ExecuteWorkflow(Workflow, in)
	if !env.IsWorkflowCompleted() {
		t.Fatalf("workflow error: %v", env.GetWorkflowError())
	}
	var got Result
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatal(err)
	}
	if !got.Passed {
		t.Fatalf("%+v", got)
	}
}

func TestWorkflowInvalidRunID(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(Workflow)
	acts := &Activities{}
	env.RegisterActivity(acts.Plan)
	env.RegisterActivity(acts.Check)

	env.ExecuteWorkflow(Workflow, Input{RunID: "NO", IngestDate: "2026-12-12"})
	if env.GetWorkflowError() == nil {
		t.Fatal("expected plan failure")
	}
}
