package lifecycwf

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.uber.org/cadence/testsuite"
)

func TestCompactWorkflowInventoryOnly(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(CompactWorkflow)
	acts := &Activities{}
	env.RegisterActivity(acts.PlanCompact)
	env.RegisterActivity(acts.Submit)

	env.OnActivity(acts.Submit, mock.Anything, mock.Anything).Return(
		JobResult{JobID: JobInventory, ExitCode: 0, Summary: []string{"file_count=2"}}, nil,
	).Once()

	env.ExecuteWorkflow(CompactWorkflow, Input{RunID: "cadence-compact-a"})
	if !env.IsWorkflowCompleted() {
		t.Fatalf("workflow error: %v", env.GetWorkflowError())
	}
	var got Result
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatal(err)
	}
	if len(got.Jobs) != 1 || got.Jobs[0].JobID != JobInventory || got.Apply {
		t.Fatalf("%+v", got)
	}
}

func TestCompactWorkflowRetriesSubmit(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(CompactWorkflow)
	acts := &Activities{}
	env.RegisterActivity(acts.PlanCompact)
	env.RegisterActivity(acts.Submit)

	env.OnActivity(acts.Submit, mock.Anything, mock.Anything).Return(JobResult{}, fmt.Errorf("transient")).Once()
	env.OnActivity(acts.Submit, mock.Anything, mock.Anything).Return(
		JobResult{JobID: JobInventory, ExitCode: 0, Summary: []string{"file_count=2"}}, nil,
	).Once()

	env.ExecuteWorkflow(CompactWorkflow, Input{RunID: "cadence-compact-retry"})
	if !env.IsWorkflowCompleted() {
		t.Fatalf("workflow error: %v", env.GetWorkflowError())
	}
}

func TestCompactWorkflowFailsAfterRetries(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(CompactWorkflow)
	acts := &Activities{}
	env.RegisterActivity(acts.PlanCompact)
	env.RegisterActivity(acts.Submit)
	env.OnActivity(acts.Submit, mock.Anything, mock.Anything).Return(JobResult{}, fmt.Errorf("permanent"))
	env.ExecuteWorkflow(CompactWorkflow, Input{RunID: "cadence-compact-fail"})
	if env.GetWorkflowError() == nil {
		t.Fatal("expected submit failure after retries")
	}
}

func TestRetentionWorkflow(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(RetentionWorkflow)
	acts := &Activities{}
	env.RegisterActivity(acts.PlanRetention)
	env.RegisterActivity(acts.Submit)

	env.OnActivity(acts.Submit, mock.Anything, mock.Anything).Return(
		JobResult{JobID: JobRetain, ExitCode: 0, IdempotentSkip: true}, nil,
	).Once()

	in := Input{RunID: "cadence-retain-a", Layer: "gold", Dataset: "event_counts", IngestDate: "2026-12-12"}
	env.ExecuteWorkflow(RetentionWorkflow, in)
	if !env.IsWorkflowCompleted() {
		t.Fatalf("workflow error: %v", env.GetWorkflowError())
	}
}

func TestSubmitInventoryHTTP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if body["job_id"] != JobInventory {
			t.Fatalf("%v", body)
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"exit_code": 0, "idempotent_skip": false, "summary": []string{"file_count=1"},
		})
	}))
	defer srv.Close()
	acts := &Activities{SubmitURL: srv.URL, HTTPClient: srv.Client()}
	got, err := acts.Submit(context.Background(), SubmitInput{
		Kind:  "compact-inventory",
		Input: Input{RunID: "cadence-compact-a", PathPrefix: "pravaha"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.JobID != JobInventory || got.ExitCode != 0 {
		t.Fatalf("%+v", got)
	}
}

func TestPlanCompactInvalidRunID(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(CompactWorkflow)
	acts := &Activities{}
	env.RegisterActivity(acts.PlanCompact)
	env.RegisterActivity(acts.Submit)
	env.ExecuteWorkflow(CompactWorkflow, Input{RunID: "NO"})
	if env.GetWorkflowError() == nil {
		t.Fatal("expected plan failure")
	}
}
