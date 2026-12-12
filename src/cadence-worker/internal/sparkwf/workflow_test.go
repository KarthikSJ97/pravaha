package sparkwf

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

func TestWorkflowPlanAndSubmit(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(Workflow)
	acts := &Activities{}
	env.RegisterActivity(acts.Plan)
	env.RegisterActivity(acts.Submit)

	in := Input{RunID: "cadence-spark-a", IngestDate: "2026-12-12", PathPrefix: "pravaha"}
	env.OnActivity(acts.Submit, mock.Anything, mock.Anything).Return(
		JobResult{JobID: JobBronzeToSilver, ExitCode: 0}, nil,
	).Once()
	env.OnActivity(acts.Submit, mock.Anything, mock.Anything).Return(
		JobResult{JobID: JobSilverToGold, IdempotentSkip: true, ExitCode: 0}, nil,
	).Once()

	env.ExecuteWorkflow(Workflow, in)
	if !env.IsWorkflowCompleted() {
		t.Fatalf("workflow error: %v", env.GetWorkflowError())
	}
	var got Result
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatal(err)
	}
	if len(got.Jobs) != 2 {
		t.Fatalf("jobs %+v", got.Jobs)
	}
	if got.Jobs[0].JobID != JobBronzeToSilver || got.Jobs[1].JobID != JobSilverToGold {
		t.Fatalf("order %+v", got.Jobs)
	}
}

func TestWorkflowRetriesSubmit(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(Workflow)
	acts := &Activities{}
	env.RegisterActivity(acts.Plan)
	env.RegisterActivity(acts.Submit)

	in := Input{RunID: "cadence-spark-retry", IngestDate: "2026-12-12"}
	env.OnActivity(acts.Submit, mock.Anything, mock.Anything).Return(JobResult{}, fmt.Errorf("transient")).Once()
	env.OnActivity(acts.Submit, mock.Anything, mock.Anything).Return(
		JobResult{JobID: JobBronzeToSilver, ExitCode: 0}, nil,
	).Once()
	env.OnActivity(acts.Submit, mock.Anything, mock.Anything).Return(
		JobResult{JobID: JobSilverToGold, ExitCode: 0}, nil,
	).Once()

	env.ExecuteWorkflow(Workflow, in)
	if !env.IsWorkflowCompleted() {
		t.Fatalf("workflow error: %v", env.GetWorkflowError())
	}
	var got Result
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatal(err)
	}
	if len(got.Jobs) != 2 {
		t.Fatalf("jobs %+v", got.Jobs)
	}
}

func TestWorkflowSubmitFailsAfterRetries(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(Workflow)
	acts := &Activities{}
	env.RegisterActivity(acts.Plan)
	env.RegisterActivity(acts.Submit)

	env.OnActivity(acts.Submit, mock.Anything, mock.Anything).Return(JobResult{}, fmt.Errorf("permanent"))
	env.ExecuteWorkflow(Workflow, Input{RunID: "cadence-spark-fail", IngestDate: "2026-12-12"})
	if env.GetWorkflowError() == nil {
		t.Fatal("expected submit failure after retries")
	}
}

func TestWorkflowInvalidIngestDate(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(Workflow)
	acts := &Activities{}
	env.RegisterActivity(acts.Plan)
	env.RegisterActivity(acts.Submit)

	env.ExecuteWorkflow(Workflow, Input{RunID: "cadence-spark-a", IngestDate: "nope"})
	if env.GetWorkflowError() == nil {
		t.Fatal("expected plan failure")
	}
}

func TestSubmitParsesSkip(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/spark-submit" || r.Method != http.MethodPost {
			t.Fatalf("unexpected %s %s", r.Method, r.URL.Path)
		}
		var body map[string]string
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if body["job_id"] != JobBronzeToSilver || body["run_id"] != "cadence-spark-b" {
			t.Fatalf("%v", body)
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"exit_code":       0,
			"idempotent_skip": true,
			"summary":         []string{"idempotent_skip=true"},
		})
	}))
	defer srv.Close()

	acts := &Activities{SubmitURL: srv.URL, HTTPClient: srv.Client()}
	got, err := acts.Submit(context.Background(), SubmitInput{
		RunID:      "cadence-spark-b",
		IngestDate: "2026-12-12",
		PathPrefix: "pravaha",
		JobID:      JobBronzeToSilver,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !got.IdempotentSkip || got.ExitCode != 0 {
		t.Fatalf("%+v", got)
	}
}

func TestSubmitRequiresURL(t *testing.T) {
	acts := &Activities{}
	_, err := acts.Submit(context.Background(), SubmitInput{
		RunID:      "cadence-spark-a",
		IngestDate: "2026-12-12",
		PathPrefix: "pravaha",
		JobID:      JobBronzeToSilver,
	})
	if err == nil {
		t.Fatal("expected url error")
	}
}
