package replaywf

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.uber.org/cadence/testsuite"
)

func TestWorkflowPlanAndPublish(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(Workflow)
	acts := &Activities{}
	env.RegisterActivity(acts.Plan)
	env.RegisterActivity(acts.Publish)

	in := Input{RunID: "dev-smoke-1", DatasetManifestPath: filepath.Join("testdata", "manifest.json")}
	planned, err := Plan(in)
	if err != nil {
		t.Fatal(err)
	}
	published := planned
	published.UnitsPublished = 1
	env.OnActivity(acts.Publish, mock.Anything, mock.Anything).Return(published, nil).Once()

	env.ExecuteWorkflow(Workflow, in)
	if !env.IsWorkflowCompleted() {
		t.Fatalf("workflow error: %v", env.GetWorkflowError())
	}
	var got Result
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatal(err)
	}
	if got.UnitsPublished != 1 || got.RawTopic != planned.RawTopic {
		t.Fatalf("%+v", got)
	}
}

func TestWorkflowInvalidRunID(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(Workflow)
	acts := &Activities{}
	env.RegisterActivity(acts.Plan)
	env.RegisterActivity(acts.Publish)

	env.ExecuteWorkflow(Workflow, Input{RunID: "NO", DatasetManifestPath: "testdata/manifest.json"})
	if env.GetWorkflowError() == nil {
		t.Fatal("expected plan failure")
	}
}

func TestPublishRequiresBrokers(t *testing.T) {
	acts := &Activities{}
	_, err := acts.Publish(context.Background(), Input{
		RunID:               "dev-smoke-1",
		DatasetManifestPath: filepath.Join("testdata", "manifest.json"),
	})
	if err == nil {
		t.Fatal("expected brokers error")
	}
}
