package v1

import "testing"

func TestBuildReconciliationComplete(t *testing.T) {
	r := BuildReconciliation(1, MetricsSnapshot{
		RunnerMessagesPublished:   1,
		NormalizerEventsPublished: 3,
		HDFSRecordsCommitted:        1,
	})
	if !r.PipelineComplete {
		t.Fatal("expected complete pipeline")
	}
}