package sparkwf

import "testing"

func TestPlanDefaults(t *testing.T) {
	got, err := Plan(Input{RunID: "cadence-spark-a", IngestDate: "2026-12-12"})
	if err != nil {
		t.Fatal(err)
	}
	if got.PathPrefix != "pravaha" {
		t.Fatalf("prefix %q", got.PathPrefix)
	}
	if len(got.Jobs) != 2 || got.Jobs[0].JobID != JobBronzeToSilver || got.Jobs[1].JobID != JobSilverToGold {
		t.Fatalf("jobs %+v", got.Jobs)
	}
	wantCk := "pravaha/metadata/checkpoints/spark-etl/osm-bronze-to-silver.checkpoint.json"
	if got.Jobs[0].CheckpointPath != wantCk {
		t.Fatalf("checkpoint %q", got.Jobs[0].CheckpointPath)
	}
	if WorkflowID(got.RunID) != "pravaha/spark-etl/cadence-spark-a" {
		t.Fatalf("workflow id %s", WorkflowID(got.RunID))
	}
}

func TestPlanReplayPrefix(t *testing.T) {
	got, err := Plan(Input{
		RunID:      "cadence-spark-a",
		IngestDate: "2026-12-12",
		PathPrefix: "pravaha/replay/run_id=scenario-baseline",
		Jobs:       []string{JobBronzeToSilver},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "pravaha/replay/run_id=scenario-baseline/metadata/checkpoints/spark-etl/osm-bronze-to-silver.checkpoint.json"
	if got.Jobs[0].CheckpointPath != want {
		t.Fatalf("checkpoint %q", got.Jobs[0].CheckpointPath)
	}
	if len(got.Jobs) != 1 {
		t.Fatalf("jobs %d", len(got.Jobs))
	}
}

func TestPlanRejects(t *testing.T) {
	cases := []Input{
		{RunID: "NO", IngestDate: "2026-12-12"},
		{RunID: "ok-run", IngestDate: "12-12-2026"},
		{RunID: "ok-run", IngestDate: "2026-12-12", PathPrefix: "../escape"},
		{RunID: "ok-run", IngestDate: "2026-12-12", Jobs: []string{"not-a-job"}},
	}
	for _, in := range cases {
		if _, err := Plan(in); err == nil {
			t.Fatalf("expected error for %+v", in)
		}
	}
}

func TestNormalizeJobsOrder(t *testing.T) {
	got, err := normalizeJobs([]string{JobSilverToGold, JobBronzeToSilver})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != JobBronzeToSilver || got[1] != JobSilverToGold {
		t.Fatalf("%v", got)
	}
}

func TestParseIdempotentSkip(t *testing.T) {
	if !parseIdempotentSkip("a\nidempotent_skip=true\n") {
		t.Fatal("expected true")
	}
	if parseIdempotentSkip("idempotent_skip=false") {
		t.Fatal("expected false")
	}
}
