package reconcilwf

import "testing"

func TestPlanDefaults(t *testing.T) {
	got, err := Plan(Input{RunID: "cadence-spark-a", IngestDate: "2026-12-12"})
	if err != nil {
		t.Fatal(err)
	}
	if got.PathPrefix != "pravaha" || len(got.Jobs) != 2 {
		t.Fatalf("%+v", got)
	}
	if got.Jobs[0].ETLManifestPath != "pravaha/metadata/manifests/spark-etl/osm-bronze-to-silver/cadence-spark-a.manifest.json" {
		t.Fatalf("etl %q", got.Jobs[0].ETLManifestPath)
	}
	if got.Jobs[0].DQReportPath != "pravaha/metadata/manifests/spark-etl/osm-bronze-to-silver/cadence-spark-a.dq.json" {
		t.Fatalf("dq %q", got.Jobs[0].DQReportPath)
	}
	if WorkflowID(got.RunID) != "pravaha/reconcile/cadence-spark-a" {
		t.Fatalf("id %s", WorkflowID(got.RunID))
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
	if len(got.Jobs) != 1 {
		t.Fatalf("jobs %d", len(got.Jobs))
	}
	want := "pravaha/replay/run_id=scenario-baseline/metadata/manifests/spark-etl/osm-bronze-to-silver/cadence-spark-a.dq.json"
	if got.Jobs[0].DQReportPath != want {
		t.Fatalf("dq %q", got.Jobs[0].DQReportPath)
	}
}

func TestPlanRejects(t *testing.T) {
	cases := []Input{
		{RunID: "NO", IngestDate: "2026-12-12"},
		{RunID: "ok-run", IngestDate: "12-12-2026"},
		{RunID: "ok-run", IngestDate: "2026-12-12", PathPrefix: "../x"},
		{RunID: "ok-run", IngestDate: "2026-12-12", Jobs: []string{"nope"}},
	}
	for _, in := range cases {
		if _, err := Plan(in); err == nil {
			t.Fatalf("expected error for %+v", in)
		}
	}
}
