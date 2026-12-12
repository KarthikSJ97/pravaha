package lifecycwf

import "testing"

func TestPlanCompactInventory(t *testing.T) {
	got, err := PlanCompact(Input{RunID: "cadence-compact-a"})
	if err != nil {
		t.Fatal(err)
	}
	if got.PathPrefix != "pravaha" || got.Layer != "all" || got.Apply {
		t.Fatalf("%+v", got)
	}
	if CompactWorkflowID(got.RunID) != "pravaha/compact/cadence-compact-a" {
		t.Fatalf("id %s", CompactWorkflowID(got.RunID))
	}
}

func TestPlanCompactApplyRequiresPartition(t *testing.T) {
	_, err := PlanCompact(Input{RunID: "cadence-compact-a", Apply: true, Layer: "all"})
	if err == nil {
		t.Fatal("expected apply partition error")
	}
	got, err := PlanCompact(Input{
		RunID:      "cadence-compact-b",
		Apply:      true,
		Layer:      "gold",
		Dataset:    "event_counts",
		IngestDate: "2026-12-12",
		PathPrefix: "pravaha/replay/run_id=scenario-baseline",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !got.Apply || got.Layer != "gold" || got.Dataset != "event_counts" {
		t.Fatalf("%+v", got)
	}
}

func TestPlanRetentionRejectsBronze(t *testing.T) {
	_, err := PlanRetention(Input{RunID: "cadence-retain-a", Layer: "bronze", Dataset: "x", IngestDate: "2026-12-12"})
	if err == nil {
		t.Fatal("expected bronze reject")
	}
	got, err := PlanRetention(Input{
		RunID:      "cadence-retain-a",
		Layer:      "gold",
		Dataset:    "event_counts",
		IngestDate: "2026-12-12",
	})
	if err != nil {
		t.Fatal(err)
	}
	if RetentionWorkflowID(got.RunID) != "pravaha/retention/cadence-retain-a" {
		t.Fatalf("id %s", RetentionWorkflowID(got.RunID))
	}
}
