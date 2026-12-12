package manifest

import (
	"testing"
	"time"

	"github.com/KarthikSJ97/pravaha/src/internal/lakepaths"
	"github.com/KarthikSJ97/pravaha/src/internal/hdfssink/offsets"
)

func TestGitHubNormalizedPaths(t *testing.T) {
	data := []byte("{\"x\":1}\n")
	r := offsets.Range{Partition: 0, FirstOffset: 1, LastOffset: 1}
	when := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	m, err := New(LayoutNormalized, "pravaha.github.normalized.events", r, "2026-12-12", 1, 1, data, when, "")
	if err != nil {
		t.Fatal(err)
	}
	want := lakepaths.BronzeNormalizedGitHubDataPath("", "2026-12-12", m.BatchID)
	if m.DataPath != want {
		t.Fatalf("got %q want %q", m.DataPath, want)
	}
}

func TestGitHubRawPaths(t *testing.T) {
	data := []byte("{\"id\":\"1\"}\n")
	r := offsets.Range{Partition: 2, FirstOffset: 9, LastOffset: 10}
	when := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	m, err := New(LayoutRaw, "pravaha.github.raw.events", r, "2026-12-12", 0, 2, data, when, "")
	if err != nil {
		t.Fatal(err)
	}
	want := lakepaths.BronzeRawGitHubEventsDataPath("", "2026-12-12", m.BatchID)
	if m.DataPath != want {
		t.Fatalf("got %q want %q", m.DataPath, want)
	}
}