package manifest

import (
	"testing"
	"time"

	"github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/offsets"
)

func TestBatchIDStable(t *testing.T) {
	r := offsets.Range{Partition: 1, FirstOffset: 5, LastOffset: 7}
	a := BatchID("pravaha.osm.normalized.events", r)
	b := BatchID("pravaha.osm.normalized.events", r)
	if a != b || len(a) != 16 {
		t.Fatalf("id %q", a)
	}
}

func TestNewAndMatchesPayload(t *testing.T) {
	data := []byte("{\"a\":1}\n{\"b\":2}\n")
	r := offsets.Range{Partition: 0, FirstOffset: 100, LastOffset: 101}
	when := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	m, err := New("topic", r, "2026-12-12", 1, 2, data, when, "")
	if err != nil {
		t.Fatal(err)
	}
	if m.DataPath != DataPath("", "2026-12-12", m.BatchID) {
		t.Fatal(m.DataPath)
	}
	if !m.MatchesPayload(data) {
		t.Fatal("checksum mismatch")
	}
	payload, err := Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := Parse(payload)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.OffsetRanges[0].LastOffset != 101 {
		t.Fatalf("%+v", parsed.OffsetRanges)
	}
}