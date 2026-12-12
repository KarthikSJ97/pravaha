package batch

import (
	"strings"
	"testing"
	"time"
)

func TestAccumulatorReady(t *testing.T) {
	acc, err := New(2, 100)
	if err != nil {
		t.Fatal(err)
	}
	if acc.Ready() {
		t.Fatal("empty not ready")
	}
	_ = acc.Add([]byte("a"))
	if acc.Ready() {
		t.Fatal("one record below max")
	}
	_ = acc.Add([]byte("b"))
	if !acc.Ready() {
		t.Fatal("expected ready at max records")
	}
}

func TestObjectPath(t *testing.T) {
	when := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	p := ObjectPath(when)
	if !strings.HasPrefix(p, "pravaha/normalized/osm/ingest_date=2026-01-02/batch-") {
		t.Fatalf("path %q", p)
	}
	if !strings.HasSuffix(p, ".ndjson") {
		t.Fatalf("suffix %q", p)
	}
}