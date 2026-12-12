package archivehour

import (
	"testing"
	"time"
)

func TestParseAndFileName(t *testing.T) {
	h, err := Parse("2026-12-12-9")
	if err != nil {
		t.Fatal(err)
	}
	if h.String() != "2026-12-12-9" {
		t.Fatalf("string: %q", h.String())
	}
	if h.FileName() != "2026-12-12-9.json.gz" {
		t.Fatalf("file: %q", h.FileName())
	}
	next := h.Next()
	if next.String() != "2026-12-12-10" {
		t.Fatalf("next: %q", next.String())
	}
}

func TestParseRejectsInvalid(t *testing.T) {
	for _, s := range []string{"", "2026-12-12", "2026-13-01-0", "2026-12-12-24"} {
		if _, err := Parse(s); err == nil {
			t.Fatalf("expected error for %q", s)
		}
	}
}

func TestCurrentUTC(t *testing.T) {
	now := time.Date(2026, 12, 12, 9, 30, 0, 0, time.UTC)
	got := CurrentUTC(now)
	if got.String() != "2026-12-12-9" {
		t.Fatalf("got %q", got.String())
	}
}
