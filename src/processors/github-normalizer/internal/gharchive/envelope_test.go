package gharchive

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	githubv1 "github.com/KarthikSJ97/pravaha/src/contracts/github-event/v1"
)

func TestToEnvelopeMinimalFixture(t *testing.T) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("caller")
	}
	path := filepath.Join(filepath.Dir(file), "..", "..", "..", "..", "contracts", "github-event", "v1", "testdata", "minimal.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	ev, err := githubv1.Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	env, err := ToEnvelope(ev, data, "2026-12-12-9", time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if env.Source != "github" || env.SourceEventID != "github:1234567890" {
		t.Fatalf("env: %+v", env)
	}
	if env.SourceCursor != "2026-12-12-9" {
		t.Fatalf("cursor: %q", env.SourceCursor)
	}
}
