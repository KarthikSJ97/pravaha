package v1

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestParseMinimalFixture(t *testing.T) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("caller")
	}
	path := filepath.Join(filepath.Dir(file), "testdata", "minimal.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	ev, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if ev.ID != "1234567890" || ev.Type != "WatchEvent" {
		t.Fatalf("ev: %+v", ev)
	}
}
