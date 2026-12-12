package v1

import (
	"path/filepath"
	"testing"
)

func TestLoadBaselineScenario(t *testing.T) {
	path := filepath.Join("..", "..", "..", "..", "benchmarks", "scenarios", "baseline.json") // repo root
	s, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if s.ID != "baseline" || s.RunID == "" {
		t.Fatalf("%+v", s)
	}
}