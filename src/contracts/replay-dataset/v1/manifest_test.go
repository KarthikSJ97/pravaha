package v1

import (
	"path/filepath"
	"testing"
)

func TestLoadManifest(t *testing.T) {
	path := filepath.Join("testdata", "manifest.json")
	m, root, err := LoadManifest(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Units) < 1 {
		t.Fatal("expected units")
	}
	if root == "" {
		t.Fatal("root dir")
	}
}