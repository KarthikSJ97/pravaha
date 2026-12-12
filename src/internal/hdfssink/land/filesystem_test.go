package land

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCommitBatchAtomic(t *testing.T) {
	root := t.TempDir()
	f, err := NewFilesystem(root)
	if err != nil {
		t.Fatal(err)
	}
	path := "pravaha/normalized/osm/batch-1.ndjson"
	if err := f.CommitBatch(path, []byte("{\"x\":1}\n")); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(root, path))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "{\"x\":1}\n" {
		t.Fatalf("content %q", got)
	}
	if _, err := os.Stat(filepath.Join(root, path+".tmp")); err == nil {
		t.Fatal("leftover tmp")
	}
}