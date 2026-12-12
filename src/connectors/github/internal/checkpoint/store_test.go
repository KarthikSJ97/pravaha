package checkpoint

import (
	"path/filepath"
	"testing"

	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archivehour"
)

func TestFileStoreRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "c.json")
	store, err := OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want, err := archivehour.Parse("2026-12-12-9")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(want); err != nil {
		t.Fatal(err)
	}
	got, ok, err := store.Load()
	if err != nil || !ok {
		t.Fatalf("load: ok=%v err=%v", ok, err)
	}
	if got.String() != want.String() {
		t.Fatalf("got %q want %q", got.String(), want.String())
	}
}
