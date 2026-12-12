package checkpoint

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFileStoreSaveLoadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "osm.json")
	s, err := OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.Load(); err != nil || ok {
		t.Fatalf("empty load: found=%v err=%v", ok, err)
	}
	if err := s.Save(42); err != nil {
		t.Fatal(err)
	}
	got, ok, err := s.Load()
	if err != nil || !ok || got != 42 {
		t.Fatalf("got %d ok=%v err=%v", got, ok, err)
	}
}

func TestFileStoreSaveIsAtomicReplace(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "osm.json")
	s, err := OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save(1); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(2); err != nil {
		t.Fatal(err)
	}
	got, ok, err := s.Load()
	if err != nil || !ok || got != 2 {
		t.Fatalf("got %d ok=%v err=%v", got, ok, err)
	}
	if _, err := os.Stat(path + ".tmp"); err == nil {
		t.Fatal("leftover temp file")
	}
}

func TestFileStoreRejectsNegativeSequence(t *testing.T) {
	s, err := OpenFile(filepath.Join(t.TempDir(), "c.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save(-1); err == nil {
		t.Fatal("expected error")
	}
}