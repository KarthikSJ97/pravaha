package parsercheckpoint

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestSaveMonotonicAndSkip(t *testing.T) {
	s, err := OpenFile(filepath.Join(t.TempDir(), "parser.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save("t", 0, 10, "github:1"); err != nil {
		t.Fatal(err)
	}
	if err := s.ValidateNext("t", 0, 10); !errors.Is(err, ErrAlreadyProcessed) {
		t.Fatalf("want already processed, got %v", err)
	}
	if err := s.ValidateNext("t", 0, 12); !errors.Is(err, ErrOffsetGap) {
		t.Fatalf("want gap, got %v", err)
	}
	if err := s.ValidateNext("t", 0, 11); err != nil {
		t.Fatal(err)
	}
}
