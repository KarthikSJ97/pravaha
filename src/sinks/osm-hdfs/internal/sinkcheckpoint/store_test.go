package sinkcheckpoint

import (
	"errors"
	"testing"

	"github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/offsets"
)

func TestValidateNextGap(t *testing.T) {
	s, err := OpenFile(t.TempDir() + "/ckpt.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SaveRange("topic", offsets.Range{Partition: 0, FirstOffset: 0, LastOffset: 5}); err != nil {
		t.Fatal(err)
	}
	err = s.ValidateNext("topic", 0, 7)
	if !errors.Is(err, ErrOffsetGap) {
		t.Fatalf("got %v", err)
	}
}

func TestAlreadyProcessed(t *testing.T) {
	s, err := OpenFile(t.TempDir() + "/ckpt.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SaveRange("topic", offsets.Range{Partition: 1, FirstOffset: 10, LastOffset: 11}); err != nil {
		t.Fatal(err)
	}
	if err := s.ValidateNext("topic", 1, 11); !errors.Is(err, ErrAlreadyProcessed) {
		t.Fatalf("got %v", err)
	}
}