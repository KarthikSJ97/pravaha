package offsets

import (
	"testing"

	"github.com/segmentio/kafka-go"
)

func TestBuildContiguous(t *testing.T) {
	msgs := []kafka.Message{
		{Partition: 2, Offset: 10},
		{Partition: 2, Offset: 11},
		{Partition: 2, Offset: 12},
	}
	r, err := BuildContiguous(msgs)
	if err != nil {
		t.Fatal(err)
	}
	if r.Partition != 2 || r.FirstOffset != 10 || r.LastOffset != 12 {
		t.Fatalf("%+v", r)
	}
}

func TestBuildContiguousMixedPartition(t *testing.T) {
	msgs := []kafka.Message{
		{Partition: 0, Offset: 1},
		{Partition: 1, Offset: 2},
	}
	_, err := BuildContiguous(msgs)
	if err == nil {
		t.Fatal("expected error")
	}
}