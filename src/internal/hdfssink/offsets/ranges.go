package offsets

import (
	"fmt"
	"sort"

	"github.com/segmentio/kafka-go"
)

// Range is a contiguous inclusive Kafka offset span on one partition.
type Range struct {
	Partition   int   `json:"partition"`
	FirstOffset int64 `json:"first_offset"`
	LastOffset  int64 `json:"last_offset"`
}

// BuildContiguous derives a single range when all messages share one partition and
// offsets increase by one within the slice.
func BuildContiguous(msgs []kafka.Message) (Range, error) {
	if len(msgs) == 0 {
		return Range{}, fmt.Errorf("empty message batch")
	}
	partition := msgs[0].Partition
	first := msgs[0].Offset
	last := msgs[0].Offset
	for i := 1; i < len(msgs); i++ {
		m := msgs[i]
		if m.Partition != partition {
			return Range{}, fmt.Errorf("mixed partitions in batch")
		}
		if m.Offset != last+1 {
			return Range{}, fmt.Errorf("non-contiguous offsets: last=%d next=%d", last, m.Offset)
		}
		last = m.Offset
	}
	return Range{
		Partition:   partition,
		FirstOffset: first,
		LastOffset:  last,
	}, nil
}

// SortRanges sorts by partition (stable copy for manifest encoding).
func SortRanges(in []Range) []Range {
	out := append([]Range(nil), in...)
	sort.Slice(out, func(i, j int) bool { return out[i].Partition < out[j].Partition })
	return out
}