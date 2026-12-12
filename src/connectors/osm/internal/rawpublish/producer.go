package rawpublish

import "context"

// Producer writes one replication diff per sequence to the raw Kafka topic.
type Producer interface {
	PublishDiff(ctx context.Context, sequence int64, payload []byte) error
	Close() error
}