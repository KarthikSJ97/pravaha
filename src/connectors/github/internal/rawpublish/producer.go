package rawpublish

import (
	"context"

	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archivehour"
)

// Producer writes GH Archive event lines to the raw Kafka topic.
type Producer interface {
	PublishEvent(ctx context.Context, hour archivehour.Hour, eventLine []byte) error
	Close() error
}
