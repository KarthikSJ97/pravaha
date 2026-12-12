package rawpublish

import (
	"context"
	"fmt"
	"strings"
	"time"

	osmconfig "github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/config"
	"github.com/segmentio/kafka-go"
)

// SnapshotPublisher emits snapshot manifest records to the raw snapshot topic.
type SnapshotPublisher struct {
	writer *kafka.Writer
	topic  string
}

func NewSnapshotPublisher(cfg osmconfig.Config, acks kafka.RequiredAcks) (*SnapshotPublisher, error) {
	if len(cfg.KafkaBrokers) == 0 {
		return nil, fmt.Errorf("kafka brokers required")
	}
	if strings.TrimSpace(cfg.SnapshotRawTopic) == "" {
		return nil, fmt.Errorf("snapshot raw topic required")
	}
	w := &kafka.Writer{
		Addr:         kafka.TCP(cfg.KafkaBrokers...),
		Topic:        cfg.SnapshotRawTopic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: acks,
		Async:        false,
		BatchTimeout: 10 * time.Millisecond,
	}
	if cfg.KafkaClientID != "" {
		w.Transport = &kafka.Transport{ClientID: cfg.KafkaClientID + "-snapshot"}
	}
	return &SnapshotPublisher{writer: w, topic: cfg.SnapshotRawTopic}, nil
}

func (p *SnapshotPublisher) PublishManifest(ctx context.Context, unitID string, payload []byte) error {
	msg := kafka.Message{
		Key:   []byte(unitID),
		Value: payload,
		Headers: []kafka.Header{
			{Key: "pravaha-source-unit-id", Value: []byte(unitID)},
			{Key: "pravaha-payload-format", Value: []byte("osm.snapshot.manifest+json")},
		},
	}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("kafka snapshot manifest: %w", err)
	}
	return nil
}

func (p *SnapshotPublisher) Close() error {
	if p.writer == nil {
		return nil
	}
	return p.writer.Close()
}