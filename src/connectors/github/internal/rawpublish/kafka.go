package rawpublish

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archivehour"
	githubconfig "github.com/KarthikSJ97/pravaha/src/connectors/github/internal/config"
	"github.com/segmentio/kafka-go"
)

// KafkaProducer publishes GH Archive JSON event lines (ADR 0025/0027).
type KafkaProducer struct {
	writer *kafka.Writer
}

// NewKafkaProducer builds a Kafka writer for the GitHub raw topic.
func NewKafkaProducer(cfg githubconfig.Config, acks kafka.RequiredAcks) (*KafkaProducer, error) {
	if len(cfg.KafkaBrokers) == 0 {
		return nil, fmt.Errorf("kafka brokers required")
	}
	if strings.TrimSpace(cfg.RawTopic) == "" {
		return nil, fmt.Errorf("raw topic required")
	}
	w := &kafka.Writer{
		Addr:         kafka.TCP(cfg.KafkaBrokers...),
		Topic:        cfg.RawTopic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: acks,
		Async:        false,
		BatchTimeout: 10 * time.Millisecond,
	}
	if cfg.KafkaClientID != "" {
		w.Transport = &kafka.Transport{
			ClientID: cfg.KafkaClientID,
		}
	}
	return &KafkaProducer{writer: w}, nil
}

// PublishEvent implements Producer.
func (p *KafkaProducer) PublishEvent(ctx context.Context, hour archivehour.Hour, eventLine []byte) error {
	id, err := EventID(eventLine)
	if err != nil {
		return err
	}
	unitID := SourceUnitID(id)
	line := make([]byte, len(eventLine))
	copy(line, eventLine)
	msg := kafka.Message{
		Key:   []byte(id),
		Value: line,
		Headers: []kafka.Header{
			{Key: "pravaha-source-unit-id", Value: []byte(unitID)},
			{Key: "pravaha-github-archive-hour", Value: []byte(hour.String())},
			{Key: "pravaha-payload-format", Value: []byte("github.archive.event+json")},
		},
	}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("kafka publish event %s: %w", id, err)
	}
	return nil
}

// Close releases the Kafka writer.
func (p *KafkaProducer) Close() error {
	if p.writer == nil {
		return nil
	}
	return p.writer.Close()
}
