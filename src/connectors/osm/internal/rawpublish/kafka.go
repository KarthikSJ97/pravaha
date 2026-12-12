package rawpublish

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	osmconfig "github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/config"
	"github.com/segmentio/kafka-go"
)

// KafkaProducer publishes opaque diff bytes (ADR 0004).
type KafkaProducer struct {
	writer *kafka.Writer
	topic  string
}

func NewKafkaProducer(cfg osmconfig.Config, acks kafka.RequiredAcks) (*KafkaProducer, error) {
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
	return &KafkaProducer{writer: w, topic: cfg.RawTopic}, nil
}

func (p *KafkaProducer) PublishDiff(ctx context.Context, sequence int64, payload []byte) error {
	unitID := fmt.Sprintf("osm:replication:%d", sequence)
	msg := kafka.Message{
		Key:   []byte(unitID),
		Value: payload,
		Headers: []kafka.Header{
			{Key: "pravaha-source-unit-id", Value: []byte(unitID)},
			{Key: "pravaha-osm-replication-sequence", Value: []byte(strconv.FormatInt(sequence, 10))},
			{Key: "pravaha-payload-format", Value: []byte("osm.osc.gz")},
		},
	}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("kafka publish seq %d: %w", sequence, err)
	}
	return nil
}

func (p *KafkaProducer) Close() error {
	if p.writer == nil {
		return nil
	}
	return p.writer.Close()
}