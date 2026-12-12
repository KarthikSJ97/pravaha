package rawpublish

import (
	"context"
	"log/slog"

	osmconfig "github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/config"
	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/checkpoint"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

// Publisher durably accepts a diff to Kafka then advances the source checkpoint.
type Publisher struct {
	cfg      osmconfig.Config
	log      *slog.Logger
	met      *metrics.Registry
	producer Producer
	store    checkpoint.Store
}

func NewPublisher(cfg osmconfig.Config, log *slog.Logger, met *metrics.Registry, producer Producer, store checkpoint.Store) *Publisher {
	return &Publisher{cfg: cfg, log: log, met: met, producer: producer, store: store}
}

// Handle implements replication.DiffHandler.
func (p *Publisher) Handle(ctx context.Context, sequence int64, payload []byte) error {
	if err := p.producer.PublishDiff(ctx, sequence, payload); err != nil {
		p.met.IncCounter(p.cfg.MetricKafkaPublishErrorsTotal)
		return err
	}
	if err := p.store.Save(sequence); err != nil {
		p.met.IncCounter(p.cfg.MetricKafkaPublishErrorsTotal)
		return err
	}
	p.met.IncCounter(p.cfg.MetricKafkaPublishTotal)
	p.met.SetGauge(p.cfg.MetricCheckpointSequence, float64(sequence))
	p.log.Debug("replication diff accepted",
		"sequence", sequence,
		"bytes", len(payload),
		"topic", p.cfg.RawTopic,
	)
	return nil
}