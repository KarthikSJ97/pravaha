package rawpublish

import (
	"context"
	"log/slog"

	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archive"
	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archivehour"
	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/checkpoint"
	githubconfig "github.com/KarthikSJ97/pravaha/src/connectors/github/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

// Publisher publishes all events in an archive hour then advances the source checkpoint.
type Publisher struct {
	cfg      githubconfig.Config
	log      *slog.Logger
	met      *metrics.Registry
	producer Producer
	store    checkpoint.Store
}

// NewPublisher constructs a Kafka-backed archive handler.
func NewPublisher(cfg githubconfig.Config, log *slog.Logger, met *metrics.Registry, producer Producer, store checkpoint.Store) *Publisher {
	return &Publisher{cfg: cfg, log: log, met: met, producer: producer, store: store}
}

// Handle implements ingest.ArchiveHandler.
func (p *Publisher) Handle(ctx context.Context, hour archivehour.Hour, gzipPayload []byte, eventLines int) error {
	_ = eventLines
	published := 0
	_, err := archive.IterateNDJSONEvents(gzipPayload, func(line []byte) error {
		if err := p.producer.PublishEvent(ctx, hour, line); err != nil {
			p.met.IncCounter(p.cfg.MetricKafkaPublishErrorsTotal)
			return err
		}
		p.met.IncCounter(p.cfg.MetricKafkaEventsPublishedTotal)
		published++
		return nil
	})
	if err != nil {
		p.met.IncCounter(p.cfg.MetricKafkaPublishErrorsTotal)
		return err
	}
	if err := p.store.Save(hour); err != nil {
		p.met.IncCounter(p.cfg.MetricKafkaPublishErrorsTotal)
		return err
	}
	p.met.SetGauge(p.cfg.MetricArchiveLastCompletedUnix, float64(hour.StartUnix()))
	p.log.Info("github archive hour published",
		"hour", hour.String(),
		"events", published,
		"topic", p.cfg.RawTopic,
	)
	return nil
}
