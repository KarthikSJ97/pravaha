package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	envelope "github.com/KarthikSJ97/pravaha/src/contracts/event-envelope/v1"
	normconfig "github.com/KarthikSJ97/pravaha/src/processors/osm-normalizer/internal/config"
	"github.com/KarthikSJ97/pravaha/src/processors/osm-normalizer/internal/osc"
	"github.com/KarthikSJ97/pravaha/src/processors/osm-normalizer/internal/parsercheckpoint"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	"github.com/segmentio/kafka-go"
)

type envelopePublisher interface {
	Publish(ctx context.Context, env envelope.Envelope) error
}

// Handler parses raw replication units and publishes normalized envelopes.
type Handler struct {
	cfg   normconfig.Config
	log   *slog.Logger
	met   *metrics.Registry
	pub   envelopePublisher
	store *parsercheckpoint.Store
}

func NewHandler(cfg normconfig.Config, log *slog.Logger, met *metrics.Registry, pub envelopePublisher, store *parsercheckpoint.Store) *Handler {
	return &Handler{cfg: cfg, log: log, met: met, pub: pub, store: store}
}

func (h *Handler) Process(ctx context.Context, msg kafka.Message) error {
	if h.store != nil {
		if err := h.store.ValidateNext(msg.Topic, msg.Partition, msg.Offset); err != nil {
			if errors.Is(err, parsercheckpoint.ErrAlreadyProcessed) {
				h.met.IncCounter(h.cfg.MetricCheckpointSkipTotal)
				h.log.Debug("parser checkpoint skip",
					"topic", msg.Topic,
					"partition", msg.Partition,
					"offset", msg.Offset,
				)
				return nil
			}
			h.met.IncCounter(h.cfg.MetricCheckpointErrorsTotal)
			return err
		}
	}

	h.met.IncCounter(h.cfg.MetricRawMessagesTotal)
	seq, err := replicationSequence(msg)
	if err != nil {
		h.met.IncCounter(h.cfg.MetricParseErrorsTotal)
		return err
	}
	plain, err := osc.DecompressIfGzip(msg.Value)
	if err != nil {
		h.met.IncCounter(h.cfg.MetricParseErrorsTotal)
		return err
	}
	changes, err := osc.ParseOSC(plain)
	if err != nil {
		h.met.IncCounter(h.cfg.MetricParseErrorsTotal)
		return err
	}
	ingested := time.Now().UTC()
	for _, ch := range changes {
		env, err := osc.ToEnvelope(seq, ch, ingested)
		if err != nil {
			h.met.IncCounter(h.cfg.MetricParseErrorsTotal)
			return err
		}
		if err := h.pub.Publish(ctx, env); err != nil {
			h.met.IncCounter(h.cfg.MetricPublishErrorsTotal)
			return err
		}
		h.met.IncCounter(h.cfg.MetricEventsPublishedTotal)
	}

	if h.store != nil {
		if err := h.store.Save(msg.Topic, msg.Partition, msg.Offset, seq); err != nil {
			h.met.IncCounter(h.cfg.MetricCheckpointErrorsTotal)
			return err
		}
	}

	h.log.Debug("normalized replication diff",
		"sequence", seq,
		"changes", len(changes),
		"partition", msg.Partition,
		"offset", msg.Offset,
	)
	return nil
}

func replicationSequence(msg kafka.Message) (int64, error) {
	for _, hdr := range msg.Headers {
		if hdr.Key == "pravaha-osm-replication-sequence" {
			return strconv.ParseInt(string(hdr.Value), 10, 64)
		}
	}
	if len(msg.Key) > 0 {
		var seq int64
		_, err := fmt.Sscanf(string(msg.Key), "osm:replication:%d", &seq)
		if err == nil {
			return seq, nil
		}
	}
	return 0, fmt.Errorf("missing replication sequence in headers or key")
}