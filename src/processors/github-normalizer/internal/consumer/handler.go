package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	envelope "github.com/KarthikSJ97/pravaha/src/contracts/event-envelope/v1"
	githubv1 "github.com/KarthikSJ97/pravaha/src/contracts/github-event/v1"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	"github.com/KarthikSJ97/pravaha/src/internal/quarantine"
	githubnorm "github.com/KarthikSJ97/pravaha/src/processors/github-normalizer/internal/config"
	"github.com/KarthikSJ97/pravaha/src/processors/github-normalizer/internal/gharchive"
	"github.com/KarthikSJ97/pravaha/src/processors/github-normalizer/internal/parsercheckpoint"
	"github.com/segmentio/kafka-go"
)

type envelopePublisher interface {
	Publish(ctx context.Context, e envelope.Envelope) error
}

// Handler parses raw GitHub events and publishes normalized envelopes.
type Handler struct {
	cfg   githubnorm.Config
	log   *slog.Logger
	met   *metrics.Registry
	pub   envelopePublisher
	store *parsercheckpoint.Store
	q     *quarantine.Writer
}

// NewHandler constructs a raw message handler.
func NewHandler(
	cfg githubnorm.Config,
	log *slog.Logger,
	met *metrics.Registry,
	pub envelopePublisher,
	store *parsercheckpoint.Store,
	q *quarantine.Writer,
) *Handler {
	return &Handler{cfg: cfg, log: log, met: met, pub: pub, store: store, q: q}
}

// Process handles one raw Kafka message.
func (h *Handler) Process(ctx context.Context, msg kafka.Message) error {
	if h.store != nil {
		if err := h.store.ValidateNext(msg.Topic, msg.Partition, msg.Offset); err != nil {
			if errors.Is(err, parsercheckpoint.ErrAlreadyProcessed) {
				h.met.IncCounter(h.cfg.MetricCheckpointSkipTotal)
				return nil
			}
			h.met.IncCounter(h.cfg.MetricCheckpointErrorsTotal)
			return err
		}
	}

	h.met.IncCounter(h.cfg.MetricRawMessagesTotal)

	ev, err := githubv1.Parse(msg.Value)
	if err != nil {
		return h.quarantineRaw(msg, "", "github_event_parse_failed", err)
	}
	archiveHour := headerValue(msg, "pravaha-github-archive-hour")
	raw := make(json.RawMessage, len(msg.Value))
	copy(raw, msg.Value)

	env, err := gharchive.ToEnvelope(ev, raw, archiveHour, time.Now().UTC())
	if err != nil {
		return h.quarantineRaw(msg, ev.ID, "envelope_build_failed", err)
	}
	if h.cfg.ReplayRunID != "" {
		id := h.cfg.ReplayRunID
		env.ReplayRunID = &id
	}
	if err := h.pub.Publish(ctx, env); err != nil {
		h.met.IncCounter(h.cfg.MetricPublishErrorsTotal)
		return err
	}
	h.met.IncCounter(h.cfg.MetricEventsPublishedTotal)

	if h.store != nil {
		if err := h.store.Save(msg.Topic, msg.Partition, msg.Offset, env.SourceEventID); err != nil {
			h.met.IncCounter(h.cfg.MetricCheckpointErrorsTotal)
			return err
		}
	}

	h.log.Debug("normalized github event",
		"source_event_id", env.SourceEventID,
		"partition", msg.Partition,
		"offset", msg.Offset,
	)
	return nil
}

func (h *Handler) quarantineRaw(msg kafka.Message, eventID, reason string, cause error) error {
	h.met.IncCounter(h.cfg.MetricParseErrorsTotal)
	if h.q == nil {
		return cause
	}
	b64, truncated := h.q.EncodePayload(msg.Value)
	errMsg := cause.Error()
	if eventID != "" {
		errMsg = "event_id=" + eventID + ": " + errMsg
	}
	_, err := h.q.Write(quarantine.Record{
		Stage:            "github_normalizer_raw",
		Reason:           reason,
		Error:            errMsg,
		SourceTopic:      msg.Topic,
		Partition:        msg.Partition,
		Offset:           msg.Offset,
		PayloadBase64:    b64,
		PayloadTruncated: truncated,
	})
	if err != nil {
		return err
	}
	h.met.IncCounter(h.cfg.MetricQuarantineTotal)
	if h.store != nil {
		id := eventID
		if id != "" {
			id = gharchive.SourceEventID(id)
		}
		if err := h.store.Save(msg.Topic, msg.Partition, msg.Offset, id); err != nil {
			h.met.IncCounter(h.cfg.MetricCheckpointErrorsTotal)
			return err
		}
	}
	h.log.Warn("raw message quarantined",
		"reason", reason,
		"partition", msg.Partition,
		"offset", msg.Offset,
	)
	return nil
}

func headerValue(msg kafka.Message, key string) string {
	for _, hdr := range msg.Headers {
		if hdr.Key == key {
			return string(hdr.Value)
		}
	}
	return ""
}
