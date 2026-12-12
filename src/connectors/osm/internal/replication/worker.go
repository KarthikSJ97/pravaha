package replication

import (
	"context"
	"errors"
	"log/slog"

	osmconfig "github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/config"
	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/checkpoint"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

// DiffHandler receives fetched diff bytes. Slice 4 will publish to Kafka.
type DiffHandler func(ctx context.Context, sequence int64, payload []byte) error

// Worker polls replication state and fetches contiguous diffs with retries.
type Worker struct {
	cfg     osmconfig.Config
	log     *slog.Logger
	met     *metrics.Registry
	client  *Client
	cursor  Cursor
	handle  DiffHandler
	store   checkpoint.Store
}

func NewWorker(cfg osmconfig.Config, log *slog.Logger, met *metrics.Registry, handle DiffHandler, store checkpoint.Store) *Worker {
	if handle == nil {
		handle = func(context.Context, int64, []byte) error { return nil }
	}
	cli := NewClient(
		cfg.ReplicationBaseURL,
		cfg.HTTPTimeout,
		cfg.FetchMaxAttempts,
		cfg.FetchRetryBaseDelay,
	)
	return &Worker{cfg: cfg, log: log, met: met, client: cli, handle: handle, store: store}
}

// Tick performs one poll cycle. No sequence is advanced on fetch failure.
func (w *Worker) Tick(ctx context.Context) error {
	st, err := w.client.FetchState(ctx)
	if err != nil {
		w.met.IncCounter(w.cfg.MetricReplicationFetchErrorsTotal)
		return err
	}

	if !w.cursor.Initialized() {
		if err := w.bootstrapCursor(st.Sequence); err != nil {
			return err
		}
		w.log.Info("replication cursor initialized",
			"tail_on_start", w.cfg.ReplicationTailOnStart,
			"last_sequence", w.cursor.Last(),
			"head_sequence", st.Sequence,
		)
	}

	w.met.SetGauge(w.cfg.MetricReplicationLastSequence, float64(w.cursor.Last()))

	fetched := 0
	for fetched < w.cfg.ReplicationMaxBatch {
		next := w.cursor.Next()
		if next > st.Sequence {
			break
		}
		body, err := w.client.FetchDiff(ctx, next)
		if errors.Is(err, ErrDiffNotReady) {
			break
		}
		if err != nil {
			w.met.IncCounter(w.cfg.MetricReplicationFetchErrorsTotal)
			return err
		}
		if err := w.handle(ctx, next, body); err != nil {
			w.met.IncCounter(w.cfg.MetricReplicationFetchErrorsTotal)
			return err
		}
		if err := w.cursor.Advance(next); err != nil {
			w.met.IncCounter(w.cfg.MetricReplicationGapTotal)
			return err
		}
		w.met.IncCounter(w.cfg.MetricReplicationFetchTotal)
		w.met.SetGauge(w.cfg.MetricReplicationLastSequence, float64(w.cursor.Last()))
		fetched++
	}
	return nil
}

func (w *Worker) bootstrapCursor(head int64) error {
	if w.store != nil {
		last, ok, err := w.store.Load()
		if err != nil {
			return err
		}
		if ok {
			if err := w.cursor.InitFromCheckpoint(last); err != nil {
				return err
			}
			return nil
		}
	}
	return w.initCursor(head)
}

func (w *Worker) initCursor(head int64) error {
	if w.cfg.ReplicationTailOnStart {
		w.cursor.InitTail(head)
		return nil
	}
	if w.cfg.ReplicationStartSequence == nil {
		return errors.New("PRAVAHA_OSM_REPLICATION_TAIL_ON_START=false requires PRAVAHA_OSM_REPLICATION_START_SEQUENCE")
	}
	return w.cursor.InitAt(*w.cfg.ReplicationStartSequence)
}