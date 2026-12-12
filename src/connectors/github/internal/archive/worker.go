package archive

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archivehour"
	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/checkpoint"
	githubconfig "github.com/KarthikSJ97/pravaha/src/connectors/github/internal/config"
	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/ingest"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

// Worker polls GH Archive and ingests contiguous UTC hours with retries.
type Worker struct {
	cfg    githubconfig.Config
	log    *slog.Logger
	met    *metrics.Registry
	client *Client
	cursor Cursor
	handle ingest.ArchiveHandler
	store  checkpoint.Store
	now    func() time.Time
}

// NewWorker constructs an archive ingestion worker.
func NewWorker(
	cfg githubconfig.Config,
	log *slog.Logger,
	met *metrics.Registry,
	handle ingest.ArchiveHandler,
	store checkpoint.Store,
) *Worker {
	if handle == nil {
		handle = func(context.Context, archivehour.Hour, []byte, int) error { return nil }
	}
	cli := NewClient(cfg.ArchiveBaseURL, cfg.HTTPTimeout, cfg.FetchMaxAttempts, cfg.FetchRetryBaseDelay)
	return &Worker{
		cfg:    cfg,
		log:    log,
		met:    met,
		client: cli,
		handle: handle,
		store:  store,
		now:    time.Now,
	}
}

// Tick performs one poll cycle. Hours are not advanced on fetch or validation failure.
func (w *Worker) Tick(ctx context.Context) error {
	if !w.cursor.Initialized() {
		if err := w.bootstrapCursor(); err != nil {
			return err
		}
		head := archivehour.CurrentUTC(w.now())
		w.log.Info("github archive cursor initialized",
			"tail_on_start", w.cfg.ArchiveTailOnStart,
			"last_completed", w.cursor.Last().String(),
			"current_utc_hour", head.String(),
		)
	}

	if last := w.cursor.Last(); last.String() != "" {
		w.met.SetGauge(w.cfg.MetricArchiveLastCompletedUnix, float64(last.StartUnix()))
	}

	head := archivehour.CurrentUTC(w.now())
	fetched := 0
	for fetched < w.cfg.ArchiveMaxBatch {
		next, err := w.cursor.Next()
		if err != nil {
			return err
		}
		if next.StartUTC().After(head.StartUTC()) {
			break
		}

		body, err := w.client.Fetch(ctx, next)
		if errors.Is(err, ErrNotReady) {
			break
		}
		if err != nil {
			w.met.IncCounter(w.cfg.MetricArchiveFetchErrorsTotal)
			return err
		}

		lines, err := ValidateGzipNDJSON(body)
		if err != nil {
			w.met.IncCounter(w.cfg.MetricArchiveFetchErrorsTotal)
			return err
		}
		if err := w.handle(ctx, next, body, lines); err != nil {
			w.met.IncCounter(w.cfg.MetricArchiveFetchErrorsTotal)
			return err
		}
		if err := w.cursor.Advance(next); err != nil {
			w.met.IncCounter(w.cfg.MetricArchiveFetchErrorsTotal)
			return err
		}
		w.met.IncCounter(w.cfg.MetricArchiveFetchTotal)
		w.met.SetGauge(w.cfg.MetricArchiveLastCompletedUnix, float64(next.StartUnix()))
		fetched++
	}
	return nil
}

func (w *Worker) bootstrapCursor() error {
	if w.store != nil {
		last, ok, err := w.store.Load()
		if err != nil {
			return err
		}
		if ok {
			w.cursor.InitFromCheckpoint(last)
			return nil
		}
	}
	return w.initCursor()
}

func (w *Worker) initCursor() error {
	if w.cfg.ArchiveTailOnStart {
		w.cursor.InitTail(archivehour.CurrentUTC(w.now()))
		return nil
	}
	if w.cfg.ArchiveStartHour == nil {
		return errors.New("PRAVAHA_GITHUB_ARCHIVE_START_HOUR is required when PRAVAHA_GITHUB_ARCHIVE_TAIL_ON_START=false")
	}
	start := *w.cfg.ArchiveStartHour
	w.cursor.InitFromCheckpoint(start.Add(-1))
	return nil
}
