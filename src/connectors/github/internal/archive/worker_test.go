package archive

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archivehour"
	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/checkpoint"
	githubconfig "github.com/KarthikSJ97/pravaha/src/connectors/github/internal/config"
	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/ingest"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

func testArchiveConfig(t *testing.T, base string) githubconfig.Config {
	t.Helper()
	githubconfig.SetTestEnv(t)
	t.Setenv("PRAVAHA_GITHUB_WORKER_ENABLED", "true")
	t.Setenv("PRAVAHA_GITHUB_ARCHIVE_BASE_URL", base)
	t.Setenv("PRAVAHA_GITHUB_HTTP_TIMEOUT", "5s")
	t.Setenv("PRAVAHA_GITHUB_FETCH_MAX_ATTEMPTS", "3")
	t.Setenv("PRAVAHA_GITHUB_FETCH_RETRY_BASE_DELAY", "10ms")
	t.Setenv("PRAVAHA_GITHUB_ARCHIVE_MAX_BATCH", "4")
	t.Setenv("PRAVAHA_GITHUB_ARCHIVE_TAIL_ON_START", "false")
	t.Setenv("PRAVAHA_GITHUB_ARCHIVE_START_HOUR", "2026-12-12-9")
	t.Setenv("PRAVAHA_GITHUB_CHECKPOINT_PATH", filepath.Join(t.TempDir(), "cp.json"))

	cfg, err := githubconfig.Load()
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestWorkerFetchesFromStartHour(t *testing.T) {
	payload := gzipTestLine(t, `{"id":"a"}`)
	var fetched []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/2026-12-12-9.json.gz"):
			_, _ = w.Write(payload)
		case strings.HasSuffix(r.URL.Path, "/2026-12-12-10.json.gz"):
			_, _ = w.Write(payload)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := testArchiveConfig(t, srv.URL)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	met := metrics.New("test")
	w := NewWorker(cfg, log, met, func(_ context.Context, hour archivehour.Hour, _ []byte, _ int) error {
		fetched = append(fetched, hour.String())
		return nil
	}, nil)
	w.now = func() time.Time {
		return time.Date(2026, 12, 12, 11, 0, 0, 0, time.UTC)
	}

	if err := w.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(fetched) != 2 || fetched[0] != "2026-12-12-9" || fetched[1] != "2026-12-12-10" {
		t.Fatalf("fetched: %v", fetched)
	}
}

func TestWorkerStopsOnMissingHour(t *testing.T) {
	payload := gzipTestLine(t, `{"id":"a"}`)
	var fetches int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetches++
		if strings.HasSuffix(r.URL.Path, "/2026-12-12-9.json.gz") {
			_, _ = w.Write(payload)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	cfg := testArchiveConfig(t, srv.URL)
	cfg.ArchiveMaxBatch = 10
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	w := NewWorker(cfg, log, metrics.New("test"), nil, nil)
	w.now = func() time.Time {
		return time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	}

	if err := w.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if fetches != 2 { // hour 10 returns 404 after successful 9
		t.Fatalf("fetches: %d", fetches)
	}
}

func TestWorkerResumesFromCheckpoint(t *testing.T) {
	payload := gzipTestLine(t, `{"id":"a"}`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/2026-12-12-10.json.gz") {
			_, _ = w.Write(payload)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	storePath := filepath.Join(t.TempDir(), "cp.json")
	store, err := checkpoint.OpenFile(storePath)
	if err != nil {
		t.Fatal(err)
	}
	nine, err := archivehour.Parse("2026-12-12-9")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(nine); err != nil {
		t.Fatal(err)
	}

	cfg := testArchiveConfig(t, srv.URL)
	cfg.CheckpointPath = storePath
	cfg.ArchiveMaxBatch = 1
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	h := ingest.NewCheckpointOnly(cfg, log, metrics.New("test"), store)
	w := NewWorker(cfg, log, metrics.New("test"), h.Handle, store)
	w.now = func() time.Time {
		return time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	}

	if err := w.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	got, ok, err := store.Load()
	if err != nil || !ok {
		t.Fatalf("load: ok=%v err=%v", ok, err)
	}
	if got.String() != "2026-12-12-10" {
		t.Fatalf("checkpoint: %q", got.String())
	}
}

func gzipTestLine(t *testing.T, line string) []byte {
	t.Helper()
	return gzipBytes(t, line)
}
