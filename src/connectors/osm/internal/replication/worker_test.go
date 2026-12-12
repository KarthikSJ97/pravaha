package replication

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	osmconfig "github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

func testReplicationConfig(t *testing.T, base string) osmconfig.Config {
	t.Helper()
	config.SetTestEnv(t)
	t.Setenv("PRAVAHA_OSM_RAW_TOPIC", "pravaha.osm.raw.replication")
	t.Setenv("PRAVAHA_OSM_POLL_INTERVAL", "60s")
	t.Setenv("PRAVAHA_OSM_WORKER_ENABLED", "true")
	t.Setenv("PRAVAHA_METRIC_OSM_WORKER_ENABLED", "pravaha_osm_worker_enabled")
	t.Setenv("PRAVAHA_OSM_REPLICATION_BASE_URL", base)
	t.Setenv("PRAVAHA_OSM_HTTP_TIMEOUT", "5s")
	t.Setenv("PRAVAHA_OSM_FETCH_MAX_ATTEMPTS", "3")
	t.Setenv("PRAVAHA_OSM_FETCH_RETRY_BASE_DELAY", "10ms")
	t.Setenv("PRAVAHA_OSM_REPLICATION_MAX_BATCH", "10")
	t.Setenv("PRAVAHA_OSM_REPLICATION_TAIL_ON_START", "false")
	t.Setenv("PRAVAHA_OSM_REPLICATION_START_SEQUENCE", "1")
	t.Setenv("PRAVAHA_METRIC_OSM_REPLICATION_LAST_SEQUENCE", "pravaha_osm_replication_last_sequence")
	t.Setenv("PRAVAHA_METRIC_OSM_REPLICATION_FETCH_TOTAL", "pravaha_osm_replication_fetch_total")
	t.Setenv("PRAVAHA_METRIC_OSM_REPLICATION_FETCH_ERRORS_TOTAL", "pravaha_osm_replication_fetch_errors_total")
	t.Setenv("PRAVAHA_METRIC_OSM_REPLICATION_GAP_TOTAL", "pravaha_osm_replication_gap_total")

	cfg, err := osmconfig.Load()
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestWorkerFetchesContiguousSequence(t *testing.T) {
	var fetched []int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/state.txt"):
			_, _ = io.WriteString(w, "sequenceNumber=2\ntimestamp=2025-01-01T00:00:00Z\n")
		case strings.HasSuffix(r.URL.Path, "/000/000/001.osc.gz"):
			_, _ = w.Write([]byte("diff1"))
		case strings.HasSuffix(r.URL.Path, "/000/000/002.osc.gz"):
			_, _ = w.Write([]byte("diff2"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := testReplicationConfig(t, srv.URL)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	met := metrics.New("test")
	w := NewWorker(cfg, log, met, func(_ context.Context, seq int64, _ []byte) error {
		fetched = append(fetched, seq)
		return nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := w.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if len(fetched) != 2 || fetched[0] != 1 || fetched[1] != 2 {
		t.Fatalf("fetched: %v", fetched)
	}
}

func TestWorkerDoesNotAdvancePastMissingDiff(t *testing.T) {
	var fetches atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/state.txt") {
			_, _ = io.WriteString(w, "sequenceNumber=3\ntimestamp=2025-01-01T00:00:00Z\n")
			return
		}
		if strings.HasSuffix(r.URL.Path, "/000/000/001.osc.gz") {
			fetches.Add(1)
			_, _ = w.Write([]byte("ok"))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	cfg := testReplicationConfig(t, srv.URL)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	met := metrics.New("test")
	w := NewWorker(cfg, log, met, func(_ context.Context, seq int64, _ []byte) error {
		if seq != 1 {
			t.Fatalf("unexpected seq %d", seq)
		}
		return nil
	})

	ctx := context.Background()
	if err := w.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if err := w.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if fetches.Load() != 1 {
		t.Fatalf("diff 1 fetched %d times; cursor must not skip to 3", fetches.Load())
	}
}