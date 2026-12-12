package replication

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/checkpoint"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

func TestWorkerResumesFromCheckpoint(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/state.txt"):
			_, _ = io.WriteString(w, "sequenceNumber=3\ntimestamp=2025-01-01T00:00:00Z\n")
		case strings.HasSuffix(r.URL.Path, "/000/000/002.osc.gz"):
			_, _ = w.Write([]byte("diff2"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	store, err := checkpoint.OpenFile(filepath.Join(t.TempDir(), "c.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(1); err != nil {
		t.Fatal(err)
	}

	cfg := testReplicationConfig(t, srv.URL)
	cfg.ReplicationTailOnStart = true

	var fetched []int64
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	w := NewWorker(cfg, log, metrics.New("test"), func(_ context.Context, seq int64, _ []byte) error {
		fetched = append(fetched, seq)
		if err := store.Save(seq); err != nil {
			return err
		}
		return nil
	}, store)

	if err := w.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(fetched) != 1 || fetched[0] != 2 {
		t.Fatalf("expected only seq 2 after checkpoint 1, got %v", fetched)
	}
}