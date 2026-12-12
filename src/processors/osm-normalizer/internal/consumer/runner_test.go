package consumer

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	normconfig "github.com/KarthikSJ97/pravaha/src/processors/osm-normalizer/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

func TestRunExitsWhenWorkerDisabled(t *testing.T) {
	cfg := normconfig.Config{
		WorkerEnabled:       false,
		WorkerEnabledMetric: "pravaha_osm_normalizer_worker_enabled",
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	r := New(cfg, log, metrics.New("test"))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		r.Run(ctx)
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout")
	}
}