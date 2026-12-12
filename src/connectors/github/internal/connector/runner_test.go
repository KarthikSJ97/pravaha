package connector

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	githubconfig "github.com/KarthikSJ97/pravaha/src/connectors/github/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

func TestRunExitsOnCancel(t *testing.T) {
	cfg := githubconfig.Config{
		WorkerEnabled:       false,
		WorkerEnabledMetric: "pravaha_github_worker_enabled",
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
		t.Fatal("runner did not stop")
	}
}
