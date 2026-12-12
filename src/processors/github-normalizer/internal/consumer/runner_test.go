package consumer

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	githubnorm "github.com/KarthikSJ97/pravaha/src/processors/github-normalizer/internal/config"
)

func TestRunExitsOnCancelWhenDisabled(t *testing.T) {
	cfg := githubnorm.Config{
		WorkerEnabled:       false,
		WorkerEnabledMetric: "pravaha_github_normalizer_worker_enabled",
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
