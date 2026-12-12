package commit

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/KarthikSJ97/pravaha/src/sinks/github-hdfs/internal/manifest"
	"github.com/KarthikSJ97/pravaha/src/internal/hdfssink/land"
	"github.com/KarthikSJ97/pravaha/src/internal/hdfssink/offsets"
	"github.com/KarthikSJ97/pravaha/src/internal/hdfssink/sinkcheckpoint"
	"github.com/segmentio/kafka-go"
)

// Finalizer lands NDJSON and manifest for one contiguous single-partition batch.
type Finalizer struct {
	Topic                  string
	PathPrefix             string
	Layout                 manifest.Layout
	EnvelopeSchemaVersion  int
	Lander                 *land.Filesystem
	Checkpoint             *sinkcheckpoint.Store
}

// Result is the outcome of a batch finalize attempt.
type Result struct {
	Manifest manifest.Batch
	Skipped  bool
}

// Finalize commits data + manifest + sink checkpoint.
func (f *Finalizer) Finalize(msgs []kafka.Message, data []byte, recordCount int) (Result, error) {
	if f.Lander == nil || f.Checkpoint == nil {
		return Result{}, fmt.Errorf("finalizer not configured")
	}
	rng, err := offsets.BuildContiguous(msgs)
	if err != nil {
		return Result{}, err
	}
	if recordCount != len(msgs) {
		return Result{}, fmt.Errorf("record count %d != kafka messages %d", recordCount, len(msgs))
	}

	times := make([]time.Time, len(msgs))
	for i, m := range msgs {
		times[i] = m.Time
	}
	ingestDate := manifest.IngestDate(times, time.Now().UTC())

	when := time.Now().UTC()
	m, err := manifest.New(f.Layout, f.Topic, rng, ingestDate, f.EnvelopeSchemaVersion, recordCount, data, when, f.PathPrefix)
	if err != nil {
		return Result{}, err
	}

	manifestAbs := filepath.Join(f.Lander.Root(), filepath.FromSlash(manifest.RelativePath(f.Layout, f.PathPrefix, m.BatchID)))
	dataAbs := filepath.Join(f.Lander.Root(), filepath.FromSlash(m.DataPath))

	if existing, err := manifest.ReadFile(manifestAbs); err == nil {
		if existing.BatchID != m.BatchID {
			return Result{}, fmt.Errorf("manifest batch_id mismatch")
		}
		if !existing.MatchesPayload(data) {
			return Result{}, fmt.Errorf("manifest exists with different payload")
		}
		if err := f.Checkpoint.SaveRange(f.Topic, rng); err != nil {
			return Result{}, err
		}
		return Result{Manifest: existing, Skipped: true}, nil
	} else if !os.IsNotExist(err) {
		return Result{}, err
	}

	if _, err := os.Stat(dataAbs); err == nil {
		existingData, readErr := os.ReadFile(dataAbs)
		if readErr != nil {
			return Result{}, readErr
		}
		if !m.MatchesPayload(existingData) {
			return Result{}, fmt.Errorf("data file exists with different payload for batch %s", m.BatchID)
		}
		if err := manifest.WriteAtomic(manifestAbs, m); err != nil {
			return Result{}, err
		}
		if err := f.Checkpoint.SaveRange(f.Topic, rng); err != nil {
			return Result{}, err
		}
		return Result{Manifest: m, Skipped: false}, nil
	} else if !os.IsNotExist(err) {
		return Result{}, err
	}

	if err := f.Lander.CommitBatch(m.DataPath, data); err != nil {
		return Result{}, err
	}
	if _, err := os.Stat(dataAbs); err != nil {
		return Result{}, fmt.Errorf("data file missing after commit: %w", err)
	}
	if err := manifest.WriteAtomic(manifestAbs, m); err != nil {
		return Result{}, err
	}
	if err := f.Checkpoint.SaveRange(f.Topic, rng); err != nil {
		return Result{}, err
	}
	return Result{Manifest: m, Skipped: false}, nil
}