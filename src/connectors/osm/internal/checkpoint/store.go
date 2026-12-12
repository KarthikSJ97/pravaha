package checkpoint

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// ErrNotFound indicates no checkpoint has been written yet.
var ErrNotFound = errors.New("checkpoint not found")

// Record is the on-disk checkpoint schema.
type Record struct {
	LastSequence int64 `json:"last_sequence"`
}

// Store persists the last replication sequence durably accepted to Kafka.
type Store interface {
	Load() (lastSequence int64, found bool, err error)
	Save(lastSequence int64) error
}

// FileStore stores a checkpoint as JSON at a fixed path.
type FileStore struct {
	path string
	mu   sync.Mutex
}

func OpenFile(path string) (*FileStore, error) {
	if path == "" {
		return nil, errors.New("checkpoint path is required")
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("checkpoint dir: %w", err)
	}
	return &FileStore{path: path}, nil
}

func (s *FileStore) Load() (int64, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, false, nil
		}
		return 0, false, err
	}
	var rec Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return 0, false, fmt.Errorf("decode checkpoint: %w", err)
	}
	if rec.LastSequence < 0 {
		return 0, false, fmt.Errorf("invalid last_sequence %d", rec.LastSequence)
	}
	return rec.LastSequence, true, nil
}

func (s *FileStore) Save(lastSequence int64) error {
	if lastSequence < 0 {
		return fmt.Errorf("last_sequence must be >= 0")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	rec := Record{LastSequence: lastSequence}
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return fmt.Errorf("write checkpoint temp: %w", err)
	}
	if err := os.Rename(tmp, s.path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("commit checkpoint: %w", err)
	}
	return nil
}