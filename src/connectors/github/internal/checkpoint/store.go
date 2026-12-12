package checkpoint

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archivehour"
)

// Record is the on-disk checkpoint schema (ADR 0026).
type Record struct {
	LastCompletedHour string `json:"last_completed_hour"`
}

// Store persists the last fully ingested archive hour.
type Store interface {
	Load() (last archivehour.Hour, found bool, err error)
	Save(last archivehour.Hour) error
}

// FileStore stores a checkpoint as JSON at a fixed path.
type FileStore struct {
	path string
	mu   sync.Mutex
}

// OpenFile opens or prepares a file-backed checkpoint store.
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

func (s *FileStore) Load() (archivehour.Hour, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return archivehour.Hour{}, false, nil
		}
		return archivehour.Hour{}, false, err
	}
	var rec Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return archivehour.Hour{}, false, fmt.Errorf("decode checkpoint: %w", err)
	}
	if rec.LastCompletedHour == "" {
		return archivehour.Hour{}, false, fmt.Errorf("checkpoint missing last_completed_hour")
	}
	h, err := archivehour.Parse(rec.LastCompletedHour)
	if err != nil {
		return archivehour.Hour{}, false, fmt.Errorf("checkpoint hour: %w", err)
	}
	return h, true, nil
}

func (s *FileStore) Save(last archivehour.Hour) error {
	if last.String() == "" {
		return errors.New("last_completed_hour is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	rec := Record{LastCompletedHour: last.String()}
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
