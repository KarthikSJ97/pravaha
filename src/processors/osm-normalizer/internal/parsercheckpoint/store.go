package parsercheckpoint

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

var (
	// ErrAlreadyProcessed indicates this offset was checkpointed earlier.
	ErrAlreadyProcessed = errors.New("parser checkpoint: already processed")
	// ErrOffsetGap indicates a missing raw offset versus checkpoint.
	ErrOffsetGap = errors.New("parser checkpoint: offset gap")
)

const schemaVersion = 1

// Position is one committed raw Kafka offset.
type Position struct {
	Topic               string `json:"topic"`
	Partition           int    `json:"partition"`
	Offset              int64  `json:"offset"`
	ReplicationSequence int64  `json:"replication_sequence,omitempty"`
}

type record struct {
	SchemaVersion int                  `json:"schema_version"`
	Partitions    map[string]Position  `json:"partitions"`
}

// Store persists parser offsets per topic:partition.
type Store struct {
	path string
	mu   sync.Mutex
}

func OpenFile(path string) (*Store, error) {
	if path == "" {
		return nil, errors.New("parser checkpoint path is required")
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("parser checkpoint dir: %w", err)
	}
	return &Store{path: path}, nil
}

func partitionKey(topic string, partition int) string {
	return fmt.Sprintf("%s:%d", topic, partition)
}

func (s *Store) loadLocked() (record, error) {
	data, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return record{SchemaVersion: schemaVersion, Partitions: map[string]Position{}}, nil
		}
		return record{}, err
	}
	var rec record
	if err := json.Unmarshal(data, &rec); err != nil {
		return record{}, fmt.Errorf("decode parser checkpoint: %w", err)
	}
	if rec.SchemaVersion != schemaVersion {
		return record{}, fmt.Errorf("unsupported parser checkpoint schema %d", rec.SchemaVersion)
	}
	if rec.Partitions == nil {
		rec.Partitions = map[string]Position{}
	}
	return rec, nil
}

func (s *Store) saveLocked(rec record) error {
	rec.SchemaVersion = schemaVersion
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// ValidateNext checks monotonicity before processing a message.
func (s *Store) ValidateNext(topic string, partition int, offset int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, err := s.loadLocked()
	if err != nil {
		return err
	}
	key := partitionKey(topic, partition)
	pos, ok := rec.Partitions[key]
	if !ok {
		return nil
	}
	if offset <= pos.Offset {
		return ErrAlreadyProcessed
	}
	if offset > pos.Offset+1 {
		return fmt.Errorf("%w: partition %s last=%d got=%d", ErrOffsetGap, key, pos.Offset, offset)
	}
	return nil
}

// Save records a successfully normalized raw offset.
func (s *Store) Save(topic string, partition int, offset, replicationSequence int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, err := s.loadLocked()
	if err != nil {
		return err
	}
	key := partitionKey(topic, partition)
	if prev, ok := rec.Partitions[key]; ok {
		if offset <= prev.Offset {
			return ErrAlreadyProcessed
		}
		if offset > prev.Offset+1 {
			return fmt.Errorf("%w: partition %s last=%d got=%d", ErrOffsetGap, key, prev.Offset, offset)
		}
	}
	rec.Partitions[key] = Position{
		Topic:               topic,
		Partition:           partition,
		Offset:              offset,
		ReplicationSequence: replicationSequence,
	}
	return s.saveLocked(rec)
}

// LastOffset returns the checkpointed offset for a partition, if any.
func (s *Store) LastOffset(topic string, partition int) (int64, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, err := s.loadLocked()
	if err != nil {
		return 0, false, err
	}
	pos, ok := rec.Partitions[partitionKey(topic, partition)]
	if !ok {
		return 0, false, nil
	}
	return pos.Offset, true, nil
}