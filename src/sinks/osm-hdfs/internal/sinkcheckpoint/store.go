package sinkcheckpoint

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/offsets"
)

var (
	ErrAlreadyProcessed = errors.New("hdfs sink checkpoint: already processed")
	ErrOffsetGap        = errors.New("hdfs sink checkpoint: offset gap")
)

const schemaVersion = 1

type position struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
}

type record struct {
	SchemaVersion int                 `json:"schema_version"`
	Partitions    map[string]position `json:"partitions"`
}

type Store struct {
	path string
	mu   sync.Mutex
}

func OpenFile(path string) (*Store, error) {
	if path == "" {
		return nil, errors.New("hdfs sink checkpoint path is required")
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("hdfs sink checkpoint dir: %w", err)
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
			return record{SchemaVersion: schemaVersion, Partitions: map[string]position{}}, nil
		}
		return record{}, err
	}
	var rec record
	if err := json.Unmarshal(data, &rec); err != nil {
		return record{}, fmt.Errorf("decode hdfs sink checkpoint: %w", err)
	}
	if rec.SchemaVersion != schemaVersion {
		return record{}, fmt.Errorf("unsupported hdfs sink checkpoint schema %d", rec.SchemaVersion)
	}
	if rec.Partitions == nil {
		rec.Partitions = map[string]position{}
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

func (s *Store) SaveRange(topic string, r offsets.Range) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, err := s.loadLocked()
	if err != nil {
		return err
	}
	key := partitionKey(topic, r.Partition)
	if prev, ok := rec.Partitions[key]; ok {
		if r.LastOffset <= prev.Offset {
			return nil
		}
		if r.FirstOffset > prev.Offset+1 {
			return fmt.Errorf("%w: partition %s last=%d batch_first=%d", ErrOffsetGap, key, prev.Offset, r.FirstOffset)
		}
	}
	rec.Partitions[key] = position{
		Topic:     topic,
		Partition: r.Partition,
		Offset:    r.LastOffset,
	}
	return s.saveLocked(rec)
}