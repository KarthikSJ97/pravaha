package quarantine

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const schemaVersion = 1

// Record is a durable quarantine unit (schema v1).
type Record struct {
	SchemaVersion        int       `json:"schema_version"`
	Stage                string    `json:"stage"`
	Reason               string    `json:"reason"`
	Error                string    `json:"error"`
	SourceTopic          string    `json:"source_topic"`
	Partition            int       `json:"partition"`
	Offset               int64     `json:"offset"`
	ReplicationSequence  int64     `json:"replication_sequence,omitempty"`
	RecordedAt           time.Time `json:"recorded_at"`
	PayloadBase64        string    `json:"payload_base64"`
	PayloadTruncated     bool      `json:"payload_truncated,omitempty"`
}

// Writer lands quarantine JSON atomically under root.
type Writer struct {
	root    string
	maxBytes int
}

func NewWriter(root string, maxPayloadBytes int) (*Writer, error) {
	root = strings.TrimSpace(root)
	if root == "" {
		return nil, fmt.Errorf("quarantine root is required")
	}
	if maxPayloadBytes < 1 {
		return nil, fmt.Errorf("quarantine max payload bytes must be positive")
	}
	return &Writer{root: filepath.Clean(root), maxBytes: maxPayloadBytes}, nil
}

func (w *Writer) Write(rec Record) (string, error) {
	if rec.Stage == "" || rec.SourceTopic == "" {
		return "", fmt.Errorf("incomplete quarantine record")
	}
	rec.SchemaVersion = schemaVersion
	if rec.RecordedAt.IsZero() {
		rec.RecordedAt = time.Now().UTC()
	}
	rel := filepath.FromSlash(fmt.Sprintf("ingest_date=%s/%s-%d-%d.json",
		rec.RecordedAt.UTC().Format("2006-01-02"),
		sanitizeTopic(rec.SourceTopic), rec.Partition, rec.Offset))
	dest := filepath.Join(w.root, rel)
	if err := os.MkdirAll(filepath.Dir(dest), 0o750); err != nil {
		return "", err
	}
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return "", err
	}
	tmp := dest + ".tmp"
	if err := os.WriteFile(tmp, data, 0o640); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	return rel, nil
}

func (w *Writer) EncodePayload(payload []byte) (b64 string, truncated bool) {
	if len(payload) <= w.maxBytes {
		return base64.StdEncoding.EncodeToString(payload), false
	}
	return base64.StdEncoding.EncodeToString(payload[:w.maxBytes]), true
}

func sanitizeTopic(topic string) string {
	return strings.NewReplacer(".", "_", "/", "_").Replace(topic)
}