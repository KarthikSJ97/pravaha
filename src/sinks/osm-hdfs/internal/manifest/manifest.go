package manifest

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/offsets"
)

const schemaVersion = 1

// Batch links landed NDJSON to normalized Kafka offsets.
type Batch struct {
	SchemaVersion          int             `json:"schema_version"`
	BatchID                string          `json:"batch_id"`
	SourceTopic            string          `json:"source_topic"`
	CommittedAt            time.Time       `json:"committed_at"`
	EnvelopeSchemaVersion  int             `json:"envelope_schema_version"`
	RecordCount            int             `json:"record_count"`
	DataPath               string          `json:"data_path"`
	DataBytes              int             `json:"data_bytes"`
	DataSHA256Hex          string          `json:"data_sha256_hex"`
	OffsetRanges           []offsets.Range `json:"offset_ranges"`
}

func BatchID(topic string, r offsets.Range) string {
	canon := fmt.Sprintf("%s|%d:%d-%d", topic, r.Partition, r.FirstOffset, r.LastOffset)
	sum := sha256.Sum256([]byte(canon))
	return hex.EncodeToString(sum[:8])
}

func lakeRoot(pathPrefix string) string {
	if strings.TrimSpace(pathPrefix) == "" {
		return "pravaha"
	}
	return strings.Trim(strings.TrimSpace(pathPrefix), "/")
}

func DataPath(pathPrefix, ingestDate, batchID string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/normalized/osm/ingest_date=%s/batch-%s.ndjson",
		root, ingestDate, batchID)
}

func RelativePath(pathPrefix, batchID string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/metadata/manifests/normalized/osm/%s.manifest.json", root, batchID)
}

func New(topic string, r offsets.Range, ingestDate string, envelopeSchemaVersion int, recordCount int, data []byte, committedAt time.Time, pathPrefix string) (Batch, error) {
	if recordCount < 1 || len(data) == 0 {
		return Batch{}, fmt.Errorf("empty batch payload")
	}
	id := BatchID(topic, r)
	sum := sha256.Sum256(data)
	return Batch{
		SchemaVersion:         schemaVersion,
		BatchID:               id,
		SourceTopic:           topic,
		CommittedAt:           committedAt.UTC(),
		EnvelopeSchemaVersion: envelopeSchemaVersion,
		RecordCount:           recordCount,
		DataPath:              DataPath(pathPrefix, ingestDate, id),
		DataBytes:             len(data),
		DataSHA256Hex:         hex.EncodeToString(sum[:]),
		OffsetRanges:          []offsets.Range{r},
	}, nil
}

func (b Batch) Validate() error {
	if b.SchemaVersion != schemaVersion {
		return fmt.Errorf("unsupported manifest schema %d", b.SchemaVersion)
	}
	if b.BatchID == "" || b.SourceTopic == "" {
		return fmt.Errorf("incomplete manifest")
	}
	if len(b.OffsetRanges) != 1 {
		return fmt.Errorf("expected one offset range")
	}
	if b.RecordCount < 1 || b.DataBytes < 1 || b.DataSHA256Hex == "" {
		return fmt.Errorf("invalid batch payload metadata")
	}
	return nil
}

func Marshal(b Batch) ([]byte, error) {
	if err := b.Validate(); err != nil {
		return nil, err
	}
	return json.MarshalIndent(b, "", "  ")
}

func Parse(data []byte) (Batch, error) {
	var b Batch
	if err := json.Unmarshal(data, &b); err != nil {
		return Batch{}, fmt.Errorf("decode manifest: %w", err)
	}
	if err := b.Validate(); err != nil {
		return Batch{}, err
	}
	return b, nil
}

func WriteAtomic(path string, b Batch) error {
	payload, err := Marshal(b)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, payload, 0o640); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func ReadFile(path string) (Batch, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Batch{}, err
	}
	return Parse(data)
}

// IngestDate picks the UTC calendar date from message times when present.
func IngestDate(times []time.Time, fallback time.Time) string {
	var min time.Time
	for _, t := range times {
		if t.IsZero() {
			continue
		}
		if min.IsZero() || t.Before(min) {
			min = t
		}
	}
	if min.IsZero() {
		min = fallback
	}
	return min.UTC().Format("2006-01-02")
}

// MatchesPayload reports whether on-disk manifest describes the same bytes.
func (b Batch) MatchesPayload(data []byte) bool {
	sum := sha256.Sum256(data)
	return strings.EqualFold(b.DataSHA256Hex, hex.EncodeToString(sum[:]))
}