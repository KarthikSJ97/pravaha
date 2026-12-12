package snapshot

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// Manifest records provenance for a downloaded regional extract (ADR 0006).
type Manifest struct {
	SchemaVersion    int       `json:"schema_version"`
	GeographicScope  string    `json:"geographic_scope"`
	SourceURL        string    `json:"source_url"`
	DownloadedAt     time.Time `json:"downloaded_at"`
	SHA256           string    `json:"sha256_hex"`
	SizeBytes        int64     `json:"size_bytes"`
	LocalPath        string    `json:"local_path"`
	PayloadFormat    string    `json:"payload_format"`
	ExtractTimestamp string    `json:"extract_timestamp_hint,omitempty"`
}

const manifestSchemaVersion = 1

func NewManifest(scope, sourceURL, localPath, sha256Hex string, size int64, at time.Time) Manifest {
	return Manifest{
		SchemaVersion:   manifestSchemaVersion,
		GeographicScope: scope,
		SourceURL:       sourceURL,
		DownloadedAt:    at.UTC(),
		SHA256:          sha256Hex,
		SizeBytes:       size,
		LocalPath:       localPath,
		PayloadFormat:   "osm.pbf",
	}
}

func WriteManifest(path string, m Manifest) error {
	if m.SchemaVersion == 0 {
		return fmt.Errorf("invalid manifest")
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func ReadManifest(path string) (Manifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Manifest{}, err
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return Manifest{}, fmt.Errorf("decode manifest: %w", err)
	}
	if m.SchemaVersion != manifestSchemaVersion {
		return Manifest{}, fmt.Errorf("unsupported manifest schema %d", m.SchemaVersion)
	}
	return m, nil
}