package v1

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"github.com/KarthikSJ97/pravaha/src/internal/replay"
)

const schemaVersion = 1

// Unit is one genuine raw replication payload to republish.
type Unit struct {
	Sequence      int64  `json:"sequence"`
	RelativePath  string `json:"relative_path"`
	PayloadFormat string `json:"payload_format"`
}

// Manifest lists replay units relative to the manifest file directory.
type Manifest struct {
	SchemaVersion int    `json:"schema_version"`
	DatasetID     string `json:"dataset_id,omitempty"`
	Source        string `json:"source,omitempty"` // osm (default) or github
	Units         []Unit `json:"units"`
}

// DataSource returns osm or github (default osm).
func (m Manifest) DataSource() (string, error) {
	return replay.NormalizeSource(m.Source)
}

func LoadManifest(path string) (Manifest, string, error) {
	path = filepath.Clean(path)
	data, err := os.ReadFile(path)
	if err != nil {
		return Manifest{}, "", err
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return Manifest{}, "", fmt.Errorf("decode replay dataset manifest: %w", err)
	}
	if err := m.Validate(); err != nil {
		return Manifest{}, "", err
	}
	return m, filepath.Dir(path), nil
}

func (m Manifest) Validate() error {
	if m.SchemaVersion != schemaVersion {
		return fmt.Errorf("unsupported replay dataset schema %d", m.SchemaVersion)
	}
	if len(m.Units) == 0 {
		return fmt.Errorf("dataset has no units")
	}
	if _, err := m.DataSource(); err != nil {
		return err
	}
	for i, u := range m.Units {
		if u.Sequence < 0 {
			return fmt.Errorf("unit %d: invalid sequence", i)
		}
		if u.RelativePath == "" {
			return fmt.Errorf("unit %d: relative_path required", i)
		}
		if u.PayloadFormat == "" {
			return fmt.Errorf("unit %d: payload_format required", i)
		}
	}
	return nil
}