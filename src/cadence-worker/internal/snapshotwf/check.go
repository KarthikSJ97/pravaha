package snapshotwf

import (
	"encoding/json"
	"os"
	"strings"
)

type onDiskManifest struct {
	GeographicScope string `json:"geographic_scope"`
	PayloadFormat   string `json:"payload_format"`
}

// Check optionally reads a snapshot manifest. Missing file is present=false, not an error.
func Check(in Input, planned Result) (Result, error) {
	out := planned
	path := strings.TrimSpace(in.ManifestPath)
	if path == "" {
		path = planned.ExpectedManifestPath
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		out.Present = false
		return out, nil
	}
	var m onDiskManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return Result{}, err
	}
	out.Present = true
	out.GeographicScope = m.GeographicScope
	out.PayloadFormat = m.PayloadFormat
	return out, nil
}
