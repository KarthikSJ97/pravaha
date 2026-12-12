package v1

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestExampleDocumentValidates(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("example.json"))
	if err != nil {
		t.Fatal(err)
	}
	var e Envelope
	if err := json.Unmarshal(data, &e); err != nil {
		t.Fatal(err)
	}
	if err := e.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestValidateRejectsWrongVersion(t *testing.T) {
	e := Envelope{
		SchemaVersion: 2,
		Source:        "osm",
		SourceEventID: "x",
		IngestedAt:    time.Now().UTC(),
		PayloadFormat: "raw",
		Payload:       json.RawMessage(`"y"`),
	}
	if err := e.Validate(); err == nil {
		t.Fatal("expected error")
	}
}