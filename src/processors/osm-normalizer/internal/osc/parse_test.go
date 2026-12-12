package osc

import (
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestParseOSCMinimalFixture(t *testing.T) {
	path := filepath.Join("testdata", "minimal.osc.xml")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	changes, err := ParseOSC(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 3 {
		t.Fatalf("changes: %+v", changes)
	}
	if changes[0].Action != "create" || changes[0].Type != "node" || changes[0].ID != "100" {
		t.Fatalf("create: %+v", changes[0])
	}
	if changes[1].Type != "way" || changes[1].Version != "3" {
		t.Fatalf("modify: %+v", changes[1])
	}
	if changes[2].Action != "delete" || changes[2].Type != "relation" {
		t.Fatalf("delete: %+v", changes[2])
	}
}

func TestSourceEventIDStable(t *testing.T) {
	id := SourceEventID(42, Change{Action: "modify", Type: "node", ID: "1", Version: "2"})
	want := "osm:42:node:1:v2:modify"
	if id != want {
		t.Fatalf("got %q want %q", id, want)
	}
}

func TestToEnvelopeValidates(t *testing.T) {
	ch := Change{Action: "create", Type: "node", ID: "1", Version: "1", RawXML: "<node/>"}
	e, err := ToEnvelope(5, ch, time.Unix(0, 0).UTC())
	if err != nil {
		t.Fatal(err)
	}
	if e.SourceEventID == "" || e.Source != "osm" {
		t.Fatalf("%+v", e)
	}
}

func TestDecompressIfGzip(t *testing.T) {
	plain := []byte("<osmChange/>")
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write(plain)
	_ = zw.Close()
	out, err := DecompressIfGzip(buf.Bytes())
	if err != nil || string(out) != string(plain) {
		t.Fatalf("got %q err=%v", out, err)
	}
}