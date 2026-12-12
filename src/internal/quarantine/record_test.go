package quarantine

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWriteAtomic(t *testing.T) {
	root := t.TempDir()
	w, err := NewWriter(root, 1024)
	if err != nil {
		t.Fatal(err)
	}
	b64, _ := w.EncodePayload([]byte("bad-osm"))
	rel, err := w.Write(Record{
		Stage:       "osm_normalizer_raw",
		Reason:      "osc_parse_failed",
		Error:       "xml: syntax error",
		SourceTopic: "pravaha.osm.raw.replication",
		Partition:   1,
		Offset:      42,
		PayloadBase64: b64,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, rel)); err != nil {
		t.Fatal(err)
	}
}