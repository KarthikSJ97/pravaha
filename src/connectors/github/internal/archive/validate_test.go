package archive

import (
	"bytes"
	"compress/gzip"
	"testing"
)

func gzipBytes(t *testing.T, lines ...string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	for _, line := range lines {
		if _, err := zw.Write([]byte(line)); err != nil {
			t.Fatal(err)
		}
		if _, err := zw.Write([]byte("\n")); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestValidateGzipNDJSONOK(t *testing.T) {
	payload := gzipBytes(t, `{"id":"1"}`, `{"id":"2"}`)
	n, err := ValidateGzipNDJSON(payload)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("lines: %d", n)
	}
}

func TestValidateGzipNDJSONRejectsBadLine(t *testing.T) {
	payload := gzipBytes(t, `not-json`)
	if _, err := ValidateGzipNDJSON(payload); err == nil {
		t.Fatal("expected error")
	}
}
