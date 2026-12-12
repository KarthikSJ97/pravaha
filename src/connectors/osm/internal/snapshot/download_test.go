package snapshot

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDownloadStoresAndHashes(t *testing.T) {
	payload := []byte("fake-pbf-content")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	dir := t.TempDir()
	dest := filepath.Join(dir, "karnataka.osm.pbf")
	manifestPath := filepath.Join(dir, "manifest.json")
	dl := NewDownloader(5*time.Second, 3, time.Millisecond)

	res, err := dl.Download(context.Background(), srv.URL, dest, manifestPath, "Karnataka, IN", false, Manifest{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Skipped {
		t.Fatal("expected download")
	}
	got, err := os.ReadFile(dest)
	if err != nil || string(got) != string(payload) {
		t.Fatalf("file content mismatch: %v", err)
	}
	if res.Manifest.SizeBytes != int64(len(payload)) || res.Manifest.SHA256 == "" {
		t.Fatalf("manifest: %+v", res.Manifest)
	}
	read, err := ReadManifest(manifestPath)
	if err != nil || read.SHA256 != res.Manifest.SHA256 {
		t.Fatal(err)
	}
}

func TestDownloadSkipsWhenChecksumMatches(t *testing.T) {
	dir := t.TempDir()
	dest := filepath.Join(dir, "karnataka.osm.pbf")
	if err := os.WriteFile(dest, []byte("same"), 0o600); err != nil {
		t.Fatal(err)
	}
	existing := NewManifest("Karnataka", "http://old", dest, mustHash(t, dest), 4, time.Now())

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Fatal("should not download")
	}))
	defer srv.Close()

	dl := NewDownloader(5*time.Second, 1, time.Millisecond)
	res, err := dl.Download(context.Background(), srv.URL, dest, filepath.Join(dir, "m.json"), "Karnataka", true, existing)
	if err != nil || !res.Skipped {
		t.Fatalf("skip: res=%+v err=%v", res, err)
	}
}

func mustHash(t *testing.T, path string) string {
	t.Helper()
	s, err := fileSHA256(path)
	if err != nil {
		t.Fatal(err)
	}
	return s
}