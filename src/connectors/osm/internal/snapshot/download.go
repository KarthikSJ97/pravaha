package snapshot

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"
)

// Downloader fetches a snapshot over HTTP into a local file atomically.
type Downloader struct {
	client      *http.Client
	maxAttempts int
	baseDelay   time.Duration
}

func NewDownloader(timeout time.Duration, maxAttempts int, baseDelay time.Duration) *Downloader {
	return &Downloader{
		client:      &http.Client{Timeout: timeout},
		maxAttempts: maxAttempts,
		baseDelay:   baseDelay,
	}
}

// Result of a successful download.
type Result struct {
	Manifest Manifest
	Skipped  bool
}

// Download stores the object at destPath and returns provenance metadata.
// If destPath exists and skipIfPresent matches checksum in existingManifest, returns Skipped.
func (d *Downloader) Download(ctx context.Context, sourceURL, destPath, manifestPath, scope string, skipIfPresent bool, existing Manifest) (Result, error) {
	if skipIfPresent {
		if info, err := os.Stat(destPath); err == nil && info.Size() > 0 && existing.SHA256 != "" {
			if sum, err := fileSHA256(destPath); err == nil && sum == existing.SHA256 {
				return Result{Manifest: existing, Skipped: true}, nil
			}
		}
	}

	body, err := d.get(ctx, sourceURL)
	if err != nil {
		return Result{}, err
	}
	defer body.Close()

	if err := os.MkdirAll(dirOf(destPath), 0o700); err != nil {
		return Result{}, err
	}
	tmp := destPath + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return Result{}, err
	}
	h := sha256.New()
	written, copyErr := io.Copy(f, io.TeeReader(body, h))
	closeErr := f.Close()
	if copyErr != nil {
		_ = os.Remove(tmp)
		return Result{}, copyErr
	}
	if closeErr != nil {
		_ = os.Remove(tmp)
		return Result{}, closeErr
	}
	if written == 0 {
		_ = os.Remove(tmp)
		return Result{}, fmt.Errorf("empty snapshot from %s", sourceURL)
	}
	if err := os.Rename(tmp, destPath); err != nil {
		_ = os.Remove(tmp)
		return Result{}, err
	}

	sha := hex.EncodeToString(h.Sum(nil))
	m := NewManifest(scope, sourceURL, destPath, sha, written, time.Now().UTC())
	if err := WriteManifest(manifestPath, m); err != nil {
		return Result{}, err
	}
	return Result{Manifest: m, Skipped: false}, nil
}

func (d *Downloader) get(ctx context.Context, url string) (io.ReadCloser, error) {
	var lastErr error
	for attempt := 1; attempt <= d.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("User-Agent", "pravaha-osm-connector/1.0 (+https://github.com/pravaha)")
		resp, err := d.client.Do(req)
		if err != nil {
			lastErr = err
			sleep(ctx, d.baseDelay, attempt)
			continue
		}
		if resp.StatusCode >= 500 {
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("http %d", resp.StatusCode)
			sleep(ctx, d.baseDelay, attempt)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("snapshot GET %s: http %d", url, resp.StatusCode)
		}
		return resp.Body, nil
	}
	return nil, fmt.Errorf("after %d attempts: %w", d.maxAttempts, lastErr)
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func dirOf(path string) string {
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] == '/' {
			return path[:i]
		}
	}
	return "."
}

func sleep(ctx context.Context, base time.Duration, attempt int) {
	t := time.NewTimer(base * time.Duration(attempt))
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}