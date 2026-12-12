package archive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archivehour"
)

// ErrNotReady indicates the archive hour object is not published yet (HTTP 404).
var ErrNotReady = errors.New("github archive hour not ready")

// Client fetches GH Archive hourly objects over HTTP.
type Client struct {
	baseURL     string
	httpClient  *http.Client
	maxAttempts int
	baseDelay   time.Duration
}

// NewClient constructs an archive HTTP client.
func NewClient(baseURL string, timeout time.Duration, maxAttempts int, baseDelay time.Duration) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		httpClient: &http.Client{
			Timeout: timeout,
		},
		maxAttempts: maxAttempts,
		baseDelay:   baseDelay,
	}
}

func (c *Client) ObjectURL(hour archivehour.Hour) string {
	return c.baseURL + "/" + hour.FileName()
}

// Fetch downloads the gzip archive for hour.
func (c *Client) Fetch(ctx context.Context, hour archivehour.Hour) ([]byte, error) {
	body, status, err := c.get(ctx, c.ObjectURL(hour))
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound {
		return nil, ErrNotReady
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("archive %s: http %d", hour.String(), status)
	}
	if len(body) == 0 {
		return nil, fmt.Errorf("archive %s: empty body", hour.String())
	}
	return body, nil
}

func (c *Client) get(ctx context.Context, url string) ([]byte, int, error) {
	var lastErr error
	for attempt := 1; attempt <= c.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, 0, err
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = err
			c.sleep(ctx, attempt)
			continue
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			c.sleep(ctx, attempt)
			continue
		}
		if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNotFound {
			return body, resp.StatusCode, nil
		}
		lastErr = fmt.Errorf("http %d", resp.StatusCode)
		if resp.StatusCode >= 500 {
			c.sleep(ctx, attempt)
			continue
		}
		return body, resp.StatusCode, lastErr
	}
	if lastErr != nil {
		return nil, 0, lastErr
	}
	return nil, 0, errors.New("archive fetch failed")
}

func (c *Client) sleep(ctx context.Context, attempt int) {
	if attempt >= c.maxAttempts {
		return
	}
	d := c.baseDelay * time.Duration(attempt)
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
