package replication

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

var (
	// ErrDiffNotReady indicates the diff for a sequence is not published yet (typically HTTP 404).
	ErrDiffNotReady = errors.New("replication diff not ready")
)

// Client fetches OSM replication state and diff objects over HTTP.
type Client struct {
	baseURL    string
	httpClient *http.Client
	maxAttempts int
	baseDelay   time.Duration
}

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

func (c *Client) StateURL() string  { return c.baseURL + "/state.txt" }
func (c *Client) DiffURL(seq int64) string {
	return c.baseURL + "/" + DiffObjectPath(seq)
}

func (c *Client) FetchState(ctx context.Context) (State, error) {
	body, status, err := c.get(ctx, c.StateURL())
	if err != nil {
		return State{}, err
	}
	if status != http.StatusOK {
		return State{}, fmt.Errorf("state.txt: http %d", status)
	}
	return ParseState(string(body))
}

func (c *Client) FetchDiff(ctx context.Context, seq int64) ([]byte, error) {
	body, status, err := c.get(ctx, c.DiffURL(seq))
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound {
		return nil, ErrDiffNotReady
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("diff %d: http %d", seq, status)
	}
	if len(body) == 0 {
		return nil, fmt.Errorf("diff %d: empty body", seq)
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
		if resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("http %d", resp.StatusCode)
			c.sleep(ctx, attempt)
			continue
		}
		return body, resp.StatusCode, nil
	}
	return nil, 0, fmt.Errorf("after %d attempts: %w", c.maxAttempts, lastErr)
}

func (c *Client) sleep(ctx context.Context, attempt int) {
	d := c.baseDelay * time.Duration(attempt)
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}