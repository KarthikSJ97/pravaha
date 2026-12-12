package archivehour

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Hour is a UTC archive window identifier (GH Archive file name stem).
type Hour struct {
	t time.Time // UTC, truncated to hour
}

// Parse parses YYYY-MM-DD-H (H is 0–23, not zero-padded in URLs).
func Parse(s string) (Hour, error) {
	s = strings.TrimSpace(s)
	parts := strings.Split(s, "-")
	if len(parts) != 4 {
		return Hour{}, fmt.Errorf("hour %q: expected YYYY-MM-DD-H", s)
	}
	y, err := strconv.Atoi(parts[0])
	if err != nil {
		return Hour{}, fmt.Errorf("hour year: %w", err)
	}
	m, err := strconv.Atoi(parts[1])
	if err != nil {
		return Hour{}, fmt.Errorf("hour month: %w", err)
	}
	d, err := strconv.Atoi(parts[2])
	if err != nil {
		return Hour{}, fmt.Errorf("hour day: %w", err)
	}
	h, err := strconv.Atoi(parts[3])
	if err != nil {
		return Hour{}, fmt.Errorf("hour index: %w", err)
	}
	if h < 0 || h > 23 {
		return Hour{}, fmt.Errorf("hour index out of range: %d", h)
	}
	loc := time.UTC
	t := time.Date(y, time.Month(m), d, h, 0, 0, 0, loc)
	if t.Year() != y || int(t.Month()) != m || t.Day() != d || t.Hour() != h {
		return Hour{}, fmt.Errorf("hour %q: invalid calendar date", s)
	}
	return Hour{t: t}, nil
}

// String returns GH Archive stem form YYYY-MM-DD-H.
func (h Hour) String() string {
	if h.t.IsZero() {
		return ""
	}
	return fmt.Sprintf("%04d-%02d-%02d-%d",
		h.t.Year(), int(h.t.Month()), h.t.Day(), h.t.Hour())
}

// FileName returns the GH Archive object file name.
func (h Hour) FileName() string {
	return h.String() + ".json.gz"
}

// StartUTC returns the hour start instant in UTC.
func (h Hour) StartUTC() time.Time {
	return h.t.UTC()
}

// StartUnix returns UTC start as Unix seconds (for metrics).
func (h Hour) StartUnix() int64 {
	return h.StartUTC().Unix()
}

// Next returns the following UTC hour.
func (h Hour) Next() Hour {
	return Hour{t: h.t.Add(time.Hour)}
}

// Add returns hour plus n UTC hours.
func (h Hour) Add(n int) Hour {
	return Hour{t: h.t.Add(time.Duration(n) * time.Hour)}
}

// CurrentUTC truncates now to the current UTC hour.
func CurrentUTC(now time.Time) Hour {
	return Hour{t: now.UTC().Truncate(time.Hour)}
}
