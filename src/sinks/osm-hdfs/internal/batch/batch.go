package batch

import (
	"bytes"
	"fmt"
	"time"

)

// Accumulator collects Kafka message values until limits are hit.
type Accumulator struct {
	maxRecords int
	maxBytes   int
	buf        bytes.Buffer
	records    int
}

func New(maxRecords, maxBytes int) (*Accumulator, error) {
	if maxRecords < 1 || maxBytes < 1 {
		return nil, fmt.Errorf("batch limits must be positive")
	}
	return &Accumulator{maxRecords: maxRecords, maxBytes: maxBytes}, nil
}

func (a *Accumulator) Len() int { return a.records }

func (a *Accumulator) Ready() bool {
	if a.records == 0 {
		return false
	}
	return a.records >= a.maxRecords || a.buf.Len() >= a.maxBytes
}

func (a *Accumulator) Add(line []byte) error {
	if a.records >= a.maxRecords {
		return fmt.Errorf("batch full")
	}
	if len(line) == 0 {
		return fmt.Errorf("empty line")
	}
	if a.buf.Len()+len(line)+1 > a.maxBytes && a.records > 0 {
		return fmt.Errorf("batch bytes full")
	}
	if a.buf.Len() > 0 {
		a.buf.WriteByte('\n')
	}
	a.buf.Write(line)
	a.records++
	return nil
}

func (a *Accumulator) Bytes() []byte { return append([]byte(nil), a.buf.Bytes()...) }

func (a *Accumulator) Reset() {
	a.buf.Reset()
	a.records = 0
}

// ObjectPath builds a deterministic-relative path for a new batch file.
func ObjectPath(now time.Time) string {
	ts := now.UTC().UnixNano()
	return fmt.Sprintf("pravaha/normalized/osm/ingest_date=%s/batch-%d.ndjson",
		now.UTC().Format("2006-01-02"), ts)
}