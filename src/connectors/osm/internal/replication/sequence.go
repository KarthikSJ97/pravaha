package replication

import "fmt"

// Cursor tracks the last successfully fetched replication sequence (in-memory slice 3).
type Cursor struct {
	last int64
	ok   bool
}

// InitFromCheckpoint resumes after lastSequence was durably accepted (next = lastSequence+1).
func (c *Cursor) InitFromCheckpoint(lastSequence int64) error {
	if lastSequence < 0 {
		return fmt.Errorf("last sequence must be >= 0")
	}
	c.last = lastSequence
	c.ok = true
	return nil
}

// InitTail sets the cursor to head so only sequences > head are fetched (live tail).
func (c *Cursor) InitTail(head int64) {
	c.last = head
	c.ok = true
}

// InitAt sets the cursor so the next expected sequence is start (start will be fetched first).
func (c *Cursor) InitAt(start int64) error {
	if start < 0 {
		return fmt.Errorf("start sequence must be >= 0")
	}
	if start == 0 {
		c.last = 0
		c.ok = true
		return nil
	}
	c.last = start - 1
	c.ok = true
	return nil
}

func (c *Cursor) Initialized() bool { return c.ok }

// Next is the sequence number required on the next successful fetch.
func (c *Cursor) Next() int64 {
	if !c.ok {
		return 0
	}
	return c.last + 1
}

// Advance records successful fetch of seq; rejects skips.
func (c *Cursor) Advance(seq int64) error {
	if !c.ok {
		return fmt.Errorf("cursor not initialized")
	}
	want := c.last + 1
	if seq != want {
		return fmt.Errorf("sequence skip: got %d want %d", seq, want)
	}
	c.last = seq
	return nil
}

func (c *Cursor) Last() int64 { return c.last }