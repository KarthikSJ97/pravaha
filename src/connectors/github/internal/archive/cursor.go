package archive

import (
	"errors"

	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archivehour"
)

// Cursor tracks the last completed archive hour in memory.
type Cursor struct {
	last archivehour.Hour
	init bool
}

func (c *Cursor) Initialized() bool { return c.init }

func (c *Cursor) Last() archivehour.Hour {
	if !c.init {
		return archivehour.Hour{}
	}
	return c.last
}

// Next returns the hour after the last completed one.
func (c *Cursor) Next() (archivehour.Hour, error) {
	if !c.init {
		return archivehour.Hour{}, errors.New("cursor not initialized")
	}
	return c.last.Next(), nil
}

func (c *Cursor) InitTail(now archivehour.Hour) {
	c.last = now.Add(-1)
	c.init = true
}

func (c *Cursor) InitFromCheckpoint(lastCompleted archivehour.Hour) {
	c.last = lastCompleted
	c.init = true
}

func (c *Cursor) Advance(completed archivehour.Hour) error {
	if !c.init {
		c.last = completed
		c.init = true
		return nil
	}
	expected := c.last.Next()
	if completed.String() != expected.String() {
		return errors.New("archive hour gap detected")
	}
	c.last = completed
	return nil
}
