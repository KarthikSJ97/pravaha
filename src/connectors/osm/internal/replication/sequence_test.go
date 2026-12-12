package replication

import "testing"

func TestCursorNoSkip(t *testing.T) {
	var c Cursor
	if err := c.InitAt(1); err != nil {
		t.Fatal(err)
	}
	if c.Next() != 1 {
		t.Fatal("next")
	}
	if err := c.Advance(2); err == nil {
		t.Fatal("expected skip error")
	}
	if err := c.Advance(1); err != nil {
		t.Fatal(err)
	}
	if c.Last() != 1 {
		t.Fatal("last")
	}
}

func TestCursorTail(t *testing.T) {
	var c Cursor
	c.InitTail(99)
	if c.Next() != 100 {
		t.Fatalf("next %d", c.Next())
	}
}