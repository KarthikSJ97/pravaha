package runner

import (
	"testing"
	"time"
)

func TestPacingInterval(t *testing.T) {
	d := pacingInterval(10, 2)
	if d != 50*time.Millisecond {
		t.Fatalf("got %v", d)
	}
}