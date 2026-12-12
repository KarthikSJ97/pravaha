package batch

import "testing"

func TestAccumulatorReady(t *testing.T) {
	acc, err := New(2, 100)
	if err != nil {
		t.Fatal(err)
	}
	if acc.Ready() {
		t.Fatal("empty not ready")
	}
	_ = acc.Add([]byte("a"))
	if acc.Ready() {
		t.Fatal("one record below max")
	}
	_ = acc.Add([]byte("b"))
	if !acc.Ready() {
		t.Fatal("expected ready at max records")
	}
}