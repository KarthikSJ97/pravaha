package replication

import "testing"

func TestDiffObjectPath(t *testing.T) {
	cases := map[int64]string{
		12345:  "000/012/345.osc.gz",
		1000001: "001/000/001.osc.gz",
		0:      "000/000/000.osc.gz",
	}
	for seq, want := range cases {
		if got := DiffObjectPath(seq); got != want {
			t.Fatalf("seq %d: got %q want %q", seq, got, want)
		}
	}
}