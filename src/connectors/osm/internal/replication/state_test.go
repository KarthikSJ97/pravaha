package replication

import "testing"

func TestParseState(t *testing.T) {
	body := "#Sat Dec 12 00:00:00 UTC 2025\nsequenceNumber=12345\ntimestamp=2025-12-12T00:00:00Z\n"
	st, err := ParseState(body)
	if err != nil {
		t.Fatal(err)
	}
	if st.Sequence != 12345 || st.Timestamp == "" {
		t.Fatalf("state: %+v", st)
	}
}