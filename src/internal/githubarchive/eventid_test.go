package githubarchive

import "testing"

func TestEventIDString(t *testing.T) {
	id, err := EventID([]byte(`{"id":"abc-123","type":"PushEvent"}`))
	if err != nil || id != "abc-123" {
		t.Fatalf("id=%q err=%v", id, err)
	}
	if SourceUnitID(id) != "github:event:abc-123" {
		t.Fatal(SourceUnitID(id))
	}
}