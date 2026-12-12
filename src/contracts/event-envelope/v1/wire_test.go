package v1

import "testing"

func TestParseAndValidate(t *testing.T) {
	_, err := ParseAndValidate([]byte(`{"schema_version":1}`))
	if err == nil {
		t.Fatal("expected validation error")
	}
}