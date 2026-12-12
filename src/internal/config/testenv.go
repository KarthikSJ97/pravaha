package config

import "testing"

// SetTestEnv applies minimal PRAVAHA_* variables for unit tests (not used in production).
func SetTestEnv(t *testing.T) {
	t.Helper()
	t.Setenv("PRAVAHA_SERVICE_NAME", "test-service")
	t.Setenv("PRAVAHA_HTTP_ADDR", ":8080")
	t.Setenv("PRAVAHA_SHUTDOWN_TIMEOUT", "15s")
	t.Setenv("PRAVAHA_LOG_LEVEL", "info")
	t.Setenv("PRAVAHA_LOG_FORMAT", "json")
	t.Setenv("PRAVAHA_REQUIRE_KAFKA", "false")
	t.Setenv("PRAVAHA_KAFKA_BROKERS", "")
}