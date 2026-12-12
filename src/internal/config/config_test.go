package config

import (
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("PRAVAHA_HTTP_ADDR", "")
	t.Setenv("PRAVAHA_SERVICE_NAME", "")
	t.Setenv("PRAVAHA_KAFKA_BROKERS", "")
	t.Setenv("PRAVAHA_REQUIRE_KAFKA", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Fatalf("HTTPAddr: got %q", cfg.HTTPAddr)
	}
	if cfg.ShutdownTimeout != 15*time.Second {
		t.Fatalf("ShutdownTimeout: got %v", cfg.ShutdownTimeout)
	}
	if cfg.LogFormat != "json" {
		t.Fatalf("LogFormat: got %q", cfg.LogFormat)
	}
}

func TestLoadKafkaBrokers(t *testing.T) {
	t.Setenv("PRAVAHA_KAFKA_BROKERS", "kafka:9092, kafka:9093 ")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.KafkaBrokers) != 2 || cfg.KafkaBrokers[0] != "kafka:9092" {
		t.Fatalf("brokers: %#v", cfg.KafkaBrokers)
	}
}

func TestLoadInvalidLogFormat(t *testing.T) {
	t.Setenv("PRAVAHA_LOG_FORMAT", "yaml")
	_, err := Load()
	if err == nil {
		t.Fatal("expected error")
	}
}
