package config

import (
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	SetTestEnv(t)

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
	SetTestEnv(t)
	t.Setenv("PRAVAHA_KAFKA_BROKERS", "kafka:9092, kafka:9093 ")
	t.Setenv("PRAVAHA_REQUIRE_KAFKA", "true")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.KafkaBrokers) != 2 || cfg.KafkaBrokers[0] != "kafka:9092" {
		t.Fatalf("brokers: %#v", cfg.KafkaBrokers)
	}
}

func TestLoadInvalidLogFormat(t *testing.T) {
	SetTestEnv(t)
	t.Setenv("PRAVAHA_LOG_FORMAT", "yaml")
	_, err := Load()
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestLoadMissingRequired(t *testing.T) {
	t.Setenv("PRAVAHA_SERVICE_NAME", "")
	_, err := Load()
	if err == nil {
		t.Fatal("expected error")
	}
}