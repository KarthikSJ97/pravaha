package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const envPrefix = "PRAVAHA_"

// Config holds process-wide settings loaded from the environment.
// Secrets and machine-specific values must not be hard-coded; use env vars or a local .env file (gitignored).
type Config struct {
	ServiceName string
	HTTPAddr    string
	ShutdownTimeout time.Duration

	LogLevel  string
	LogFormat string // "json" or "text"

	// KafkaBrokers is optional in Phase 0; when set, readiness can verify broker TCP reachability.
	KafkaBrokers []string
	RequireKafka bool
}

func Load() (Config, error) {
	cfg := Config{
		ServiceName:     getEnv("SERVICE_NAME", "platform"),
		HTTPAddr:        getEnv("HTTP_ADDR", ":8080"),
		ShutdownTimeout: getDurationEnv("SHUTDOWN_TIMEOUT", 15*time.Second),
		LogLevel:        strings.ToLower(getEnv("LOG_LEVEL", "info")),
		LogFormat:       strings.ToLower(getEnv("LOG_FORMAT", "json")),
		RequireKafka:    getBoolEnv("REQUIRE_KAFKA", false),
	}

	brokers := strings.TrimSpace(os.Getenv(envPrefix + "KAFKA_BROKERS"))
	if brokers != "" {
		cfg.KafkaBrokers = splitCommaList(brokers)
	}

	if cfg.HTTPAddr == "" {
		return Config{}, errors.New("HTTP_ADDR must not be empty")
	}
	if cfg.LogFormat != "json" && cfg.LogFormat != "text" {
		return Config{}, fmt.Errorf("LOG_FORMAT must be json or text, got %q", cfg.LogFormat)
	}
	return cfg, nil
}

func getEnv(key, def string) string {
	if v := os.Getenv(envPrefix + key); v != "" {
		return v
	}
	return def
}

func getDurationEnv(key string, def time.Duration) time.Duration {
	v := os.Getenv(envPrefix + key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return d
}

func getBoolEnv(key string, def bool) bool {
	v := os.Getenv(envPrefix + key)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

func splitCommaList(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}