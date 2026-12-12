package config

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

// Common is shared HTTP, logging, and Kafka settings for Pravaha services.
// All fields are loaded from PRAVAHA_* environment variables (see docs/operations/configuration.md).
type Common struct {
	ServiceName     string
	HTTPAddr        string
	ShutdownTimeout time.Duration
	LogLevel        string
	LogFormat       string
	KafkaBrokers    []string
	RequireKafka    bool
}

// LoadCommon reads required PRAVAHA_* variables. No runtime defaults — use deployments/docker/.env.
func LoadCommon() (Common, error) {
	serviceName, err := requireEnv("SERVICE_NAME")
	if err != nil {
		return Common{}, err
	}
	httpAddr, err := requireEnv("HTTP_ADDR")
	if err != nil {
		return Common{}, err
	}
	shutdown, err := requireDuration("SHUTDOWN_TIMEOUT")
	if err != nil {
		return Common{}, err
	}
	logLevel, err := requireEnv("LOG_LEVEL")
	if err != nil {
		return Common{}, err
	}
	logFormat, err := requireEnv("LOG_FORMAT")
	if err != nil {
		return Common{}, err
	}
	requireKafka, err := requireBool("REQUIRE_KAFKA")
	if err != nil {
		return Common{}, err
	}

	cfg := Common{
		ServiceName:     serviceName,
		HTTPAddr:        httpAddr,
		ShutdownTimeout: shutdown,
		LogLevel:        strings.ToLower(logLevel),
		LogFormat:       strings.ToLower(logFormat),
		RequireKafka:    requireKafka,
	}

	brokers := strings.TrimSpace(os.Getenv(envPrefix + "KAFKA_BROKERS"))
	if brokers != "" {
		cfg.KafkaBrokers = splitCommaList(brokers)
	}
	if requireKafka && len(cfg.KafkaBrokers) == 0 {
		return Common{}, errors.New("PRAVAHA_KAFKA_BROKERS is required when PRAVAHA_REQUIRE_KAFKA=true")
	}

	if cfg.LogFormat != "json" && cfg.LogFormat != "text" {
		return Common{}, fmt.Errorf("LOG_FORMAT must be json or text, got %q", cfg.LogFormat)
	}
	return cfg, nil
}