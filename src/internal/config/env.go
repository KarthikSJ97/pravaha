package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const envPrefix = "PRAVAHA_"

func getEnv(key, def string) string {
	if v := os.Getenv(envPrefix + key); v != "" {
		return v
	}
	return def
}

// RequireEnv loads a required PRAVAHA_<key> from the environment.
func RequireEnv(key string) (string, error) {
	return requireEnv(key)
}

// RequireDuration loads a required duration PRAVAHA_<key>.
func RequireDuration(key string) (time.Duration, error) {
	return requireDuration(key)
}

// RequireBool loads a required boolean PRAVAHA_<key>.
func RequireBool(key string) (bool, error) {
	return requireBool(key)
}

// EnvOptional returns a trimmed PRAVAHA_<key> or empty if unset.
func EnvOptional(key string) string {
	return strings.TrimSpace(os.Getenv(envPrefix + key))
}

func requireEnv(key string) (string, error) {
	v := strings.TrimSpace(os.Getenv(envPrefix + key))
	if v == "" {
		return "", fmt.Errorf("%s%s is required (set in environment or deployments/docker/.env)", envPrefix, key)
	}
	return v, nil
}

func requireDuration(key string) (time.Duration, error) {
	v, err := requireEnv(key)
	if err != nil {
		return 0, err
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s%s: %w", envPrefix, key, err)
	}
	return d, nil
}

func requireBool(key string) (bool, error) {
	v, err := requireEnv(key)
	if err != nil {
		return false, err
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("%s%s: %w", envPrefix, key, err)
	}
	return b, nil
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