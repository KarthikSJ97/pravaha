package config

import "time"

// Config holds platform service settings.
type Config struct {
	Common
}

func Load() (Config, error) {
	common, err := LoadCommon()
	if err != nil {
		return Config{}, err
	}
	return Config{Common: common}, nil
}

// Env reads PRAVAHA_<key> or returns def (for optional test helpers only).
func Env(key, def string) string { return getEnv(key, def) }

// EnvBool reads a boolean PRAVAHA_<key> with default (tests only).
func EnvBool(key string, def bool) bool { return getBoolEnv(key, def) }

// EnvDuration reads a duration PRAVAHA_<key> with default (tests only).
func EnvDuration(key string, def time.Duration) time.Duration {
	return getDurationEnv(key, def)
}