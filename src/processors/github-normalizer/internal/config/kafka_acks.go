package config

import (
	"fmt"
	"strings"

	"github.com/segmentio/kafka-go"
)

// ParseKafkaRequiredAcks reads PRAVAHA_GITHUB_NORMALIZER_KAFKA_REQUIRED_ACKS.
func ParseKafkaRequiredAcks(v string) (kafka.RequiredAcks, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "all", "-1":
		return kafka.RequireAll, nil
	case "1", "one":
		return kafka.RequireOne, nil
	case "0", "none":
		return kafka.RequireNone, nil
	default:
		return 0, fmt.Errorf("GITHUB_NORMALIZER_KAFKA_REQUIRED_ACKS: want all, 1, or 0, got %q", v)
	}
}
