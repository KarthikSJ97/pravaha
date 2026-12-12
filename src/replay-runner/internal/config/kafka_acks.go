package config

import (
	"fmt"
	"strings"

	"github.com/segmentio/kafka-go"
)

func ParseKafkaRequiredAcks(v string) (kafka.RequiredAcks, error) {
	switch strings.TrimSpace(strings.ToLower(v)) {
	case "all", "-1":
		return kafka.RequireAll, nil
	case "1", "one":
		return kafka.RequireOne, nil
	case "0", "none":
		return kafka.RequireNone, nil
	default:
		return 0, fmt.Errorf("unsupported kafka required acks %q", v)
	}
}