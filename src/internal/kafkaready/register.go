package kafkaready

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/KarthikSJ97/pravaha/src/internal/health"
)

// Register adds optional Kafka TCP readiness checks.
func Register(h *health.Handler, brokers []string, require bool, log *slog.Logger) {
	if len(brokers) == 0 {
		if require {
			h.Register("kafka", func(context.Context) error {
				return fmt.Errorf("PRAVAHA_KAFKA_BROKERS is not configured")
			})
		}
		return
	}

	for _, broker := range brokers {
		name := "kafka:" + sanitizeLabel(broker)
		hostPort := broker
		if !strings.Contains(hostPort, ":") {
			hostPort += ":9092"
		}
		h.Register(name, health.TCPReachable(hostPort, 2*time.Second))
	}
	if log != nil {
		log.Info("readiness checks registered", "kafka_brokers", len(brokers))
	}
}

func sanitizeLabel(s string) string {
	return strings.NewReplacer(":", "_", "/", "_").Replace(s)
}