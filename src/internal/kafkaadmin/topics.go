package kafkaadmin

import (
	"fmt"
	"strings"

	"github.com/segmentio/kafka-go"
)

// EnsureTopic creates topic if missing (treats already-exists as success).
func EnsureTopic(brokers []string, topic string, partitions, replicationFactor int) error {
	if len(brokers) == 0 {
		return fmt.Errorf("brokers required")
	}
	conn, err := kafka.Dial("tcp", brokers[0])
	if err != nil {
		return err
	}
	defer conn.Close()
	controller, err := conn.Controller()
	if err != nil {
		return err
	}
	addr := strings.TrimSpace(controller.Host)
	if addr == "" {
		addr = strings.Split(brokers[0], ":")[0]
	}
	ctrlConn, err := kafka.Dial("tcp", fmt.Sprintf("%s:%d", addr, controller.Port))
	if err != nil {
		return err
	}
	defer ctrlConn.Close()
	err = ctrlConn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     partitions,
		ReplicationFactor: replicationFactor,
	})
	if err != nil && !topicExistsErr(err) {
		return err
	}
	return nil
}

func topicExistsErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "already exists") || strings.Contains(msg, "topic_exists")
}