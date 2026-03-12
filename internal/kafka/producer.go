package kafka

import "github.com/confluentinc/confluent-kafka-go/v2/kafka"

func NewProducer(bootstrap string) (*kafka.Producer, error) {

	return kafka.NewProducer(&kafka.ConfigMap{

		"bootstrap.servers": bootstrap,

		"acks": "all",
		"retries": 5,
		"enable.idempotence": true,
	})
}