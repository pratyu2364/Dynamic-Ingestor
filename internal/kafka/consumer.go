package kafka

import (
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func NewConsumer(bootstrap string, group string) (*kafka.Consumer, error) {

	return kafka.NewConsumer(&kafka.ConfigMap{

		"bootstrap.servers": bootstrap,
		"group.id": group,
		"auto.offset.reset": "earliest",

		"enable.auto.commit": false,
	})
}