package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"dynamic-ingestor/internal/models"
)

const topic = "html_table_rows"

func hashRow(row map[string]interface{}) string {

	h := sha256.New()

	for _, v := range row {
		h.Write([]byte(v.(string)))
	}

	return hex.EncodeToString(h.Sum(nil))
}

func main() {

	producer, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": "localhost:9092",

		// reliability configs
		"acks":           "all",
		"retries":        5,
		"enable.idempotence": true,

		"linger.ms": 10,
	})

	if err != nil {
		panic(err)
	}

	defer producer.Close()

	row := map[string]interface{}{
		"rank": "1",
		"country": "India",
		"population": "1428627663",
	}

	msg := models.Message{
		TableName: "countries_population",
		Row:       row,
		RowHash:   hashRow(row),
		Retry:     0,
	}

	value, _ := json.Marshal(msg)

	err = producer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &topic,
			Partition: kafka.PartitionAny,
		},
		Value: value,
	}, nil)

	if err != nil {
		log.Fatal(err)
	}

	producer.Flush(5000)

	log.Println("message produced")
}