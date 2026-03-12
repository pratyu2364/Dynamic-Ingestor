package main

import (
	"encoding/json"
	"log"

	"html-table-ingestion/internal/config"
	"html-table-ingestion/internal/db"
	"html-table-ingestion/internal/kafka"
	"html-table-ingestion/internal/models"
	"html-table-ingestion/internal/processor"
)

func main() {

	cfg, _ := config.LoadConfig("config.yaml")

	dbConn, _ := db.NewConnection(
		cfg.Postgres.Host,
		cfg.Postgres.Port,
		cfg.Postgres.User,
		cfg.Postgres.Password,
		cfg.Postgres.DBName,
	)

	consumer, _ := kafka.NewConsumer(cfg.Kafka.BootstrapServers, cfg.Kafka.GroupID)

	producer, _ := kafka.NewProducer(cfg.Kafka.BootstrapServers)

	processor := processor.NewProcessor(dbConn)

	consumer.SubscribeTopics([]string{
		cfg.Kafka.MainTopic,
		cfg.Kafka.RetryTopic,
	}, nil)

	for {

		msg, err := consumer.ReadMessage(-1)

		if err != nil {
			log.Println(err)
			continue
		}

		var payload models.Message

		json.Unmarshal(msg.Value, &payload)

		err = processor.Process(payload)

		if err != nil {

			payload.Retry++

			topic := cfg.Kafka.RetryTopic

			if payload.Retry > cfg.Processing.MaxRetry {
				topic = cfg.Kafka.DLQTopic
			}

			value, _ := json.Marshal(payload)

			producer.Produce(&kafka.Message{
				TopicPartition: kafka.TopicPartition{
					Topic: &topic,
				},
				Value: value,
			}, nil)

			continue
		}

		consumer.CommitMessage(msg)
	}
}