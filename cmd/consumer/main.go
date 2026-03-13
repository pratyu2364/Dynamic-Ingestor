package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"dynamic-ingestor/internal/config"
	"dynamic-ingestor/internal/db"
	ikafka "dynamic-ingestor/internal/kafka"
	"dynamic-ingestor/internal/models"
	"dynamic-ingestor/internal/processor"
	"github.com/IBM/sarama"
)

func main() {
	cfg, err := config.LoadConfig("config.yaml")
	if err != nil {
		log.Fatal(err)
	}

	dbConn, err := db.NewConnection(
		cfg.Postgres.Host,
		cfg.Postgres.Port,
		cfg.Postgres.User,
		cfg.Postgres.Password,
		cfg.Postgres.DBName,
	)
	if err != nil {
		log.Fatal(err)
	}

	consumerGroup, err := ikafka.NewConsumerGroup(
		cfg.Kafka.BootstrapServers,
		cfg.Kafka.GroupID,
		cfg.Kafka.Consumer.AutoOffsetReset,
		cfg.Kafka.Consumer.SessionTimeoutMs,
		cfg.Kafka.Consumer.MaxProcessingTimeMs,
	)
	if err != nil {
		log.Fatal(err)
	}
	defer consumerGroup.Close()

	producer, err := ikafka.NewProducer(
		cfg.Kafka.BootstrapServers,
		cfg.Kafka.Producer.RequiredAcks,
		cfg.Kafka.Producer.MaxRetries,
		cfg.Kafka.Producer.Idempotent,
		cfg.Kafka.Producer.Compression,
		cfg.Kafka.Producer.ReturnSuccesses,
	)
	if err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	processor := processor.NewProcessor(dbConn)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handler := &ikafka.ConsumerGroupHandler{
		MessageChan: make(chan *sarama.ConsumerMessage, 100),
	}

	topics := []string{cfg.Kafka.MainTopic, cfg.Kafka.RetryTopic}

	log.Printf("Starting consumer for topics: %v", topics)
	log.Printf("Consumer group: %s", cfg.Kafka.GroupID)
	log.Printf("Kafka brokers: %v", cfg.Kafka.BootstrapServers)

	go func() {
		log.Println("Consumer goroutine started")
		if err := ikafka.ConsumeMessages(ctx, consumerGroup, topics, handler); err != nil {
			log.Printf("Consumer error: %v", err)
		}
		log.Println("Consumer goroutine exited")
	}()

	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGINT, syscall.SIGTERM)

	log.Println("Consumer ready, waiting for messages...")

	for {
		select {
		case <-sigterm:
			log.Println("Shutting down...")
			cancel()
			return

		case msg := <-handler.MessageChan:
			log.Printf("Received message from topic %s, partition %d, offset %d", msg.Topic, msg.Partition, msg.Offset)
			var payload models.Message
			if err := json.Unmarshal(msg.Value, &payload); 
			err != nil {
				log.Printf("Failed to unmarshal message: %v", err)
				continue
			}

			err = processor.Process(payload)

			if err != nil {
				payload.Retry++

				topic := cfg.Kafka.RetryTopic
				if payload.Retry > cfg.Processing.MaxRetry {
					topic = cfg.Kafka.DLQTopic
				}

				value, _ := json.Marshal(payload)
	
				message := &sarama.ProducerMessage{
					Topic: topic,
					Value: sarama.ByteEncoder(value),
				}

				if _, _, err := producer.SendMessage(message); err != nil {
					log.Printf("Failed to send to retry/DLQ: %v", err)
				}
			}
		}
	}
}
