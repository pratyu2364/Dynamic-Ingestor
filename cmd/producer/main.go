package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"log"
	"strings"
	"dynamic-ingestor/internal/config"
	ikafka "dynamic-ingestor/internal/kafka"
	"dynamic-ingestor/internal/models"
	"dynamic-ingestor/internal/parser"
	"dynamic-ingestor/internal/schema"
	"github.com/IBM/sarama"
)

func hashRow(row map[string]interface{}) string {
	h := sha256.New()
	for _, v := range row {
		h.Write([]byte(v.(string)))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func main() {
	var tableIndex int
	var cssSelector string

	flag.IntVar(&tableIndex, "index", 0, "Table index to parse (0-based)")
	flag.StringVar(&cssSelector, "selector", "", "CSS selector for table (overrides index)")
	flag.Parse()

	args := flag.Args()
	if len(args) < 2 {
		log.Fatal("Usage: producer [flags] <url> <table_name>\nFlags:\n  -index int\n        Table index to parse (default 0)\n  -selector string\n        CSS selector for table")
	}

	url := args[0]
	tableName := args[1]

	cfg, err := config.LoadConfig("config.yaml")
	if err != nil {
		log.Fatal(err)
	}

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

	headers, rows, err := parser.ParseTable(url, tableIndex, cssSelector)
	if err != nil {
		log.Fatal(err)
	}

	inferredSchema := schema.InferSchema(headers, rows)

	for _, rowData := range rows {
		row := map[string]interface{}{}
		for i, header := range headers {
			if i < len(rowData) {
				cleanedValue := strings.ReplaceAll(strings.TrimSpace(rowData[i]), ",", "")
				row[header] = cleanedValue
			}
		}

		msg := models.Message{
			TableName: tableName,
			Schema:    inferredSchema,
			Row:       row,
			RowHash:   hashRow(row),
			Retry:     0,
		}

		value, _ := json.Marshal(msg)

		message := &sarama.ProducerMessage{
			Topic: cfg.Kafka.MainTopic,
			Value: sarama.ByteEncoder(value),
		}

		partition, offset, err := producer.SendMessage(message)
		if err != nil {
			log.Printf("Failed to send message: %v", err)
		} else {
			log.Printf("Message sent to partition %d at offset %d", partition, offset)
		}
	}

	log.Printf("Produced %d messages from table %s", len(rows), tableName)
}