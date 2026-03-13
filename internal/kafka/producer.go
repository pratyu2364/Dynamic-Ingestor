package kafka

import (
	"strings"
	"time"
	"github.com/IBM/sarama"
)

func NewProducer(brokers []string, requiredAcks string, maxRetries int, idempotent bool, compression string, returnSuccesses bool) (sarama.SyncProducer, error) {
	config := sarama.NewConfig()
	config.Version = sarama.V3_6_0_0

	switch strings.ToLower(requiredAcks) {
	case "all", "-1":
		config.Producer.RequiredAcks = sarama.WaitForAll
	case "1":
		config.Producer.RequiredAcks = sarama.WaitForLocal
	case "0":
		config.Producer.RequiredAcks = sarama.NoResponse
	default:
		config.Producer.RequiredAcks = sarama.WaitForAll
	}

	config.Producer.Retry.Max = maxRetries
	config.Producer.Idempotent = idempotent
	config.Producer.Return.Successes = returnSuccesses

	switch strings.ToLower(compression) {
	case "gzip":
		config.Producer.Compression = sarama.CompressionGZIP
	case "snappy":
		config.Producer.Compression = sarama.CompressionSnappy
	case "lz4":
		config.Producer.Compression = sarama.CompressionLZ4
	case "zstd":
		config.Producer.Compression = sarama.CompressionZSTD
	default:
		config.Producer.Compression = sarama.CompressionSnappy
	}

	if idempotent {
		config.Producer.RequiredAcks = sarama.WaitForAll
		config.Net.MaxOpenRequests = 1
	}

	config.Producer.Timeout = 10 * time.Second

	return sarama.NewSyncProducer(brokers, config)
}