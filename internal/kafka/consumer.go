package kafka

import (
	"context"
	"strings"
	"time"
	"github.com/IBM/sarama"
)

type ConsumerGroupHandler struct {
	MessageChan chan *sarama.ConsumerMessage
}

func (h *ConsumerGroupHandler) Setup(session sarama.ConsumerGroupSession) error {
	return nil
}

func (h *ConsumerGroupHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	return nil
}

func (h *ConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for message := range claim.Messages() {
		h.MessageChan <- message
		session.MarkMessage(message, "")
	}
	return nil
}

func NewConsumerGroup(brokers []string, groupID string, autoOffsetReset string, sessionTimeoutMs, maxProcessingTimeMs int) (sarama.ConsumerGroup, error) {
	config := sarama.NewConfig()
	config.Version = sarama.V3_6_0_0

	config.Consumer.Group.Rebalance.Strategy = sarama.NewBalanceStrategyRoundRobin()

	if strings.ToLower(autoOffsetReset) == "earliest" {
		config.Consumer.Offsets.Initial = sarama.OffsetOldest
	} else {
		config.Consumer.Offsets.Initial = sarama.OffsetNewest
	}

	config.Consumer.Offsets.AutoCommit.Enable = false
	config.Consumer.Group.Session.Timeout = time.Duration(sessionTimeoutMs) * time.Millisecond
	config.Consumer.MaxProcessingTime = time.Duration(maxProcessingTimeMs) * time.Millisecond
	config.Consumer.Return.Errors = true
	config.Metadata.Retry.Max = 10
	config.Metadata.Retry.Backoff = 250 * time.Millisecond

	return sarama.NewConsumerGroup(brokers, groupID, config)
}

func ConsumeMessages(ctx context.Context, consumerGroup sarama.ConsumerGroup, topics []string, handler *ConsumerGroupHandler) error {
	for {
		if err := consumerGroup.Consume(ctx, topics, handler); err != nil {
			return err
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}