package consumer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/niancraft/gkafka"
)

type GroupConsumer struct {
	options Options
	handler gkafka.Handler
	group   sarama.ConsumerGroup
	retryMu sync.Mutex
	retries map[string]int
	closeMu sync.Mutex
	closed  bool
}

func New(options Options, handler gkafka.Handler) (*GroupConsumer, error) {
	if handler == nil {
		return nil, errors.New("handler is nil")
	}
	if len(options.Brokers) == 0 {
		return nil, errors.New("brokers is empty")
	}
	if len(options.Topics) == 0 {
		return nil, errors.New("topics is empty")
	}
	if options.GroupID == "" {
		return nil, errors.New("group id is empty")
	}
	options.normalize()

	cfg := sarama.NewConfig()
	cfg.Net.DialTimeout = options.NetDialTimeout
	cfg.Version = options.Version
	cfg.ClientID = options.ClientID
	cfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{options.RebalanceStrategy}
	cfg.Consumer.Group.Session.Timeout = options.SessionTimeout
	cfg.Consumer.Group.Heartbeat.Interval = options.HeartbeatInterval
	cfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	cfg.Consumer.Return.Errors = true

	group, err := sarama.NewConsumerGroup(options.Brokers, options.GroupID, cfg)
	if err != nil {
		return nil, fmt.Errorf("create consumer group: %w", err)
	}

	return &GroupConsumer{
		options: options,
		handler: handler,
		group:   group,
		retries: map[string]int{},
	}, nil
}

func (c *GroupConsumer) Run(ctx context.Context) error {
	for {
		err := c.safeConsume(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return nil
			}
			c.options.Logger.Error("gkafka consumer group consume failed", "error", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(2 * time.Second):
			}
		}
		if ctx.Err() != nil {
			return nil
		}
	}
}

func (c *GroupConsumer) safeConsume(ctx context.Context) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("consumer panic: %v", recovered)
			c.options.Logger.Error("gkafka consumer panic recovered", "panic", recovered)
		}
	}()
	return c.group.Consume(ctx, c.options.Topics, c)
}

func (c *GroupConsumer) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (c *GroupConsumer) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

func (c *GroupConsumer) Close() error {
	c.closeMu.Lock()
	defer c.closeMu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	return c.group.Close()
}

func (c *GroupConsumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for raw := range claim.Messages() {
		msg := toMessage(raw)
		err := c.safeHandle(session.Context(), msg)
		if err != nil {
			c.options.OnProcessingError(msg, err)
			attempts := c.incrementRetry(msg)
			if attempts >= c.options.MaxRetryAttempts {
				c.options.Logger.Warn("gkafka discard message after retry limit", "topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "attempts", attempts, "error", err)
				// MarkMessage only records the processed offset in the current session.
				// Sarama performs the actual commit as part of the consumer-group lifecycle.
				session.MarkMessage(raw, "discard-after-retries")
				c.clearRetry(msg)
				continue
			}
			if c.options.RetryBackoff > 0 {
				select {
				case <-session.Context().Done():
					return nil
				case <-time.After(c.options.RetryBackoff):
				}
			}
			return err
		}
		// Success is marked here; commit is still managed by Sarama rather than this wrapper.
		session.MarkMessage(raw, "ok")
		c.clearRetry(msg)
	}
	return nil
}

func (c *GroupConsumer) safeHandle(ctx context.Context, msg *gkafka.Message) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("handler panic: %v", recovered)
			c.options.Logger.Error("gkafka handler panic recovered", "topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "panic", recovered)
		}
	}()
	return c.handler.Handle(ctx, msg)
}

func (c *GroupConsumer) incrementRetry(msg *gkafka.Message) int {
	key := retryKey(msg)
	c.retryMu.Lock()
	defer c.retryMu.Unlock()
	c.retries[key]++
	return c.retries[key]
}

func (c *GroupConsumer) clearRetry(msg *gkafka.Message) {
	key := retryKey(msg)
	c.retryMu.Lock()
	defer c.retryMu.Unlock()
	delete(c.retries, key)
}

func retryKey(msg *gkafka.Message) string {
	return fmt.Sprintf("%s:%d", msg.Topic, msg.Partition)
}

func toMessage(msg *sarama.ConsumerMessage) *gkafka.Message {
	headers := make(map[string][]byte, len(msg.Headers))
	for _, header := range msg.Headers {
		if header != nil {
			headers[string(header.Key)] = header.Value
		}
	}
	return &gkafka.Message{
		Topic:     msg.Topic,
		Key:       msg.Key,
		Value:     msg.Value,
		Headers:   headers,
		Partition: msg.Partition,
		Offset:    msg.Offset,
		Timestamp: msg.Timestamp,
	}
}
