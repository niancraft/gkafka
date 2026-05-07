package producer

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/IBM/sarama"
)

type AsyncProducer struct {
	producer  sarama.AsyncProducer
	closeOnce sync.Once
}

func NewAsync(options Options) (*AsyncProducer, error) {
	if len(options.Brokers) == 0 {
		return nil, errors.New("brokers is empty")
	}
	options.normalize()

	cfg := sarama.NewConfig()
	cfg.Version = options.Version
	cfg.ClientID = options.ClientID
	cfg.Producer.RequiredAcks = options.RequiredAcks
	cfg.Producer.Compression = options.Compression
	cfg.Producer.Retry.Max = options.RetryMax
	cfg.Producer.Return.Errors = true
	cfg.Producer.Return.Successes = false

	producer, err := sarama.NewAsyncProducer(options.Brokers, cfg)
	if err != nil {
		return nil, fmt.Errorf("create async producer: %w", err)
	}
	return &AsyncProducer{producer: producer}, nil
}

func (p *AsyncProducer) Publish(_ context.Context, topic string, key []byte, value []byte, headers map[string][]byte) error {
	if topic == "" {
		return errors.New("topic is empty")
	}
	msg := &sarama.ProducerMessage{Topic: topic, Value: sarama.ByteEncoder(value)}
	if len(key) > 0 {
		msg.Key = sarama.ByteEncoder(key)
	}
	if len(headers) > 0 {
		msg.Headers = make([]sarama.RecordHeader, 0, len(headers))
		for headerKey, headerValue := range headers {
			msg.Headers = append(msg.Headers, sarama.RecordHeader{Key: []byte(headerKey), Value: headerValue})
		}
	}
	p.producer.Input() <- msg
	return nil
}

func (p *AsyncProducer) Errors() <-chan *sarama.ProducerError {
	return p.producer.Errors()
}

func (p *AsyncProducer) Close() error {
	var err error
	p.closeOnce.Do(func() {
		err = p.producer.Close()
	})
	return err
}
