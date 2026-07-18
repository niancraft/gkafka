package consumer

import (
	"time"

	"github.com/IBM/sarama"
	"github.com/niancraft/gkafka"
)

type Options struct {
	Brokers           []string
	GroupID           string
	Topics            []string
	ClientID          string
	Version           sarama.KafkaVersion
	InitialOffset     int64
	RebalanceStrategy sarama.BalanceStrategy
	SessionTimeout    time.Duration
	HeartbeatInterval time.Duration
	MaxRetryAttempts  int
	RetryBackoff      time.Duration
	NetDialTimeout    time.Duration
	Logger            gkafka.Logger
	OnProcessingError func(*gkafka.Message, error)
}

func (o *Options) normalize() {
	if o.Version.IsAtLeast(sarama.MinVersion) == false {
		o.Version = sarama.V2_8_0_0
	}
	if o.InitialOffset == 0 {
		o.InitialOffset = sarama.OffsetNewest
	}
	if o.RebalanceStrategy == nil {
		o.RebalanceStrategy = sarama.NewBalanceStrategyRoundRobin()
	}
	if o.SessionTimeout <= 0 {
		o.SessionTimeout = 10 * time.Second
	}
	if o.HeartbeatInterval <= 0 {
		o.HeartbeatInterval = 3 * time.Second
	}
	if o.MaxRetryAttempts <= 0 {
		o.MaxRetryAttempts = 2
	}
	if o.RetryBackoff < 0 {
		o.RetryBackoff = 0
	}
	if o.NetDialTimeout <= 0 {
		o.NetDialTimeout = 3 * time.Second
	}
	if o.Logger == nil {
		o.Logger = noopLoggerAdapter{}
	}
	if o.OnProcessingError == nil {
		o.OnProcessingError = func(*gkafka.Message, error) {}
	}
}

type noopLoggerAdapter struct{}

func (noopLoggerAdapter) Debug(string, ...any) {}
func (noopLoggerAdapter) Info(string, ...any)  {}
func (noopLoggerAdapter) Warn(string, ...any)  {}
func (noopLoggerAdapter) Error(string, ...any) {}
