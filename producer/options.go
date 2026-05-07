package producer

import "github.com/IBM/sarama"

type Options struct {
	Brokers      []string
	ClientID     string
	Version      sarama.KafkaVersion
	RequiredAcks sarama.RequiredAcks
	Compression  sarama.CompressionCodec
	RetryMax     int
}

func (o *Options) normalize() {
	if o.Version.IsAtLeast(sarama.MinVersion) == false {
		o.Version = sarama.V2_8_0_0
	}
	if o.RetryMax <= 0 {
		o.RetryMax = 5
	}
}
