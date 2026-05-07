package producer

import "github.com/IBM/sarama"

func ParseRequiredAcks(value string) sarama.RequiredAcks {
	switch value {
	case "none", "0":
		return sarama.NoResponse
	case "one", "1":
		return sarama.WaitForLocal
	default:
		return sarama.WaitForAll
	}
}

func ParseCompression(value string) sarama.CompressionCodec {
	switch value {
	case "gzip":
		return sarama.CompressionGZIP
	case "snappy":
		return sarama.CompressionSnappy
	case "lz4":
		return sarama.CompressionLZ4
	case "zstd":
		return sarama.CompressionZSTD
	default:
		return sarama.CompressionNone
	}
}
