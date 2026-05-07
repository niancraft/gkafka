package version

import (
	"fmt"
	"strings"

	"github.com/IBM/sarama"
)

func Parse(raw string) (sarama.KafkaVersion, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return sarama.V2_8_0_0, nil
	}
	version, err := sarama.ParseKafkaVersion(value)
	if err != nil {
		return sarama.KafkaVersion{}, fmt.Errorf("parse kafka version %q: %w", raw, err)
	}
	return version, nil
}
