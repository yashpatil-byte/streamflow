package sink

import (
	"context"
	"encoding/json"

	"github.com/segmentio/kafka-go"
	"streamflow/pkg/event"
)

// KafkaSink writes to Kafka topic
type KafkaSink struct {
	writer *kafka.Writer
}

func NewKafkaSink(brokers []string, topic string) *KafkaSink {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(brokers...),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
	}

	return &KafkaSink{writer: writer}
}

func (k *KafkaSink) Write(evt *event.Event) error {
	jsonData, err := json.Marshal(evt.Value)
	if err != nil {
		return err
	}

	msg := kafka.Message{
		Key:   []byte(evt.Key),
		Value: jsonData,
	}

	return k.writer.WriteMessages(context.Background(), msg)
}

func (k *KafkaSink) Close() error {
	return k.writer.Close()
}

