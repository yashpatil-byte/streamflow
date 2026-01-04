package source

import (
	"context"
	"encoding/json"

	"github.com/segmentio/kafka-go"
	"streamflow/pkg/event"
)

// KafkaSource reads from Kafka topic
type KafkaSource struct {
	reader  *kafka.Reader
	running bool
}

func NewKafkaSource(brokers []string, topic string, groupID string) *KafkaSource {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers,
		Topic:   topic,
		GroupID: groupID,
	})

	return &KafkaSource{reader: reader}
}

func (k *KafkaSource) Start(out chan<- *event.Event) error {
	k.running = true

	for k.running {
		msg, err := k.reader.ReadMessage(context.Background())
		if err != nil {
			if k.running {
				return err
			}
			break
		}

		var data map[string]interface{}
		json.Unmarshal(msg.Value, &data)

		evt := event.NewEvent(string(msg.Key), data)
		evt.Timestamp = msg.Time.UnixMilli()

		out <- evt
	}

	close(out)
	return nil
}

func (k *KafkaSource) Stop() error {
	k.running = false
	return k.reader.Close()
}

