package store

import (
	"context"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

type KafkaStore struct {
	writer *kafka.Writer
	reader *kafka.Reader
}

func StartKafka(topics []string) KafkaStore {
	groupId := "study-group"
	kafkaAddr := "localhost:9092"

	w := &kafka.Writer{
		Addr:         kafka.TCP(kafkaAddr),
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
	}
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{kafkaAddr},
		GroupID:     groupId,
		GroupTopics: topics,
	})
	return KafkaStore{writer: w, reader: r}
}

func (k KafkaStore) Produce(idConta string, payload []byte, ctx context.Context, topic string) {
	err := k.writer.WriteMessages(
		ctx,
		kafka.Message{
			Key:   []byte(idConta),
			Value: []byte(payload),
			Topic: topic,
		},
	)
	if err != nil {
		log.Printf("Error while producing new message: %s", err.Error())
	}
}

func (k KafkaStore) Consume(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	msg, err := k.reader.FetchMessage(ctx)
	defer cancel()
	if err != nil {
		log.Printf("Error while consuming message: %s", err.Error())
		return
	}
	k.reader.CommitMessages(ctx, msg)
	log.Printf("part=%d offset=%d topic=%s key=%s value=%s", msg.Partition, msg.Offset, msg.Topic, string(msg.Key), msg.Value)
	time.Sleep(1 * time.Second)
}

func (k KafkaStore) Close() {
	k.writer.Close()
	k.reader.Close()
}
