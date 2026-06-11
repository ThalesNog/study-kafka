package op

import (
	"app/internal/store"
	"context"
)

func ConsumeWorkflow(kafka store.KafkaStore, ctx context.Context, topic string) {
	kafka.Consume(ctx)
}
