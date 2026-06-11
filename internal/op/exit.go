package op

import (
	"app/internal/store"
	"context"
	"os"
)

func Exit(kafka store.KafkaStore, ctx context.Context, topic string) {
	defer kafka.Close()
	defer ctx.Done()
	os.Exit(0)
}
