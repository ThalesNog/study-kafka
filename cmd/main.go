package main

import (
	"app/internal/configs"
	"app/internal/op"
	"app/internal/store"
)

func main() {
	kafkaStore := store.StartKafka(configs.AvailableTopics)
	op.AppLoop(kafkaStore)
}
