package op

import (
	"app/internal/store"
	"context"
	"fmt"
	"time"
)

type MenuAction struct {
	name   string
	action func(kafka store.KafkaStore, ctx context.Context, topic string)
}

func MainMenu(menuActions []MenuAction, chosenTopic string) (int, bool) {
	menuString := ""
	for index, act := range menuActions {
		menuString += fmt.Sprintf("[%d] - %s\n", index, act.name)
	}
	fmt.Println()
	fmt.Println(menuString)
	fmt.Printf("Trabalhando com o tópico '%s' .\n", chosenTopic)
	return ValidateUserChoice(ContentInput("O que você quer fazer? Escolha um número: "), len(menuActions))
}

func AppLoop(kafka store.KafkaStore) {
	menuActions := []MenuAction{
		{name: "Sair", action: Exit},
		{name: "Topics", action: nil},
		{name: "Producer", action: ProduceWorkflow},
		{name: "Consume", action: ConsumeWorkflow},
	}
	chosenTopic := ""
	ctx := context.Background()

	for {
		time.Sleep(1 * time.Second)
		choice, isValid := MainMenu(menuActions, chosenTopic)
		if isValid {
			if choice == 1 {
				chosenTopic = changeTopic()
				continue
			}
			menuActions[choice].action(kafka, ctx, chosenTopic)
		}
	}
}
