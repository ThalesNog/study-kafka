package op

import (
	"app/internal/configs"
	"fmt"
)

func changeTopic() string {
	opString := ""
	choice := -1
	isValid := false
	for index, value := range configs.AvailableTopics {
		opString = opString + fmt.Sprintf("[%d] - %s \n", index, value)
	}
	fmt.Println(opString)
	for {
		choice, isValid = ValidateUserChoice(
			ContentInput("Escolha o número de um dos tópicos acima: "), len(configs.AvailableTopics))
		if isValid {
			break
		}
	}
	return configs.AvailableTopics[choice]
}
