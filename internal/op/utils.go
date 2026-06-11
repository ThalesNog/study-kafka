package op

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
)

var bufioReader = bufio.NewReader(os.Stdin)

func ContentInput(msg string) string {
	fmt.Println(msg)
	content, _ := bufioReader.ReadString('\n')
	return strings.TrimSpace(content)
}

func ValidateUserChoice(input string, optionCount int) (int, bool) {
	var (
		validChoice int
		err         error
	)
	if validChoice, err = strconv.Atoi(input); err != nil {
		fmt.Println("Opção inválida, você deve escolher um número!")
		return -1, false
	}
	if validChoice < 0 || validChoice >= optionCount {
		fmt.Println("Número inválido, escolha apenas os números listados nas opções!")
		return -1, false
	}
	return validChoice, true
}
