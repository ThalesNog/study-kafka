package op

import (
	"app/internal/store"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

func ValidateAmmount(ammount string) (int64, bool) {
	value := strings.Replace(ammount, ",", ".", 1)
	convValue, err := strconv.ParseFloat(value, 64)
	if err != nil {
		fmt.Printf("A quantidade informada não é válida. O formato deve estar por ex: 10,00 .")
		return 0, false
	}
	return int64(convValue*100 + 0.5), true
}

type Transacao struct {
	IdConta string
	Nome    string
	Valor   int64
}

func CreateTransaction() (*Transacao, bool) {
	idConta := ContentInput("Informe o ID da conta: ")
	nome := ContentInput("Nome completo: ")
	valor, status := ValidateAmmount(ContentInput("Informe a quantidade da transação: "))
	if !status {
		return nil, status
	}
	return &Transacao{
			IdConta: idConta,
			Nome:    nome,
			Valor:   valor,
		},
		true
}

func ProduceWorkflow(kafka store.KafkaStore, ctx context.Context, topic string) {
	if len(topic) == 0 {
		fmt.Println("Defina um tópico para poder utilizar essa operação.")
		return
	}
	content, status := CreateTransaction()
	if !status {
		return
	}
	payload, err := json.Marshal(content)
	if err != nil {
		fmt.Printf("Erro ao criar transação: %s", err.Error())
	}
	kafka.Produce(content.IdConta, payload, ctx, topic)
}
