# Fase 6 — Passo a Passo: Mini Sistema de Pagamentos Orientado a Eventos

> Pré-requisito: ter feito as Fases 0 a 5. Você já produz/consome em Go, entende partições, chaves, idempotência e DLQ.
>
> Objetivo: construir, do zero, 4 serviços Go que conversam **só por eventos Kafka**, com Postgres para estado, Outbox para consistência, consumidores idempotentes e DLQ.

A ideia é construir **incrementalmente**: cada passo entrega algo que roda. Não tente escrever tudo de uma vez.

---

## Visão Geral da Arquitetura

```
                    POST /pagamentos
                          │
                          ▼
                 ┌─────────────────┐
                 │   payment-api   │  grava no Postgres (status PENDENTE)
                 │     (HTTP)      │  + grava na tabela outbox
                 └────────┬────────┘
                          │ (publisher lê outbox e publica)
                          ▼
            tópico: pagamentos.solicitados
                          │
                          ▼
                 ┌─────────────────┐
                 │payment-processor│  decide aprovar/recusar
                 │   (consumer)    │
                 └────┬───────┬────┘
            aprovado  │       │ recusado
                      ▼       ▼
   pagamentos.autorizados   pagamentos.recusados
            │      │                  │
            ▼      ▼                  ▼
  ┌──────────┐ ┌──────────────┐ ┌──────────────────┐
  │  ledger  │ │ notification │ │   notification   │
  │(idempot.)│ │  (consumer)  │ │   (consumer)     │
  └──────────┘ └──────────────┘ └──────────────────┘

   falha repetida em qualquer consumer → pagamentos.dlq
```

**Eventos (todos JSON):**
- `PagamentoSolicitado` → tópico `pagamentos.solicitados`
- `PagamentoAutorizado` → tópico `pagamentos.autorizados`
- `PagamentoRecusado` → tópico `pagamentos.recusados`

**Chave de todas as mensagens:** `conta_id` (garante ordem por conta dentro da partição).

---

## Passo 1 — Infraestrutura: subir Kafka + Postgres

Crie `docker-compose.yml` na raiz do projeto com Kafka (KRaft) e Postgres.

```yaml
services:
  kafka:
    image: apache/kafka:3.8.0
    container_name: kafka
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0

  postgres:
    image: postgres:16
    container_name: postgres
    ports:
      - "5432:5432"
    environment:
      POSTGRES_USER: pay
      POSTGRES_PASSWORD: pay
      POSTGRES_DB: payments
    volumes:
      - pgdata:/var/lib/postgresql/data

volumes:
  pgdata:
```

**Faça:**
1. `docker compose up -d`
2. Crie os tópicos (entre no container ou use script):
   ```bash
   docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic pagamentos.solicitados  --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
   docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic pagamentos.autorizados  --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
   docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic pagamentos.recusados    --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
   docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic pagamentos.dlq          --partitions 1 --replication-factor 1 --bootstrap-server localhost:9092
   ```
3. Confirme: `... --list --bootstrap-server localhost:9092`

**Pronto quando:** Kafka e Postgres no ar, 4 tópicos criados.

---

## Passo 2 — Estrutura do projeto Go

Layout monorepo simples (vários binários, código compartilhado em `internal`):

```
study-kafka/
├── docker-compose.yml
├── go.mod
├── cmd/
│   ├── payment-api/main.go
│   ├── payment-processor/main.go
│   ├── ledger-service/main.go
│   └── notification-service/main.go
├── internal/
│   ├── events/events.go        # structs dos eventos + nomes de tópicos
│   ├── kafkax/producer.go      # helper de producer
│   ├── kafkax/consumer.go      # helper de consumer (com DLQ)
│   └── db/db.go                # conexão Postgres + migrations simples
└── migrations.sql
```

**Faça:**
```bash
go mod init study-kafka
go get github.com/segmentio/kafka-go
go get github.com/jackc/pgx/v5
go get github.com/google/uuid
```

**Pronto quando:** `go build ./...` roda (mesmo sem lógica ainda).

---

## Passo 3 — Definir os eventos (contrato)

`internal/events/events.go` — todos os serviços dependem disso. Defina primeiro.

```go
package events

const (
	TopicSolicitados = "pagamentos.solicitados"
	TopicAutorizados = "pagamentos.autorizados"
	TopicRecusados   = "pagamentos.recusados"
	TopicDLQ         = "pagamentos.dlq"
)

// PagamentoSolicitado: emitido pela API quando um pagamento entra.
type PagamentoSolicitado struct {
	TransacaoID string  `json:"transacao_id"` // idempotência ponta-a-ponta
	ContaID     string  `json:"conta_id"`     // chave de particionamento
	Valor       int64   `json:"valor"`        // em centavos! nunca float p/ dinheiro
	Moeda       string  `json:"moeda"`
	CriadoEm    string  `json:"criado_em"`
}

type PagamentoAutorizado struct {
	TransacaoID string `json:"transacao_id"`
	ContaID     string `json:"conta_id"`
	Valor       int64  `json:"valor"`
}

type PagamentoRecusado struct {
	TransacaoID string `json:"transacao_id"`
	ContaID     string `json:"conta_id"`
	Motivo      string `json:"motivo"`
}
```

> Regra de ouro: **dinheiro em inteiro (centavos)**, nunca `float64`. Float perde precisão e cobra errado.

**Pronto quando:** structs compilam e fazem sentido para o fluxo desenhado.

---

## Passo 4 — Schema do banco (estado + outbox + idempotência)

`migrations.sql`:

```sql
-- Estado dos pagamentos (dono: payment-api)
CREATE TABLE IF NOT EXISTS pagamentos (
    transacao_id TEXT PRIMARY KEY,
    conta_id     TEXT NOT NULL,
    valor        BIGINT NOT NULL,
    moeda        TEXT NOT NULL,
    status       TEXT NOT NULL,          -- PENDENTE | AUTORIZADO | RECUSADO
    criado_em    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Outbox: garante "salvar + publicar" atômico (Passo 5)
CREATE TABLE IF NOT EXISTS outbox (
    id          BIGSERIAL PRIMARY KEY,
    topico      TEXT NOT NULL,
    chave       TEXT NOT NULL,
    payload     JSONB NOT NULL,
    publicado   BOOLEAN NOT NULL DEFAULT false,
    criado_em   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Idempotência do ledger: cada transação processada uma única vez
CREATE TABLE IF NOT EXISTS ledger_processados (
    transacao_id TEXT PRIMARY KEY,
    processado_em TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Saldo das contas (dono: ledger-service)
CREATE TABLE IF NOT EXISTS saldos (
    conta_id TEXT PRIMARY KEY,
    saldo    BIGINT NOT NULL DEFAULT 0
);
```

Aplique: `docker exec -i postgres psql -U pay -d payments < migrations.sql`

**Pronto quando:** tabelas existem (`\dt` no psql).

---

## Passo 5 — payment-api (HTTP + Outbox Pattern)

O passo mais importante de consistência. **Não** publique no Kafka direto do handler HTTP — isso pode gravar no banco e falhar ao publicar (ou o contrário). Use **Outbox**:

**Fluxo do handler `POST /pagamentos`:**
1. Validar entrada (valor > 0, conta existe, etc.)
2. Abrir **uma transação SQL**:
   - `INSERT` em `pagamentos` (status `PENDENTE`)
   - `INSERT` em `outbox` (tópico `pagamentos.solicitados`, chave `conta_id`, payload = JSON do evento)
   - `COMMIT` — os dois numa transação só → atômico
3. Responder `202 Accepted` com o `transacao_id`

**Publisher (goroutine separada no mesmo binário, ou outro processo):**
- A cada X ms: `SELECT` linhas de `outbox WHERE publicado = false ORDER BY id`
- Publica cada uma no Kafka
- Marca `publicado = true`
- Use `transacao_id` como chave de idempotência caso publique duplicado (consumidor trata)

Esqueleto do handler:

```go
func (s *Server) criarPagamento(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ContaID string `json:"conta_id"`
		Valor   int64  `json:"valor"`
		Moeda   string `json:"moeda"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Valor <= 0 {
		http.Error(w, "payload inválido", http.StatusBadRequest)
		return
	}

	txID := uuid.NewString()
	evt := events.PagamentoSolicitado{
		TransacaoID: txID, ContaID: req.ContaID,
		Valor: req.Valor, Moeda: req.Moeda,
	}
	payload, _ := json.Marshal(evt)

	tx, err := s.db.Begin(r.Context())
	if err != nil { http.Error(w, "erro interno", 500); return }
	defer tx.Rollback(r.Context())

	_, err = tx.Exec(r.Context(),
		`INSERT INTO pagamentos (transacao_id, conta_id, valor, moeda, status)
		 VALUES ($1,$2,$3,$4,'PENDENTE')`,
		txID, req.ContaID, req.Valor, req.Moeda)
	if err != nil { http.Error(w, "erro interno", 500); return }

	_, err = tx.Exec(r.Context(),
		`INSERT INTO outbox (topico, chave, payload)
		 VALUES ($1,$2,$3)`,
		events.TopicSolicitados, req.ContaID, payload)
	if err != nil { http.Error(w, "erro interno", 500); return }

	if err := tx.Commit(r.Context()); err != nil {
		http.Error(w, "erro interno", 500); return
	}

	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{"transacao_id": txID})
}
```

**Teste:** `curl -X POST localhost:8080/pagamentos -d '{"conta_id":"c1","valor":1000,"moeda":"BRL"}'` → veja a linha em `pagamentos`, em `outbox`, e depois a mensagem chegar no tópico (`kafka-console-consumer`).

**Pronto quando:** um POST gera mensagem em `pagamentos.solicitados`.

---

## Passo 6 — payment-processor (decide aprovar/recusar)

Consumer do tópico `pagamentos.solicitados`. Aplica uma regra simples e publica o resultado.

**Fluxo por mensagem:**
1. Desserializar `PagamentoSolicitado`
2. Regra de exemplo: aprova se `valor <= 100000` (R$1000), senão recusa
3. Publicar `PagamentoAutorizado` em `pagamentos.autorizados` OU `PagamentoRecusado` em `pagamentos.recusados` (chave = `conta_id`)
4. **Commit manual do offset só após publicar com sucesso**
5. Se falhar repetidamente → mandar para `pagamentos.dlq`

```go
func processar(msg kafka.Message, prod *kafkax.Producer) error {
	var evt events.PagamentoSolicitado
	if err := json.Unmarshal(msg.Value, &evt); err != nil {
		return fmt.Errorf("json inválido: %w", err) // vai p/ DLQ
	}

	if evt.Valor <= 100000 {
		out := events.PagamentoAutorizado{
			TransacaoID: evt.TransacaoID, ContaID: evt.ContaID, Valor: evt.Valor,
		}
		return prod.Publicar(events.TopicAutorizados, evt.ContaID, out)
	}
	out := events.PagamentoRecusado{
		TransacaoID: evt.TransacaoID, ContaID: evt.ContaID, Motivo: "valor acima do limite",
	}
	return prod.Publicar(events.TopicRecusados, evt.ContaID, out)
}
```

> Aqui ainda **não** atualize o saldo nem o status final — quem faz isso são os consumidores a jusante. O processor só decide e emite o próximo evento.

**Pronto quando:** mensagem em `solicitados` vira mensagem em `autorizados` ou `recusados`.

---

## Passo 7 — ledger-service (consumidor IDEMPOTENTE)

O serviço que mexe em dinheiro. **Idempotência obrigatória.** Consome `pagamentos.autorizados`.

**Fluxo por mensagem, tudo numa transação SQL:**
1. Desserializar `PagamentoAutorizado`
2. `INSERT INTO ledger_processados (transacao_id) ... ON CONFLICT DO NOTHING`
3. Se o insert afetou **0 linhas** → já processei essa transação → **ignora** (idempotente) e commita offset
4. Se afetou 1 linha → é nova → `UPDATE saldos SET saldo = saldo + valor` (upsert da conta)
5. `COMMIT` SQL → depois commit do offset Kafka

```go
func aplicarNoLedger(ctx context.Context, db *pgxpool.Pool, evt events.PagamentoAutorizado) error {
	tx, err := db.Begin(ctx)
	if err != nil { return err }
	defer tx.Rollback(ctx)

	ct, err := tx.Exec(ctx,
		`INSERT INTO ledger_processados (transacao_id) VALUES ($1)
		 ON CONFLICT (transacao_id) DO NOTHING`, evt.TransacaoID)
	if err != nil { return err }

	if ct.RowsAffected() == 0 {
		return nil // duplicata: já processado, não cobra de novo
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO saldos (conta_id, saldo) VALUES ($1, $2)
		 ON CONFLICT (conta_id) DO UPDATE SET saldo = saldos.saldo + EXCLUDED.saldo`,
		evt.ContaID, evt.Valor)
	if err != nil { return err }

	return tx.Commit(ctx)
}
```

**Teste de idempotência (o mais importante da fase):**
- Pare o ledger no meio (Ctrl+C) **depois** de gravar no banco mas **antes** do commit de offset.
- Suba de novo: a mesma mensagem chega outra vez → `ON CONFLICT DO NOTHING` impede a dupla cobrança.
- Confira o saldo: somou só uma vez. ✅

**Pronto quando:** reprocessar a mesma mensagem **não** altera o saldo duas vezes.

---

## Passo 8 — notification-service (consumidor simples)

Consome **dois** tópicos: `pagamentos.autorizados` e `pagamentos.recusados`. Por enquanto, só loga ("notificação enviada para conta X: aprovado/recusado").

- Use um **consumer group diferente** do ledger (cada serviço lê o tópico de forma independente — esse é o poder do log de eventos!).
- Demonstra: o mesmo evento `autorizado` é consumido pelo ledger **e** pela notification, sem um atrapalhar o outro.

**Pronto quando:** ao aprovar/recusar, aparece log da notificação.

---

## Passo 9 — DLQ e retry (resiliência)

No helper de consumer (`internal/kafkax/consumer.go`), envolva o processamento:

1. Tenta processar a mensagem.
2. Em erro: tenta de novo N vezes com backoff (ex: 3 tentativas, espera crescente).
3. Esgotou as tentativas → publica a mensagem original em `pagamentos.dlq` (com header do erro e do tópico de origem) → commita o offset (para não travar a partição).

```go
const maxTentativas = 3

func (c *Consumer) Run(ctx context.Context, handler func(kafka.Message) error) {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil { return } // ctx cancelado

		var procErr error
		for i := 0; i < maxTentativas; i++ {
			if procErr = handler(msg); procErr == nil { break }
			time.Sleep(time.Duration(i+1) * 200 * time.Millisecond)
		}
		if procErr != nil {
			c.enviarParaDLQ(ctx, msg, procErr) // não trava a partição
		}
		c.reader.CommitMessages(ctx, msg) // commit manual após resolver
	}
}
```

**Teste:** force erro (ex: JSON inválido produzido à mão no tópico) → veja a mensagem cair na `pagamentos.dlq` e o consumer seguir vivo.

**Pronto quando:** mensagem venenosa vai para DLQ sem travar o serviço.

---

## Passo 10 — Shutdown gracioso e atualizar status final

1. **Shutdown gracioso:** capture `SIGINT/SIGTERM` com `signal.NotifyContext`, cancele o `context`, feche readers/writers e a conexão do banco antes de sair. Evita perder mensagens em voo.

```go
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()
// ... passe ctx para consumers/producers; ao Ctrl+C tudo encerra limpo
```

2. **Fechar o ciclo:** crie um consumer (ou estenda a notification) que escute `autorizados`/`recusados` e faça `UPDATE pagamentos SET status = 'AUTORIZADO'/'RECUSADO'` — assim a tabela de estado reflete o resultado final e a API pode oferecer `GET /pagamentos/{id}`.

**Pronto quando:** Ctrl+C encerra sem erro e o status final aparece no banco.

---

## Passo 11 — Rodar tudo junto

1. Suba infra: `docker compose up -d`
2. Em 4 terminais (ou via Makefile / docker-compose dos serviços):
   ```bash
   go run ./cmd/payment-api
   go run ./cmd/payment-processor
   go run ./cmd/ledger-service
   go run ./cmd/notification-service
   ```
3. Dispare pagamentos:
   ```bash
   curl -X POST localhost:8080/pagamentos -d '{"conta_id":"c1","valor":5000,"moeda":"BRL"}'
   curl -X POST localhost:8080/pagamentos -d '{"conta_id":"c1","valor":900000,"moeda":"BRL"}'  # recusado
   ```
4. Observe: evento flui api → processor → ledger + notification. Confira `saldos` e `pagamentos` no Postgres.

**Pronto quando:** o pagamento percorre todos os serviços só por eventos.

---

## Roteiro de Testes (prove que funciona)

| Teste | Como | Esperado |
|---|---|---|
| Caminho feliz | POST valor baixo | status `AUTORIZADO`, saldo somado |
| Recusa | POST valor alto | status `RECUSADO`, saldo inalterado |
| **Idempotência** | matar ledger antes do commit, reiniciar | saldo soma 1x só |
| Ordem por conta | vários POSTs mesma `conta_id` | processados em ordem (mesma partição) |
| DLQ | injetar JSON inválido | vai p/ `pagamentos.dlq`, serviço vivo |
| Escala | 2 instâncias do ledger no mesmo grupo | partições dividem entre elas |
| Resiliência | derrubar 1 instância do ledger | a outra assume (rebalance) |

---

## Critérios de Conclusão da Fase 6

- [ ] Passo 1 — Kafka + Postgres + tópicos no ar
- [ ] Passo 2 — estrutura Go compila
- [ ] Passo 3 — eventos definidos
- [ ] Passo 4 — schema do banco aplicado
- [ ] Passo 5 — payment-api com Outbox publicando
- [ ] Passo 6 — processor decidindo
- [ ] Passo 7 — ledger idempotente (teste de duplicata passa)
- [ ] Passo 8 — notification consumindo independente
- [ ] Passo 9 — DLQ + retry funcionando
- [ ] Passo 10 — shutdown gracioso + status final
- [ ] Passo 11 — tudo rodando junto
- [ ] Roteiro de testes — todos os cenários verdes

## Próximos níveis (depois que tudo funcionar)

- Trocar JSON por **Avro/Protobuf + Schema Registry**
- Implementar **Saga** com passo compensatório (estorno em falha downstream)
- Métricas de **consumer lag** + logs estruturados
- **Producer idempotente / transações Kafka** (exactly-once)
- Testes automatizados com Kafka em container (`testcontainers-go`)
