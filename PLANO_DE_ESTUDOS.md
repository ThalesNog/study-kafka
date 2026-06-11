# Plano de Estudos: Kafka + Go para um Sistema de Pagamentos Orientado a Eventos

> Objetivo final: construir um sistema de pagamentos orientado a eventos (event-driven) em Go usando Apache Kafka.
> Ponto de partida: iniciante em Kafka **e** iniciante em Go.

Este plano é dividido em **fases**. Cada fase tem um objetivo claro, conceitos a estudar, e um exercício prático. Não pule a prática — Kafka só "faz sentido" quando você quebra e conserta coisas com as próprias mãos.

Ritmo sugerido: ~6 a 10 horas por semana. O plano cobre ~10 a 12 semanas, mas vá no seu ritmo.

---

## Fase 0 — Fundamentos de Go (1 a 2 semanas)

Você precisa estar minimamente confortável em Go **antes** de misturar com Kafka. Misturar duas coisas novas ao mesmo tempo confunde o que é problema de Go e o que é problema de Kafka.

**Conceitos:**
- Sintaxe básica: variáveis, funções, structs, slices, maps
- Tratamento de erros (o padrão `if err != nil`)
- Ponteiros (básico)
- Interfaces
- **Concorrência**: goroutines, channels, `select`, `sync.WaitGroup`, `context.Context` — isso é essencial, pois clientes Kafka em Go são muito baseados em concorrência
- Módulos Go (`go mod init`, `go get`)
- JSON: `encoding/json` (marshal/unmarshal)

**Recursos:**
- [A Tour of Go](https://go.dev/tour/) — faça do início ao fim
- [Go by Example](https://gobyexample.com/) — referência prática
- Livro: *The Go Programming Language* (Donovan & Kernighan), se quiser profundidade

**Exercício prático:**
- Escreva um programinha CLI que lê um arquivo JSON de "transações" e imprime a soma por usuário. Use structs, slices, maps e tratamento de erro.
- Escreva um programa com 3 goroutines que enviam números por um channel e uma goroutine que soma. Use `context.Context` para cancelar.

**Critério de "pronto":** você consegue ler código Go sem travar e usar goroutines + channels sem copiar e colar.

---

## Fase 1 — Conceitos de Mensageria e "Por que Eventos?" (3 a 5 dias)

Antes de tocar no Kafka, entenda **o problema** que ele resolve.

**Conceitos:**
- Comunicação **síncrona** (REST/HTTP) vs **assíncrona** (mensageria)
- O que é arquitetura **orientada a eventos** (event-driven)
- Acoplamento: por que serviços que conversam direto via HTTP ficam frágeis
- Diferença entre **fila** (queue, ex: RabbitMQ/SQS) e **log de eventos** (Kafka)
- O conceito de **evento** como fato imutável que aconteceu ("PagamentoIniciado", "PagamentoAprovado")

**Recursos:**
- Artigo: "What is Event-Driven Architecture?" (Confluent / AWS têm bons textos introdutórios)
- Vídeo: procure "Kafka in 5 minutes" e "Event-driven architecture explained" no YouTube

**Exercício mental (escreva no seu README):**
- Liste os eventos que existem na vida de um pagamento. Ex: `PagamentoSolicitado → PagamentoValidado → PagamentoAutorizado → PagamentoConfirmado` (ou `PagamentoRecusado`).
- Para cada evento, quem produz e quem consome?

**Critério de "pronto":** você consegue explicar, em voz alta, por que um pagamento se beneficia de eventos em vez de só chamadas HTTP encadeadas.

---

## Fase 2 — Apache Kafka: Conceitos Centrais (1 a 1,5 semana)

Agora o coração. Foque em **entender o modelo mental** antes de programar.

**Conceitos (em ordem):**
1. **Broker** e **cluster** — os servidores Kafka
2. **Topic** (tópico) — o "canal" nomeado onde eventos vivem
3. **Partition** (partição) — como um tópico é dividido para escalar e paralelizar
4. **Offset** — a posição de cada mensagem dentro da partição
5. **Producer** (produtor) — quem escreve eventos
6. **Consumer** (consumidor) e **Consumer Group** — quem lê, e como o trabalho é dividido
7. **Key** (chave) da mensagem — determina a partição → **garante ordem** por chave (CRUCIAL para pagamentos!)
8. **Retention** — Kafka guarda mensagens por tempo/tamanho, não as apaga ao consumir
9. **Replication** — cópias das partições para tolerância a falhas
10. **KRaft vs ZooKeeper** — saiba que ZooKeeper foi a forma antiga; Kafka novo usa KRaft

**Pontos que importam MUITO para pagamentos (anote):**
- Ordem só é garantida **dentro de uma partição**. Use a chave (ex: `id_da_conta`) para que eventos da mesma conta caiam na mesma partição e mantenham ordem.
- Kafka entrega **pelo menos uma vez (at-least-once)** por padrão → você pode receber a mesma mensagem duas vezes → consumidores precisam ser **idempotentes**.

**Recursos:**
- [Documentação oficial — Introduction](https://kafka.apache.org/documentation/#introduction)
- Curso gratuito: [Confluent Developer — Kafka 101](https://developer.confluent.io/courses/apache-kafka/events/)
- Vídeo: série "Apache Kafka Fundamentals" (Confluent, YouTube)

**Critério de "pronto":** você sabe desenhar, num papel, um tópico com 3 partições, um producer, e um consumer group com 2 consumidores, e explicar quem lê o quê.

---

## Fase 3 — Kafka na Prática Local (1 semana)

Hora de rodar Kafka na sua máquina e mexer pela linha de comando, **sem código ainda**.

**Passos:**
1. Suba o Kafka com **Docker Compose** (forma mais simples). Use uma imagem moderna com KRaft (ex: `apache/kafka` ou `confluentinc/cp-kafka`).
2. Use as ferramentas de linha de comando que vêm com o Kafka:
   - `kafka-topics.sh` — criar/listar tópicos
   - `kafka-console-producer.sh` — escrever mensagens à mão
   - `kafka-console-consumer.sh` — ler mensagens
   - `kafka-consumer-groups.sh` — ver offsets e lag

**Exercícios:**
- Crie um tópico `pagamentos` com 3 partições.
- Produza 10 mensagens pelo console com chaves diferentes; observe em quais partições caem.
- Abra 2 consumidores no mesmo consumer group e veja como as partições se dividem.
- Pare um consumidor e veja o outro assumir as partições (rebalanceamento).

**Recurso:**
- [Kafka Quickstart oficial](https://kafka.apache.org/quickstart)
- Procure um `docker-compose.yml` de Kafka KRaft pronto (há muitos no GitHub).

**Critério de "pronto":** você sobe e derruba o cluster local sozinho e entende lag de consumidor.

---

## Fase 4 — Kafka + Go: Primeiro Producer e Consumer (1,5 a 2 semanas)

Conecte os dois mundos. **Escolha UMA biblioteca** e fique com ela.

**Bibliotecas Go (escolha uma):**
- **`segmentio/kafka-go`** — API limpa, idiomática, sem dependência de C. **Recomendada para começar.**
- **`confluent-kafka-go`** — wrapper sobre a librdkafka (C), muito robusta e usada em produção, mas exige toolchain C (cgo).
- **`IBM/sarama`** — pura em Go, madura, porém API mais verbosa.

> Sugestão: comece com **`segmentio/kafka-go`** pela simplicidade. Se depois precisar de recursos avançados (ex: transações), avalie `confluent-kafka-go`.

**Conceitos de código:**
- Criar um `Writer` (producer) e escrever mensagens com chave + valor
- Criar um `Reader` (consumer) com `GroupID`
- Serializar/desserializar eventos como **JSON** (comece simples; Avro/Protobuf vêm depois)
- Usar `context.Context` para timeouts e shutdown gracioso
- Tratar erros de escrita/leitura

**Exercícios:**
- Producer em Go que envia eventos `PagamentoSolicitado` (struct → JSON) para o tópico `pagamentos`, usando `id_da_conta` como chave.
- Consumer em Go que lê do tópico, desserializa o JSON e imprime no log.
- Rode 2 instâncias do consumer no mesmo grupo e veja o paralelismo.

**Critério de "pronto":** você produz e consome eventos JSON em Go com chave e consumer group funcionando.

---

## Fase 5 — Confiabilidade: o que Pagamentos Exigem (1,5 a 2 semanas)

Aqui o plano vira "sério". Pagamentos não toleram perder nem duplicar dinheiro.

**Conceitos:**
- **Garantias de entrega**: at-most-once, **at-least-once**, exactly-once
- **Acks do producer** (`acks=all`) — não considere enviado até as réplicas confirmarem
- **Commit de offset**: automático vs manual. Para pagamentos, **commit manual após processar** é mais seguro.
- **Idempotência**: como processar a mesma mensagem 2x sem cobrar 2x (ex: guardar `id_da_transacao` já processado num banco).
- **Producer idempotente** e **transações Kafka** (exactly-once semantics — EOS)
- **Dead Letter Queue (DLQ)**: tópico para mensagens que falharam repetidamente
- **Retry** com backoff
- **Schema e evolução**: por que eventos mudam de formato com o tempo → introdução a **Schema Registry** + **Avro/Protobuf** (não precisa dominar agora, só entender o porquê)

**Conceitos de domínio (importantes p/ pagamentos):**
- **Outbox Pattern**: como garantir que "salvar no banco" e "publicar evento" aconteçam de forma consistente (evita: gravou no banco mas não publicou o evento, ou vice-versa).
- **Saga Pattern**: como coordenar uma transação distribuída (ex: reservar saldo → autorizar → confirmar) com passos compensatórios em caso de falha.

**Exercícios:**
- Torne seu consumer **idempotente**: mantenha um `map`/banco de IDs já processados e ignore duplicatas.
- Implemente commit manual de offset só **depois** de processar com sucesso.
- Simule uma falha no processamento e mande a mensagem para um tópico `pagamentos.dlq`.

**Recursos:**
- Confluent: "Exactly-Once Semantics" e "Idempotent Producer"
- Artigos sobre **Transactional Outbox** e **Saga** (microservices.io tem páginas excelentes)

**Critério de "pronto":** você explica por que seu consumer não cobra o cliente duas vezes mesmo recebendo a mensagem duas vezes.

---

## Fase 6 — Projeto Final: Mini Sistema de Pagamentos (2 a 3 semanas)

Junte tudo num projeto real, pequeno mas completo. Sugestão de arquitetura:

**Serviços (cada um um binário Go):**
1. **payment-api** (HTTP): recebe `POST /pagamentos`, valida, grava no banco (status `PENDENTE`) e publica evento `PagamentoSolicitado` (use Outbox).
2. **payment-processor** (consumer): consome `PagamentoSolicitado`, simula autorização (ex: aprova/recusa por regra simples), publica `PagamentoAutorizado` ou `PagamentoRecusado`.
3. **notification-service** (consumer): consome os eventos de resultado e "notifica" (só loga, por enquanto).
4. **ledger-service** (consumer): consome `PagamentoAutorizado` e atualiza saldo de forma **idempotente**.

**Tópicos:**
- `pagamentos.solicitados`
- `pagamentos.autorizados`
- `pagamentos.recusados`
- `pagamentos.dlq`

**Requisitos técnicos a praticar:**
- Chave de partição = `id_da_conta` (garante ordem por conta)
- Consumidores idempotentes (sem dupla cobrança)
- Commit manual de offset
- Tratamento de erro com DLQ
- `context` para shutdown gracioso (Ctrl+C encerra limpo)
- Banco de dados simples (PostgreSQL ou SQLite) para estado e tabela outbox
- Tudo orquestrado com Docker Compose (Kafka + Postgres + seus serviços)

**Extras (se sobrar fôlego):**
- Schema Registry + Avro/Protobuf no lugar de JSON
- Métricas (consumer lag) e logs estruturados
- Saga com passo compensatório (ex: estorno)

**Critério de "pronto":** você faz um `POST` e vê o pagamento fluir pelos serviços via eventos, sobrevivendo a reinício de um consumidor sem perder nem duplicar.

---

## Boas Práticas e Armadilhas (leia recorrentemente)

- **Ordem**: só existe dentro da partição. Escolha bem a chave.
- **Idempotência não é opcional** em pagamentos.
- **Não confie em entrega única**: projete para receber a mensagem 2x.
- **Não use Kafka como banco de dados**, mas lembre que ele guarda o histórico (retention).
- **Pagamentos = dinheiro**: nunca processe um evento crítico antes de confirmar que pode processá-lo de forma segura/idempotente.
- **Schema muda**: planeje evolução de eventos desde cedo.
- **Comece simples (JSON)**, sofistique depois (Avro/Protobuf, EOS, Saga).

---

## Mapa de Recursos (resumo)

| Tema | Recurso |
|---|---|
| Go básico | [Tour of Go](https://go.dev/tour/), [Go by Example](https://gobyexample.com/) |
| Kafka conceitos | [Confluent Kafka 101](https://developer.confluent.io/courses/apache-kafka/events/) |
| Kafka oficial | [kafka.apache.org/documentation](https://kafka.apache.org/documentation/) |
| Quickstart | [kafka.apache.org/quickstart](https://kafka.apache.org/quickstart) |
| Cliente Go | [github.com/segmentio/kafka-go](https://github.com/segmentio/kafka-go) |
| Cliente Go (prod) | [github.com/confluentinc/confluent-kafka-go](https://github.com/confluentinc/confluent-kafka-go) |
| Padrões | [microservices.io](https://microservices.io/patterns/) (Outbox, Saga) |

---

## Checklist de Progresso

- [ ] Fase 0 — Fundamentos de Go
- [ ] Fase 1 — Mensageria e eventos
- [ ] Fase 2 — Conceitos centrais do Kafka
- [ ] Fase 3 — Kafka local na linha de comando
- [ ] Fase 4 — Producer/Consumer em Go
- [ ] Fase 5 — Confiabilidade (idempotência, DLQ, outbox)
- [ ] Fase 6 — Projeto final do sistema de pagamentos
