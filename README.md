# Payment Gateway (simulado)

Gateway de pagamentos simulado, feito para estudar o que importa num gateway: **não perder nem
duplicar cobrança quando algo falha**. Uma loja envia um pagamento; o sistema registra, avalia o
risco e aprova ou recusa. Tudo roda localmente, sem dados reais de cartão nem adquirente.

Este repositório cobre as **fases 1 e 2**:
1. API, PostgreSQL, Docker e testes.
2. O risco num serviço separado, via Kafka, com outbox transacional e consumo idempotente.

## Arquitetura

```
loja ──POST──► payment-api ──(mesma transação)──► payments + outbox_events (PostgreSQL)
                    │                                        │
                    │                                 job do outbox
                    │                                        ▼
                    │                          Kafka: payments.created.v1
                    │                                        │
                    │                                        ▼
                    │                               risk-service (sem banco)
                    │                                        │
                    ▼                                        ▼
        GET /payments/{id} ◄── status ◄── payment-api ◄── Kafka: risk.decisions.v1
```

- `payment-api`: HTTP, idempotência, outbox, consumo das decisões e expiração.
- `risk-service`: consome o pagamento criado, aplica as regras e publica a decisão.
- Neste volume, **um monólito bastaria**. A separação existe para estudar falhas parciais
  ([ADR-0004](docs/adr/0004-risco-em-servico-separado-via-kafka.md)).

## Stack

- Java 21, Spring Boot 4.2.1 (Spring MVC, `JdbcClient`, Bean Validation, Spring for Apache Kafka)
- PostgreSQL 18.7, Flyway
- Apache Kafka 4.4.0 em modo KRaft (um nó)
- JUnit, AssertJ, Awaitility, Testcontainers
- Docker Compose para o ambiente local, GitHub Actions para o CI
- Monorepo Maven: `payment-api`, `risk-service` e `system-tests`

## Como rodar

Pré-requisitos: JDK 21 no `JAVA_HOME` e Docker em execução.

```bash
cp .env.example .env              # troque POSTGRES_PASSWORD antes de subir pela primeira vez
docker compose up -d --wait       # PostgreSQL e Kafka
./mvnw -pl payment-api spring-boot:run -Dspring-boot.run.profiles=local
```

Em outro terminal:

```bash
./mvnw -pl risk-service spring-boot:run
```

No PowerShell, use `Copy-Item .env.example .env` e `.\mvnw.cmd` no lugar de `./mvnw`.

Os dois serviços leem o `.env` da raiz do projeto. A `payment-api` sobe em
`http://localhost:8080`. O perfil `local` cria duas lojas de exemplo. As chaves abaixo são
públicas e servem só para demonstração:

| Loja | Chave de API |
|---|---|
| Local Store A | `sk_local_merchantA_7Xq2mV9pL4rT8sW1nB6cZ3dF5gH0jK` |
| Local Store B | `sk_local_merchantB_9Rw4tY7uI2oP5aS8dF1gH3jK6lZ0xC` |

Se trocar a senha no `.env` depois que o banco já existir, rode `docker compose down -v`.
Isso apaga os dados locais: o Postgres só lê a senha na primeira inicialização.

### Testes

```bash
./mvnw verify
```

O comando precisa do Docker. Os testes sobem PostgreSQL 18.7 e Kafka 4.4.0 reais com
Testcontainers. O módulo `system-tests` empacota os dois serviços e os executa como processos
separados, a partir dos jars. Não é preciso ter um `.env`. A suíte completa leva alguns
minutos.

## Exemplos

O arquivo [`http/payments.http`](http/payments.http) tem os mesmos exemplos para o cliente
HTTP do IntelliJ ou para a extensão REST Client do VS Code. Com `curl` (Linux, macOS ou Git
Bash):

```bash
KEY=sk_local_merchantA_7Xq2mV9pL4rT8sW1nB6cZ3dF5gH0jK

# criar: 201 com status PENDING (repita: mesma resposta, com Idempotent-Replayed: true)
curl -i -X POST http://localhost:8080/payments \
  -H "Authorization: Bearer $KEY" \
  -H "Idempotency-Key: order-1001" \
  -H "Content-Type: application/json" \
  -d '{"amountInCents": 1500, "currency": "BRL"}'

# consultar o resultado: APPROVED em poucos instantes, se o risk-service estiver no ar
curl -s http://localhost:8080/payments/<id> -H "Authorization: Bearer $KEY"

# moeda não suportada: 201 PENDING e, no GET, DECLINED com o motivo
curl -i -X POST http://localhost:8080/payments \
  -H "Authorization: Bearer $KEY" \
  -H "Idempotency-Key: order-1002" \
  -H "Content-Type: application/json" \
  -d '{"amountInCents": 1500, "currency": "USD"}'

# listar
curl -s "http://localhost:8080/payments?limit=10" -H "Authorization: Bearer $KEY"
```

## API

Toda rota exige `Authorization: Bearer <chave de API>`. Os erros seguem o formato Problem
Details (RFC 9457).

| Método e rota | O que faz |
|---|---|
| `POST /payments` | Cria um pagamento `PENDING`. Exige `Idempotency-Key` (1 a 255 caracteres ASCII visíveis). Corpo: `{"amountInCents": 1500, "currency": "BRL"}` |
| `GET /payments/{id}` | Consulta um pagamento da loja autenticada, com o status atual |
| `GET /payments?limit=20&cursor=...` | Lista do mais novo para o mais antigo. `limit` vai de 1 a 100; `nextCursor` é `null` na última página |

| Status | Quando |
|---|---|
| `201` | Pagamento aceito, com `status: PENDING`. A decisão aparece no `GET`. Uma repetição com a mesma chave devolve a resposta original (ainda `PENDING`), com `Idempotent-Replayed: true` |
| `400` | Corpo, header, cursor ou `limit` inválido |
| `401` | Chave de API ausente ou desconhecida |
| `404` | Pagamento inexistente ou de outra loja |
| `409` | Outra requisição com a mesma chave ainda está em andamento depois de 2s. Vem com `Retry-After` |
| `422` | Mesma `Idempotency-Key` com corpo diferente |

Estados: `PENDING -> APPROVED | DECLINED | EXPIRED`. Um pagamento `PENDING` há mais de 5
minutos vira `EXPIRED`. Estados finais não mudam.

Regras de risco, aplicadas pelo `risk-service` com o instante de criação do pagamento:
- moeda diferente de BRL é recusada (`CURRENCY_NOT_SUPPORTED`);
- valor acima de R$ 5.000 é recusado (`AMOUNT_ABOVE_LIMIT`);
- valor acima de R$ 1.000 entre 0h e 6h (exclusivo), no horário de São Paulo, é recusado
  (`NIGHT_AMOUNT_ABOVE_LIMIT`).

## Como a fase 2 evita perder ou duplicar

| Falha | O que acontece |
|---|---|
| Kafka fora do ar | O `POST` só depende do PostgreSQL e responde 201. O evento fica em `outbox_events` e o job publica quando o Kafka volta |
| Processo cai entre a confirmação do broker e o `UPDATE sent_at` | O evento é publicado de novo, com o mesmo `eventId`. O consumidor descarta a cópia |
| `risk-service` parado | O pagamento fica `PENDING`. O consumidor começa do último offset confirmado e decide quando volta |
| Mesmo evento reprocessado pelo `risk-service` | A decisão tem ID derivado do evento de entrada, então a cópia tem o mesmo ID |
| Mesma decisão entregue duas vezes | `processed_events` descarta o `eventId` repetido, e o `WHERE status = 'PENDING'` protege o status |
| Decisão depois de `EXPIRED` | Ignorada, registrada como `IGNORED_NOT_PENDING` e logada |
| Mensagem inválida | Vai para `<tópico>.dlt`, e as seguintes continuam sendo processadas |
| Banco fora do ar no consumidor | Nova tentativa sem limite, com espera de 500ms dobrando até 30s |

## Decisões

- [ADR-0001: requisições simultâneas com a mesma chave](docs/adr/0001-idempotencia-concorrente.md):
  uma única transação, unicidade pelo `UNIQUE` do banco, espera de até 2s, 409 ou 422.
- [ADR-0002: JdbcClient em vez de JPA](docs/adr/0002-jdbc-com-jdbcclient.md)
- [ADR-0003: chave de API aleatória guardada como SHA-256](docs/adr/0003-chave-de-api-sha256.md)
- [ADR-0004: risco num serviço separado, via Kafka](docs/adr/0004-risco-em-servico-separado-via-kafka.md),
  e por que um monólito bastaria.
- [ADR-0005: outbox transacional](docs/adr/0005-outbox-transacional.md)
- [ADR-0006: entrega pelo menos uma vez, com consumo idempotente](docs/adr/0006-entrega-pelo-menos-uma-vez.md)
- [Modelo de dados](docs/modelo-de-dados.md)

## Critérios e onde são testados

Todos rodam contra PostgreSQL e Kafka reais (Testcontainers).

**Fase 2**

| Critério | Teste |
|---|---|
| 1. Kafka fora do ar: o pagamento é aceito e o evento sai quando ele volta | `KafkaOutageTest` (payment-api) e `PaymentFlowIT.paymentIsAcceptedWhileKafkaIsDownAndDecidedWhenKafkaComesBack` |
| 2. `risk-service` parado: fica PENDING e é decidido quando ele volta | `PaymentFlowIT.paymentStaysPendingWhileTheRiskServiceIsDownAndIsDecidedWhenItComesBack` (o processo é morto e iniciado de novo) |
| 3. O mesmo evento entregue duas vezes muda o status uma vez só | `RiskDecisionConsumerTest.sameDecisionDeliveredTwiceChangesTheStatusOnlyOnce` e `PaymentCreatedListenerTest.reprocessingTheSameEventPublishesAnIdenticalDecision` |
| 4. Aprovação depois de EXPIRED é ignorada | `PaymentExpirationTest.approvalThatArrivesAfterTheJobExpiredThePaymentIsIgnoredAndRecorded` e `RiskDecisionConsumerTest.approvalAfterExpiredIsIgnoredAndRecorded` |
| 5. Mensagem inválida vai para o tópico de erros, e a próxima é processada | `RiskDecisionConsumerTest.invalidMessagesGoToTheDeadLetterTopicAndTheNextOneIsProcessed` e `PaymentCreatedListenerTest.sendsInvalidMessagesToTheDeadLetterTopicAndKeepsProcessingTheNextOnes` |
| 6. Os critérios da fase 1 continuam passando | Tabela abaixo |

**Fase 1**

| Critério | Teste |
|---|---|
| 50 requisições simultâneas com a mesma chave criam 1 pagamento | `IdempotencyTest.fiftySimultaneousRequestsWithSameKeyCreateOnePayment` |
| Mesma chave com corpo diferente retorna erro (422) | `IdempotencyTest.rejectsSameKeyWithDifferentBody` |
| Falha no meio da transação não deixa nada gravado (nem no outbox) | `TransactionRollbackTest.failureWhileSavingResponseLeavesNothingPersisted` |
| Uma loja não vê pagamentos de outra | `MerchantIsolationTest` |

Também são testados:
- o `SKIP LOCKED` do outbox e da expiração;
- vários jobs do outbox em paralelo publicando cada evento uma vez;
- erro passageiro com mais tentativas que o limite padrão, sem ir para o `.dlt`;
- os exemplos de evento iguais nos dois módulos (`ContractExamplesIT`);
- os limites exatos das regras de risco.

## Limitações conhecidas

- `outbox_events` e `processed_events` crescem sem limpeza nesta fase.
- A entrega é pelo menos uma vez: o tópico pode ter o mesmo evento mais de uma vez. Quem
  consome precisa deduplicar pelo `eventId`.
- O prazo de expiração conta a partir da criação. Se o Kafka ou o `risk-service` ficar fora
  do ar por mais de 5 minutos, os pagamentos aceitos durante a queda expiram, mesmo que a
  decisão chegue depois.
- A repetição com a mesma chave devolve a resposta original (`PENDING`). A loja consulta o
  status atual no `GET`.
- O job do outbox para no primeiro envio que falha, para preservar a ordem. Uma linha que
  nunca consegue ser publicada trava as seguintes.
- O Kafka roda com um nó, sem replicação.
- Não há endpoint para criar lojas nem para rotacionar chaves. As lojas de exemplo existem só
  no perfil `local`.
- As chaves de idempotência não expiram, e a tabela só cresce.
- Uma requisição que espera pela mesma chave ocupa uma conexão do pool durante a espera
  (até 2s). O limite de 2s (`lock_timeout`) vale só para a espera pela chave, depois que a
  requisição já tem uma conexão. A espera por uma conexão livre é limitada pelo
  `connectionTimeout` do HikariCP (padrão de 30s, sem ajuste no projeto). Com o pool esgotado,
  a requisição pode esperar mais de 2s e terminar em 500, e não em 409.
- Sem webhooks, sem limite de requisições, sem TLS e sem métricas.
- O teste de carga ainda não foi feito. Este README não traz números de desempenho.

## Próximas fases

3. Redis (cache e limite de requisições) e webhooks com novas tentativas
4. Painel em React ou Next.js
5. Grafana, OpenTelemetry e teste de carga com k6
