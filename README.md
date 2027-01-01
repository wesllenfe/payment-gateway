# Payment Gateway (simulado)

API de pagamentos simulada, feita para estudar o que importa num gateway: **não perder nem
duplicar cobrança quando algo falha**. Uma loja envia um pagamento; o sistema registra,
avalia o risco e aprova ou recusa. Tudo roda localmente, sem dados reais de cartão nem
adquirente.

Este repositório cobre a **fase 1**: API, PostgreSQL, Docker e testes.

## Stack

- Java 21, Spring Boot 4.2.1 (Spring MVC, `JdbcClient`, Bean Validation)
- PostgreSQL 18.7, Flyway
- JUnit 5, AssertJ, Testcontainers
- Docker Compose para o banco local, GitHub Actions para o CI

## Como rodar

Pré-requisitos: JDK 21 no `JAVA_HOME` e Docker em execução.

```bash
cp .env.example .env              # troque POSTGRES_PASSWORD antes de subir pela primeira vez
docker compose up -d --wait
./mvnw -pl payment-api spring-boot:run -Dspring-boot.run.profiles=local
```

No PowerShell, use `Copy-Item .env.example .env` e `.\mvnw.cmd` no lugar de `./mvnw`.

A aplicação lê o `.env` da pasta do projeto e sobe em `http://localhost:8080`. O perfil
`local` cria duas lojas de exemplo. As chaves abaixo são públicas e servem só para
demonstração:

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

O comando precisa do Docker, porque os testes de integração sobem um PostgreSQL 18.7 real
com Testcontainers. Não é preciso ter um `.env`.

## Exemplos

O arquivo [`http/payments.http`](http/payments.http) tem os mesmos exemplos para o cliente
HTTP do IntelliJ ou para a extensão REST Client do VS Code. Com `curl` (Linux, macOS ou Git
Bash):

```bash
KEY=sk_local_merchantA_7Xq2mV9pL4rT8sW1nB6cZ3dF5gH0jK

# criar (repita o comando: a resposta é a mesma, com Idempotent-Replayed: true)
curl -i -X POST http://localhost:8080/payments \
  -H "Authorization: Bearer $KEY" \
  -H "Idempotency-Key: order-1001" \
  -H "Content-Type: application/json" \
  -d '{"amountInCents": 1500, "currency": "BRL"}'

# recusado pelo risco: 201 com status DECLINED e o motivo
curl -i -X POST http://localhost:8080/payments \
  -H "Authorization: Bearer $KEY" \
  -H "Idempotency-Key: order-1002" \
  -H "Content-Type: application/json" \
  -d '{"amountInCents": 1500, "currency": "USD"}'

# listar e consultar
curl -s "http://localhost:8080/payments?limit=10" -H "Authorization: Bearer $KEY"
curl -s http://localhost:8080/payments/<id> -H "Authorization: Bearer $KEY"
```

## API

Toda rota exige `Authorization: Bearer <chave de API>`. Os erros seguem o formato Problem
Details (RFC 9457).

| Método e rota | O que faz |
|---|---|
| `POST /payments` | Cria um pagamento. Exige `Idempotency-Key` (1 a 255 caracteres ASCII visíveis). Corpo: `{"amountInCents": 1500, "currency": "BRL"}` |
| `GET /payments/{id}` | Consulta um pagamento da loja autenticada |
| `GET /payments?limit=20&cursor=...` | Lista do mais novo para o mais antigo. `limit` vai de 1 a 100; `nextCursor` é `null` na última página |

| Status | Quando |
|---|---|
| `201` | Pagamento criado, aprovado ou recusado pelo risco (`status` e `declineReasons` no corpo). Uma repetição com a mesma chave devolve a resposta original, com `Idempotent-Replayed: true` |
| `400` | Corpo, header, cursor ou `limit` inválido |
| `401` | Chave de API ausente ou desconhecida |
| `404` | Pagamento inexistente ou de outra loja |
| `409` | Outra requisição com a mesma chave ainda está em andamento depois de 2s. Vem com `Retry-After` |
| `422` | Mesma `Idempotency-Key` com corpo diferente |

Regras de risco, avaliadas no instante de criação do pagamento:
- moeda diferente de BRL é recusada (`CURRENCY_NOT_SUPPORTED`);
- valor acima de R$ 5.000 é recusado (`AMOUNT_ABOVE_LIMIT`);
- valor acima de R$ 1.000 entre 0h e 6h (exclusivo), no horário de São Paulo, é recusado
  (`NIGHT_AMOUNT_ABOVE_LIMIT`).

## Decisões

- [ADR-0001: requisições simultâneas com a mesma chave](docs/adr/0001-idempotencia-concorrente.md):
  uma única transação, unicidade pelo `UNIQUE` do banco, espera de até 2s, 409 ou 422.
- [ADR-0002: JdbcClient em vez de JPA](docs/adr/0002-jdbc-com-jdbcclient.md)
- [ADR-0003: chave de API aleatória guardada como SHA-256](docs/adr/0003-chave-de-api-sha256.md)
- [Modelo de dados](docs/modelo-de-dados.md)

Estado final não muda: a única transição gravada é `UPDATE ... WHERE status = 'PENDING'`, e
a aplicação exige exatamente uma linha afetada.

## Critérios da fase 1 e onde são testados

Todos rodam contra PostgreSQL real (Testcontainers):

| Critério | Teste |
|---|---|
| 50 requisições simultâneas com a mesma chave criam 1 pagamento | `IdempotencyTest.fiftySimultaneousRequestsWithSameKeyCreateOnePayment` |
| Mesma chave com corpo diferente retorna erro (422) | `IdempotencyTest.rejectsSameKeyWithDifferentBody` |
| Falha no meio da transação não deixa nada gravado | `TransactionRollbackTest.failureWhileSavingResponseLeavesNothingPersisted` |
| Uma loja não vê pagamentos de outra | `MerchantIsolationTest` |

Também são testados: o 409 por espera esgotada, o rollback e o commit da primeira transação
enquanto a segunda espera, duas transições concorrentes do mesmo pagamento, os limites
exatos das regras de risco e a paginação sem repetir nem pular itens.

## Limitações conhecidas

- Não há endpoint para criar lojas nem para rotacionar chaves. As lojas de exemplo existem só
  no perfil `local`.
- `EXPIRED` existe na máquina de estados, mas nada leva um pagamento a esse estado ainda.
- As chaves de idempotência não expiram, e a tabela só cresce.
- Uma requisição que espera pela mesma chave ocupa uma conexão do pool durante a espera
  (até 2s). O limite de 2s (`lock_timeout`) vale só para a espera pela chave, depois que a
  requisição já tem uma conexão. A espera por uma conexão livre é limitada pelo
  `connectionTimeout` do HikariCP (padrão de 30s, sem ajuste no projeto). Com o pool esgotado,
  a requisição pode esperar mais de 2s e terminar em 500, e não em 409.
- Sem webhooks, sem limite de requisições, sem TLS e sem métricas.
- O teste de carga ainda não foi feito. Este README não traz números de desempenho.

## Próximas fases

2. Kafka, outbox e serviço de risco separado
3. Redis (cache e limite de requisições) e webhooks com novas tentativas
4. Painel em React ou Next.js
5. Grafana, OpenTelemetry e teste de carga com k6
