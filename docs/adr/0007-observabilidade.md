# ADR-0007: O que medir, e como, para achar o primeiro gargalo

Status: aceito · Data: 2027-01-01

## Contexto

A fase 5 quer medir o sistema sob carga e apontar o primeiro gargalo com evidência. Um POST
só cria o pagamento em PENDING. A decisão chega depois, passando por outbox, Kafka,
`risk-service` e de novo Kafka. Medir só a latência HTTP esconderia uma fila crescendo
atrás da API.

## Decisão

- **Métricas (Micrometer + Prometheus, coleta a cada 5 s).**
  - Latência e erros do `POST /payments`, em histograma com um bucket exato em 500 ms.
  - Pool do HikariCP: conexões ativas, threads esperando conexão e tempo para obtê-la.
  - Outbox: eventos não enviados e idade do mais antigo.
  - Atraso de cada grupo de consumidores.
  - Tempo de PENDING até a decisão aplicada, em histograma com buckets exatos em 1 s e 5 s.
  - Decisões por resultado (`APPLIED`, `IGNORED_NOT_PENDING`, `DUPLICATE`), pagamentos
    expirados e mensagens no `.dlt`.
  - CPU, heap e GC das JVMs.
  - Os EXPIRED são contados à parte, porque saem do histograma de decisão: uma fila grande
    faria o tempo até a decisão parecer menor do que é.
- **Atraso dos consumidores medido no broker.** O `payment-api` lê a cada 5 s, com
  `AdminClient`, o offset final de cada partição menos o offset confirmado pelo grupo, para
  `payment-api` e `risk-service`. A métrica `records-lag` do próprio consumidor some quando o
  consumidor cai, justamente quando o atraso mais importa.
- **Rastreamento com OpenTelemetry, exportado por OTLP para o Tempo.** A observação do
  Spring Kafka cria os spans de envio e consumo e leva o contexto no header `traceparent`.
  O outbox quebraria o trace: o POST termina antes de o job publicar, em outra thread. Por
  isso o POST grava o `traceparent` atual numa coluna do `outbox_events` (V5), e o job publica
  dentro de um span filho desse contexto. Um trace vai da requisição à decisão aplicada.
- **Amostragem fixa por probabilidade:** 100% nos testes e no smoke, 10% em todas as
  medições, antes e depois da mudança. A amostragem é decidida na origem, e o
  `traceparent` leva a decisão adiante, então um trace amostrado fica completo nos dois
  serviços.
- **Degradação definida antes de medir:** por 30 s seguidos, p95 do POST acima de 500 ms,
  mais de 1% de 5xx ou timeout, ou p95 de PENDING até a decisão acima de 5 s.

## Consequências

- O gauge do outbox consulta o banco a cada coleta (índice parcial `WHERE sent_at IS NULL`).
  Com coleta a cada 5 s o custo é pequeno, mas existe e entra na medição.
- Percentis vêm de buckets e são estimativas; os limites de degradação têm bucket exato.
- O `traceparent` guardado é um contexto de rastreamento, não um dado de negócio: pode ser nulo,
  e o job publica igual.
- `/actuator/prometheus` fica aberto e sem autenticação. Basta para rodar local; em produção
  ficaria numa porta de gerência protegida.
- Com 10% de amostragem, um trace específico pode não existir. A evidência de gargalo vem das
  métricas, e os traces mostram onde o tempo é gasto dentro de uma requisição.
