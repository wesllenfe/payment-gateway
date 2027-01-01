# ADR-0005: Outbox transacional

Status: aceito · Data: 2027-01-01

## Contexto

O pagamento é gravado no PostgreSQL e o evento precisa chegar ao Kafka. Não existe transação
que abranja os dois. Gravar e depois publicar perde o evento se o processo cair entre os dois
passos. Publicar e depois gravar pode anunciar um pagamento que sofreu rollback.

## Opções consideradas

1. **Publicar dentro do `@Transactional`.** Descartada: um rollback depois do envio deixa no
   Kafka um evento de um pagamento que não existe.
2. **Publicar depois do commit (`afterCommit`).** Descartada: uma queda entre o commit e o
   envio perde o evento sem deixar rastro.
3. **CDC (Debezium lendo o WAL).** É robusto, mas exige mais infraestrutura do que o projeto
   precisa.
4. **Outbox com um job de publicação (escolhida).**

## Decisão

- O `POST` grava o pagamento, a reserva da chave, a resposta e uma linha em `outbox_events`,
  tudo na mesma transação. Se algo falhar, nada disso existe.
- Um job agendado, numa transação:
  - seleciona até 20 linhas com `sent_at IS NULL ... FOR UPDATE SKIP LOCKED`;
  - envia cada uma com chave = ID do pagamento;
  - espera a confirmação do broker;
  - marca só as confirmadas com `sent_at`.
  No primeiro envio que falha, o lote para, e as linhas que falharam voltam no próximo ciclo.
- O `SKIP LOCKED` permite mais de uma instância do job sem publicar a mesma linha em paralelo.
- Produtor com `acks=all` e `enable.idempotence=true`. Timeouts curtos e coerentes, porque as
  linhas ficam travadas enquanto o job fala com o Kafka:
  - `max.block.ms=5000`;
  - `request.timeout.ms=5000`;
  - `linger.ms=5`;
  - `delivery.timeout.ms=10000`, que respeita `delivery.timeout.ms >= linger.ms + request.timeout.ms`.

## Consequências

- A entrega é pelo menos uma vez, não exatamente uma. Se o processo cair depois da
  confirmação do broker e antes do commit, a linha é publicada de novo. O consumidor precisa
  ser idempotente (ADR-0006).
- Com o Kafka fora do ar, o `POST` continua respondendo 201. O job fica tentando, e cada ciclo
  prende uma conexão por alguns segundos.
- A ordem entre eventos de um mesmo pagamento só é garantida com uma instância do job. Hoje há
  um único evento por pagamento (`PaymentCreated`), então isso não afeta o fluxo.
- `outbox_events` cresce sem limpeza nesta fase.
