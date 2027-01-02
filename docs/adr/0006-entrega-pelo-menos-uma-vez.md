# ADR-0006: Entrega pelo menos uma vez, com consumo idempotente

Status: aceito · Data: 2027-01-01

## Contexto

O outbox (ADR-0005) e os consumidores podem repetir mensagens. Um consumidor pode cair depois
de processar e antes de confirmar o offset, e uma mudança de partições entre consumidores
(rebalance) também reentrega mensagens. Repetir não pode mudar o resultado, nem cobrar duas
vezes.

## Opções consideradas

1. **Exatamente uma vez com transações do Kafka.** Só cobre o caminho Kafka → Kafka. O
   `payment-api` grava no PostgreSQL, fora da transação do Kafka, então o problema continuaria
   lá.
2. **No máximo uma vez (confirmar o offset antes de processar).** Descartada: perde decisões.
3. **Pelo menos uma vez, com consumidores idempotentes (escolhida).**

## Decisão

- Todo evento tem `eventId` único. O `risk-service` não tem banco e deriva o ID da decisão do
  ID do evento de entrada (`UUID.nameUUIDFromBytes`). O mesmo `PaymentCreated` gera sempre a
  mesma decisão, com o mesmo ID, porque as regras só dependem dos dados do evento.
- O `payment-api` consome `risk.decisions.v1` numa transação:
  - trava o pagamento com `FOR UPDATE`;
  - se o `eventId` já está em `processed_events`, ignora a mensagem;
  - senão, aplica a transição com `WHERE status = 'PENDING'` e grava o `eventId` com o
    resultado: `APPLIED` ou `IGNORED_NOT_PENDING`.
  Um resultado que chega depois de `EXPIRED` é ignorado, fica registrado e gera um log de aviso.
- O offset só é confirmado depois do processamento (`AckMode.RECORD`). Um grupo novo começa do
  início do tópico (`auto.offset.reset=earliest`), para não perder o que foi publicado
  enquanto o serviço estava parado.
- **Erro permanente** vai direto para `<tópico>.dlt`, sem travar as demais mensagens. São erros
  permanentes: JSON inválido, campo faltando ou valor fora do domínio, e pagamento inexistente.
- **Erro passageiro** (banco fora do ar, broker indisponível) é tentado de novo sem limite de
  tentativas. A espera cresce de 500ms, multiplicada por 2, até um teto de 30s, bem abaixo do
  `max.poll.interval.ms` de 5 minutos. Assim, a espera nunca tira o consumidor do grupo.

## Consequências

- O status muda uma única vez, por duas barreiras: o ID em `processed_events` e o
  `WHERE status = 'PENDING'`.
- Enquanto um erro passageiro persiste, a partição afetada para de andar, e isso é
  intencional. Se o problema durar mais de 5 minutos, os pagamentos expiram (ADR-0004).
- `processed_events` cresce sem limpeza nesta fase.

## Atualização (fase 5): decisões comitadas em lote

A medição da fase 5 mostrou que o consumidor de decisões é a primeira fila a atrasar: ele faz um
commit no PostgreSQL por decisão, e cada commit espera um fsync do WAL (cerca de 100 a 150 ms no
HD de 5400 rpm usado). Por isso, a payment-api passou a poder comitar as decisões em lote, ligado
por `payment-gateway.kafka.decisions.batch-size` (0, o padrão, mantém um commit por decisão).

- Com lote, o listener recebe até `batch-size` mensagens por poll e aplica todas numa única
  transação. O offset é confirmado por lote (`AckMode.BATCH`), depois do commit.
- As barreiras continuam as mesmas, por mensagem: o ID em `processed_events` e o
  `WHERE status = 'PENDING'`. Um evento repetido dentro do lote é ignorado; uma decisão para
  pagamento `EXPIRED` é ignorada e registrada.
- Se o lote falha, a transação inteira é desfeita e as mensagens são processadas uma a uma, cada
  uma na sua transação. Uma mensagem inválida vai para o `.dlt` sem desfazer as válidas; um erro
  passageiro é tentado de novo a partir da mensagem que falhou.
- Métricas e tempo até a decisão só são registrados depois do commit, para que um lote desfeito
  e reprocessado não conte as decisões duas vezes. `payments.decisions.per.commit` registra
  quantas decisões cada commit levou, nos dois modos.
- Nada mais mudou: mesmas partições, threads e pool de conexões.

Consequência: um lote que falha custa uma transação a mais, e uma mensagem inválida faz o lote
todo ser refeito uma a uma. O ganho medido está em `docs/desempenho.md`; ele depende do custo do
fsync e pode ser outro num SSD.
