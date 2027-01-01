# ADR-0004: Risco num serviço separado, via Kafka

Status: aceito · Data: 2027-01-01

## Contexto

Na fase 1, o risco rodava dentro da transação do `POST /payments`. A fase 2 quer praticar o
que muda quando ele vira outro serviço: falhas parciais, mensagens repetidas, atraso e
reprocessamento. **Neste volume, um monólito bastaria.** A separação é uma escolha de
estudo, não uma necessidade de escala, e deve ser apresentada assim numa entrevista.

## Opções consideradas

1. **Manter o monólito.** É mais simples, tem uma transação só e nenhuma mensagem se perde.
   É a escolha certa para o volume atual.
2. **Chamada HTTP síncrona ao serviço de risco.** O `POST` passaria a depender da
   disponibilidade do outro serviço. Se o risco estiver fora do ar, o pagamento falha ou fica
   num estado incerto, já que a chamada pode ter sido processada sem resposta.
3. **Kafka (escolhida).** O `POST` só depende do PostgreSQL. O risco consome no ritmo dele,
   pode ficar fora do ar sem perder pedidos e pode ser reprocessado. A chave da mensagem (o ID
   do pagamento) mantém a ordem dos eventos de um mesmo pagamento numa partição.

## Decisão

- Dois módulos Maven, `payment-api` e `risk-service`, cada um com os próprios records de
  evento, sem biblioteca compartilhada. Um teste de contrato em cada módulo lê um JSON de
  exemplo do evento produzido pelo outro.
- Tópicos `payments.created.v1` (da API para o risco) e `risk.decisions.v1` (do risco para a
  API), com 3 partições, e os tópicos de erros `<tópico>.dlt`.
- JSON como texto, convertido explicitamente com `JsonMapper`, sem os headers de tipo do
  Spring Kafka.
- Kafka 4.4.0 em KRaft, com um nó, no Compose.

## Consequências

- O `POST` responde 201 com `PENDING`, e o resultado aparece no `GET`. A repetição da mesma
  chave devolve a resposta original (`PENDING`), mesmo depois da decisão.
- Pagamentos PENDING há mais de 5 minutos expiram. O prazo conta a partir da criação: uma queda
  do Kafka ou do risco maior que isso expira todos os pagamentos aceitos durante a queda,
  mesmo que o evento seja entregue depois.
- Passa a existir consistência eventual e uma nova classe de falhas (ver ADR-0005 e ADR-0006).
- Com um nó só, não há replicação: perder o disco do broker perde as mensagens não
  consumidas. É aceitável num ambiente local.
