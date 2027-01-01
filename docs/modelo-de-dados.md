# Modelo de dados (fases 1 e 2)

Toda data é `TIMESTAMPTZ` em UTC, com precisão de microssegundos. O `Instant` do Java é
truncado para microssegundos antes de gravar, para o cursor de paginação bater exatamente
com o que está no banco.

## merchants
| Coluna | Tipo | Regra |
|---|---|---|
| `id` | `UUID` | PK, `gen_random_uuid()` |
| `name` | `TEXT` | obrigatório |
| `api_key_hash` | `BYTEA` | `UNIQUE`, 32 bytes (SHA-256), ver ADR-0003 |
| `created_at` | `TIMESTAMPTZ` | obrigatório |

## payments
| Coluna | Tipo | Regra |
|---|---|---|
| `id` | `UUID` | PK, gerado na aplicação antes da reserva da chave |
| `merchant_id` | `UUID` | FK `merchants` |
| `amount_in_cents` | `BIGINT` | `> 0` |
| `currency` | `TEXT` | `^[A-Z]{3}$` |
| `status` | `TEXT` | `PENDING`, `APPROVED`, `DECLINED` ou `EXPIRED` |
| `decline_reasons` | `TEXT[]` | vazio quando aprovado |
| `created_at`, `updated_at` | `TIMESTAMPTZ` | obrigatórios |

Índice `(merchant_id, created_at DESC, id DESC)`: atende a listagem por cursor de uma loja
sem ordenar em memória. O `id` desempata pagamentos criados no mesmo microssegundo.

Índice parcial `(created_at) WHERE status = 'PENDING'` (fase 2): atende o job de expiração e
só contém os pagamentos ainda pendentes.

## payment_events
| Coluna | Tipo | Regra |
|---|---|---|
| `id` | `BIGINT` identity | PK, dá a ordem dos eventos |
| `payment_id` | `UUID` | FK `payments` |
| `from_status` | `TEXT` | `NULL` no evento de criação |
| `to_status` | `TEXT` | obrigatório |
| `created_at` | `TIMESTAMPTZ` | obrigatório |

## idempotency_keys
| Coluna | Tipo | Regra |
|---|---|---|
| `merchant_id` | `UUID` | FK `merchants` |
| `idempotency_key` | `TEXT` | 1 a 255 caracteres |
| `request_hash` | `BYTEA` | SHA-256 do corpo canônico, 32 bytes |
| `payment_id` | `UUID` | FK `payments`, `DEFERRABLE INITIALLY DEFERRED` |
| `response_status` | `SMALLINT` | preenchido no fim da mesma transação |
| `response_body` | `JSON` | idem |
| `created_at` | `TIMESTAMPTZ` | obrigatório |

PK `(merchant_id, idempotency_key)`: é o `UNIQUE` que serializa as requisições concorrentes
(ADR-0001). A chave é única por loja, então duas lojas podem usar o mesmo valor.

- **FK adiada:** a chave é reservada antes do pagamento existir. O banco só confere
  `payment_id` no `COMMIT`.
- **`JSON`, não `JSONB`:** o `JSONB` reordena as chaves e descarta espaços. O `JSON`
  guarda o texto exato, e a resposta repetida sai byte a byte igual à original.
- **Sem coluna de estado:** ver ADR-0001. O `CHECK` exige `response_status` e
  `response_body` juntos, os dois nulos ou os dois preenchidos.

## outbox_events (fase 2)
| Coluna | Tipo | Regra |
|---|---|---|
| `position` | `BIGINT` identity | PK, ordem de publicação |
| `event_id` | `UUID` | `UNIQUE`, o `eventId` do evento |
| `aggregate_id` | `UUID` | ID do pagamento, usado como chave da mensagem |
| `topic` | `TEXT` | tópico de destino |
| `payload` | `JSON` | o evento exatamente como é publicado |
| `created_at` | `TIMESTAMPTZ` | obrigatório |
| `sent_at` | `TIMESTAMPTZ` | `NULL` até o broker confirmar |

Gravado na mesma transação do pagamento (ADR-0005). Índice parcial `(position) WHERE sent_at
IS NULL`: o job só percorre o que falta publicar. Não há limpeza nesta fase.

## processed_events (fase 2)
| Coluna | Tipo | Regra |
|---|---|---|
| `event_id` | `UUID` | PK, o `eventId` da decisão de risco |
| `payment_id` | `UUID` | FK `payments` |
| `outcome` | `TEXT` | `APPLIED` ou `IGNORED_NOT_PENDING` |
| `processed_at` | `TIMESTAMPTZ` | obrigatório |

Gravado na mesma transação da mudança de status (ADR-0006). Uma decisão repetida encontra o
`event_id` e é descartada. Uma decisão atrasada fica registrada como `IGNORED_NOT_PENDING`.
Não há limpeza nesta fase.

## Regras que o banco garante
- Uma chave por loja: PK de `idempotency_keys`.
- Estado final não muda: todo `UPDATE` de status usa `WHERE status = 'PENDING'`, e a
  aplicação exige exatamente uma linha afetada.
- Valor positivo, moeda em 3 letras e status válido: `CHECK`.
- Um evento de decisão é aplicado no máximo uma vez: PK de `processed_events`.
- Um evento do outbox existe só se o pagamento foi confirmado: mesma transação.
