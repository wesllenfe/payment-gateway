# ADR-0003: Chave de API aleatória guardada como SHA-256

Status: aceito · Data: 2026-12-31

## Contexto

Cada loja se autentica com uma chave de API, enviada em `Authorization: Bearer <chave>`.
Se o banco vazar, as chaves não podem ser usadas. A busca da loja acontece em toda
requisição, então precisa ser barata.

## Opções consideradas

1. **Guardar a chave em texto puro.** Descartada: um vazamento do banco ou de um backup
   entrega todas as chaves.
2. **bcrypt/Argon2, como em senhas.** São lentos de propósito e usam *salt* aleatório. Por
   causa do *salt*, não dá para buscar a loja pelo hash: seria preciso testar a chave contra
   cada linha, ou exigir também o id da loja. A lentidão protege senhas fracas, escolhidas
   por humanos, e não ajuda contra uma chave de 256 bits aleatórios.
3. **SHA-256 de uma chave longa e aleatória (escolhida).**

## Decisão

- A chave é `sk_` + 32 bytes de `SecureRandom` em Base64 URL-safe (43 caracteres).
- O banco guarda só `SHA-256(chave)` em `merchants.api_key_hash`, com `UNIQUE`. A loja é
  encontrada com `WHERE api_key_hash = :hash`.
- Chave ausente, desconhecida ou fora do formato `Bearer`: 401 em Problem Details, com
  `WWW-Authenticate: Bearer`. A resposta é a mesma nos três casos, para não revelar qual
  deles ocorreu.

## Consequências

- Com 256 bits de entropia, força bruta sobre o hash não é viável, mesmo com SHA-256 rápido.
- A chave só é conhecida no momento em que é gerada. Não há como "mostrar de novo", só como
  gerar outra.
- A comparação acontece no índice do banco, não em Java. Por isso não há comparação de
  strings vulnerável a *timing* na aplicação.
- A fase 1 não tem endpoint de criação de loja nem rotação de chave. As lojas de exemplo
  existem só no perfil local, com chaves de demonstração publicadas no README.
