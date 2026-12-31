# ADR-0001: Requisições simultâneas com a mesma chave

Status: aceito · Data: 2026-12-31

## Contexto

Uma loja pode reenviar `POST /payments` com o mesmo `Idempotency-Key` por timeout,
retry automático ou clique duplo. Às vezes a segunda requisição chega enquanto a primeira
ainda está em andamento. Precisamos de três garantias: a chave gera no máximo um pagamento;
a resposta repetida é idêntica à original; uma falha não deixa nada pela metade.

No PostgreSQL (READ COMMITTED), um `INSERT` que bate num `UNIQUE` cuja linha conflitante
ainda não foi confirmada **espera** a transação dona da linha terminar. Se ela confirmar,
há conflito. Se der rollback, o `INSERT` segue como se a linha nunca tivesse existido.

## Opções consideradas

1. **Tudo numa transação, com o UNIQUE como trava (escolhida).** A primeira requisição reserva
   a chave com `INSERT`, cria o pagamento, avalia o risco, grava os eventos e salva a resposta,
   tudo antes do `COMMIT`. As concorrentes esperam no `INSERT` da chave.
2. **Reservar a chave numa transação separada, com estado "em andamento".** A espera é curta e
   a concorrente recebe 409 na hora. Descartada: se o processo cair entre a reserva e a
   conclusão, a chave fica presa em "em andamento" e exige um job de limpeza com prazo. Esse
   prazo é exatamente o problema difícil.
3. **Gravar a chave só no fim e tratar a violação de UNIQUE.** Descartada: as concorrentes
   fazem todo o trabalho (pagamento, risco) para depois desfazer.
4. **`pg_advisory_xact_lock(hash da chave)`.** Funciona, mas a unicidade passaria a depender
   de todo código lembrar de pegar o lock. O UNIQUE é garantido pelo banco, mesmo em código
   que esqueça.

## Decisão

- Uma única transação, com `lock_timeout` de 2s válido só para ela (`set_config('lock_timeout',
  '2000ms', true)`, equivalente a `SET LOCAL`):
  `INSERT INTO idempotency_keys ... ON CONFLICT DO NOTHING`, pagamento `PENDING`, evento,
  risco, transição com `WHERE status = 'PENDING'`, evento, resposta salva e `COMMIT`.
- Se o `INSERT` não inserir linha (a outra transação confirmou): lê a linha confirmada e
  compara o hash do corpo. Se o hash for igual, devolve a resposta salva (mesmo status e
  mesmo corpo) com `Idempotent-Replayed: true`. Se for diferente, **422**.
- Se a outra transação der rollback: o `INSERT` entra e esta requisição processa normalmente.
- Se a espera passar de 2s (`55P03 lock_not_available`): **409** com `Retry-After`, e nada
  é gravado.
- `idempotency_keys` não tem coluna de estado. Uma linha só fica visível para outras
  transações depois do `COMMIT`, e aí já tem a resposta.

## Consequências

- Cada requisição concorrente segura uma conexão do pool enquanto espera. Com o pool padrão
  (10 conexões), uma rajada na mesma chave enfileira as demais requisições no pool.
- O `lock_timeout` só começa a contar depois que a requisição já tem uma conexão: ele é
  definido no primeiro comando da transação. A espera **por uma conexão livre** é limitada pelo
  `connectionTimeout` do HikariCP (padrão de 30s, sem ajuste no projeto), não pelos 2s. Por isso
  o tempo total de espera pode passar de 2s. E quando o pool se esgota, a requisição não recebe
  409: a falha ao obter conexão não tem tratamento específico e cai no erro genérico (500).
- O limite de 2s fica entre a experiência da loja e a ocupação do pool. Se a transação passar
  a chamar algo lento (o risco remoto da fase 2, por exemplo), este ADR precisa ser revisto.
- As colunas de resposta aceitam `NULL` no esquema, porque são preenchidas no fim da mesma
  transação. Um `NULL` confirmado indica bug e vira erro 500, não uma resposta vazia.
- Não há expiração de chaves na fase 1. A tabela cresce, e a limpeza fica para depois.
