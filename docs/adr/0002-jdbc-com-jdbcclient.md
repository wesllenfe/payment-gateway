# ADR-0002: Acesso a dados com JdbcClient, sem JPA

Status: aceito · Data: 2026-12-31

## Contexto

O valor do projeto está nas garantias de banco: `INSERT ... ON CONFLICT DO NOTHING`, `SET
LOCAL lock_timeout`, `UPDATE ... WHERE status = 'PENDING'` com contagem de linhas, FK
adiada, `TEXT[]` e `JSON`. Cada uma precisa ser explicada linha a linha numa entrevista.

## Opções consideradas

1. **JPA/Hibernate.** Mapeamento automático e menos código repetitivo. Mas o momento do SQL
   fica a cargo do *flush*, e um `save()` pode virar `INSERT` ou `UPDATE` conforme o estado
   da entidade. `ON CONFLICT` e o `UPDATE` condicional exigiriam consultas nativas de
   qualquer jeito. Há ainda a armadilha do *dirty checking*: mudar um campo da entidade grava
   no banco sem chamada explícita.
2. **Spring Data JDBC.** Mais simples que JPA, mas ainda decide sozinho entre `INSERT` e
   `UPDATE` e esconde o SQL das partes que mais importam.
3. **`JdbcClient` (Spring 6.1+) (escolhida).** O SQL escrito à mão fica visível no
   repositório, com parâmetros nomeados e mapeamento de linha explícito.

## Decisão

Usar `JdbcClient` com SQL explícito em repositórios pequenos. A transação é declarada com
`@Transactional` no serviço. O Flyway é dono do esquema.

## Consequências

- Mais código de mapeamento (`RowMapper`), escrito à mão e testado contra PostgreSQL real.
- Nenhuma escrita acontece "por acaso": cada `UPDATE` está no código e a contagem de linhas
  é conferida.
- Sem cache de primeiro nível e sem *lazy loading*: cada consulta vai ao banco, o que é
  previsível e suficiente para o volume da fase 1.
- Trocar de banco exigiria revisar o SQL específico do PostgreSQL. Isso é aceito: o projeto
  é sobre PostgreSQL.
