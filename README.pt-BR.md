# Trevo

[English](README.md) | **Português**

Uma consulta SQL em vários bancos ao mesmo tempo: PostgreSQL, MySQL/MariaDB, ClickHouse e SQLite.
O Trevo é um driver JDBC, então funciona no DBeaver e em outros programas que aceitam drivers JDBC. O motor é escrito em Rust.

```sql
select c.nome, count(*) as visitas, sum(p.total) as gasto
from crm.clientes c                                 -- MySQL
join vendas.pedidos p on p.cliente_id = c.id        -- PostgreSQL
join eventos.acessos a on a.cliente_id = c.id       -- ClickHouse
where c.vip = 1
group by c.nome
```

O nome vem do trevo rodoviário: o lugar onde as estradas se cruzam.

> **O Trevo só lê.** Ele abre transações somente leitura e recusa INSERT, UPDATE, DELETE e DDL.
> Também é novo: confira números importantes na origem antes de confiar neles.

## Usar no DBeaver

1. Baixe o `trevo-jdbc-….jar` da [última versão](https://github.com/Ferrugem-de-Minas/trevo/releases/latest).
   Ele traz o motor para Linux e macOS (x86_64 e arm64) e para Windows (x86_64).
2. Escreva um `trevo.toml` com os seus bancos:

   ```toml
   [sources]
   vendas  = "postgres://ana:${SENHA_VENDAS}@db.example.com/vendas"
   crm     = "mysql://ana:${SENHA_CRM}@crm.example.com/crm"
   eventos = "clickhouse://ana:${SENHA_EVENTOS}@ch.example.com/eventos"
   metas   = "sqlite:/home/ana/metas.sqlite"
   ```

   `${NOME}` é uma variável de ambiente, que o programa que carrega o driver precisa enxergar. Você também pode escrever a
   senha direto; nesse caso, deixe o arquivo legível só para você (`chmod 600 trevo.toml`).
3. Em **Banco de dados › Gerenciador de drivers › Novo**, preencha:
   - Nome do driver: `Trevo`
   - Nome da classe: `io.github.ferrugemdeminas.trevo.TrevoDriver`
   - Modelo de URL: `jdbc:trevo:{file}`
   - **Bibliotecas › Adicionar arquivo**: o JAR
4. Crie uma conexão com esse driver e escolha o seu `trevo.toml`.

Em Java, basta `DriverManager.getConnection("jdbc:trevo:/caminho/do/trevo.toml")`. Sem arquivo, use `jdbc:trevo:`
com uma propriedade por banco, como `source.vendas` = `postgres://…`.

## Nomes

- `fonte.tabela` usa o esquema padrão: `public` no PostgreSQL, o banco da URL no MySQL e no ClickHouse.
- `fonte.esquema.tabela` diz o nome completo.
- Nomes sem aspas viram minúsculas, como no PostgreSQL. Para os outros, escreva `"Itens do Pedido"`.

O SQL é o do [DataFusion](https://datafusion.apache.org/user-guide/sql/), parecido com o do PostgreSQL.

## Como ele fica rápido

O Trevo manda para cada banco o que dá e faz o resto:

- **Só as colunas** que a consulta usa.
- **Filtros** de números, datas e booleanos, e igualdade de texto. O Trevo filtra de novo, então uma collation diferente no
  banco não muda o resultado.
- **As chaves do join.** Ele lê primeiro a tabela menor e pede ao outro banco só as chaves que combinam, até 5.000.

Nos bancos de teste, juntar 4 clientes no MySQL com 1.000.000 de acessos no ClickHouse e 300.000 pedidos no PostgreSQL
leva 19 ms, contra 129 ms sem mandar as chaves. Estava tudo no mesmo computador; pela rede, a diferença cresce com
as linhas que deixam de viajar. O motor usou 22 MB de RAM ao conectar e 42 MB nessa consulta.

`explain analyze select …` mostra o SQL que cada banco recebeu.

**Agregações não são enviadas.** `select count(*) from vendas.pedidos` traz um valor por linha. Quando um banco sozinho
pode responder, deixe com ele:

```sql
select * from remote('vendas', 'select status, count(*) as n from pedidos group by status')
```

`remote()` recebe um SELECT no SQL daquele banco, e o resultado entra em joins como qualquer tabela.

## Bom saber

- Cada tabela é lida na sua própria transação, então uma consulta entre bancos não vê todos no mesmo instante.
- As tabelas e colunas são lidas ao abrir a conexão. Reconecte para ver as novas.
- Um join guarda o lado menor na memória. Acima de 1 GB a consulta falha em vez de esgotar o computador; mude com
  `memory_limit_mb = 4096` no começo do `trevo.toml`.
- Tipos sem equivalente (JSON, arrays, enums, intervalos…) chegam como texto.
- `numeric` sem precisão declarada é arredondado para 20 casas decimais. O `DateTime64` do ClickHouse mantém microssegundos.
- A data `0000-00-00` do MySQL chega como NULL.
- As datas do SQLite são o texto gravado no arquivo, e os decimais são ponto flutuante. Um valor que não combina com o tipo
  da coluna é um erro, não um zero.
- Um usuário do ClickHouse com `readonly = 1` não funciona, porque o Trevo manda configurações junto com a consulta. Use `readonly = 2`.
- PostgreSQL e MySQL usam TLS quando o servidor oferece. Para exigir e conferir o certificado, acrescente
  `?sslmode=verify-full` (PostgreSQL) ou `?ssl-mode=VERIFY_IDENTITY` (MySQL). No ClickHouse, use `https://usuario:senha@host:8443/banco`.
- Os parâmetros `?` são enviados como valores, nunca colados no SQL.
- O motor roda em um processo próprio, copiado do JAR para a pasta de cache do usuário (`~/.cache/trevo` no Linux).
  Se ele parar, o programa que usa o driver continua.

## Sem Java

```sh
cargo run --release -- query trevo.toml "select * from vendas.pedidos limit 5"
```

## Desenvolvimento

```sh
docker compose -f dev/docker-compose.yml up -d --wait
sqlite3 dev/metas.sqlite < dev/fixtures/sqlite.sql
TREVO_TEST_DATABASES=1 cargo test    # o motor
jdbc/test.sh                         # monta o JAR e testa por JDBC
```

| Onde | O quê |
| --- | --- |
| `src/sources/` | um conector por banco: lista tabelas, converte tipos, transmite linhas |
| `src/pushdown.rs` | quais filtros vão para o banco, e como são escritos |
| `src/table.rs` | tabelas remotas dentro do DataFusion, e o `remote()` |
| `src/protocol.rs`, `jdbc/src/…/Wire.java` | os dois lados da conversa entre o motor e o driver |
| `jdbc/src/` | o driver JDBC, sem dependências |

A regra mais importante: **mandar um filtro pode trazer linhas a mais, nunca a menos.** Um teste compara, para cada coluna,
valor e operador, o resultado com e sem o envio do filtro.

## Licença

[Apache-2.0](LICENSE). Joins, ordenações e agregações rodam no [Apache DataFusion](https://datafusion.apache.org).
O Trevo não tem relação com o DBeaver nem com o UnityJDBC, e não contém código deles.
