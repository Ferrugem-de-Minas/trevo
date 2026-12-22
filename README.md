# Trevo

**English** | [Português](README.pt-BR.md)

One SQL query across several databases: PostgreSQL, MySQL/MariaDB, ClickHouse and SQLite.
Trevo is a JDBC driver, so it works in DBeaver and in other programs that accept JDBC drivers. The engine is written in Rust.

```sql
select c.name, count(*) as visits, sum(o.total) as spent
from crm.customers c                                -- MySQL
join sales.orders o on o.customer_id = c.id         -- PostgreSQL
join events.visits v on v.customer_id = c.id        -- ClickHouse
where c.vip = 1
group by c.name
```

A *trevo* is a cloverleaf: the place where roads cross.

> **Trevo only reads.** It opens read-only transactions and refuses INSERT, UPDATE, DELETE and DDL.
> It is also new: check important numbers against the source before you rely on them.

## Use it in DBeaver

1. Download `trevo-jdbc-….jar` from the [latest release](https://github.com/Ferrugem-de-Minas/trevo/releases/latest).
   It has the engine for Linux and macOS (x86_64 and arm64) and for Windows (x86_64).
2. Write a `trevo.toml` with your databases:

   ```toml
   [sources]
   sales  = "postgres://ana:${SALES_PASSWORD}@db.example.com/sales"
   crm    = "mysql://ana:${CRM_PASSWORD}@crm.example.com/crm"
   events = "clickhouse://ana:${EVENTS_PASSWORD}@ch.example.com/events"
   goals  = "sqlite:/home/ana/goals.sqlite"
   ```

   `${NAME}` is an environment variable, which the program that loads the driver must be able to see. You can also write the
   password directly; then keep the file readable only by you (`chmod 600 trevo.toml`).
3. In **Database › Driver Manager › New**, fill in:
   - Driver Name: `Trevo`
   - Class Name: `io.github.ferrugemdeminas.trevo.TrevoDriver`
   - URL Template: `jdbc:trevo:{file}`
   - **Libraries › Add File**: the JAR
4. Create a connection with this driver and choose your `trevo.toml`.

From Java, `DriverManager.getConnection("jdbc:trevo:/path/to/trevo.toml")` is enough. Without a file, use `jdbc:trevo:`
with one property per database, such as `source.sales` = `postgres://…`.

## Names

- `source.table` uses the default schema: `public` in PostgreSQL, the database of the URL in MySQL and ClickHouse.
- `source.schema.table` names it in full.
- Names without quotes become lowercase, as in PostgreSQL. For the others, write `"Order Items"`.

The SQL is the one of [DataFusion](https://datafusion.apache.org/user-guide/sql/), close to PostgreSQL's.

## How it stays fast

Trevo sends to each database what it can and does the rest itself:

- **Only the columns** the query uses.
- **Filters** on numbers, dates and booleans, and equality on text. Trevo filters again, so a different collation in the
  database doesn't change the result.
- **The keys of a join.** It reads the smaller table first and asks the other database only for the matching keys, up to 5,000.

With the test databases, joining 4 customers in MySQL with 1,000,000 visits in ClickHouse and 300,000 orders in PostgreSQL
takes 19 ms, against 129 ms without sending the keys. Everything was on the same computer; over a network the
difference grows with the rows that don't travel. The engine used 22 MB of RAM when it connected and 42 MB in that query.

`explain analyze select …` shows the SQL that each database received.

**Aggregations are not sent.** `select count(*) from sales.orders` brings one value per row. When a single database can answer, let it:

```sql
select * from remote('sales', 'select status, count(*) as n from orders group by status')
```

`remote()` takes a SELECT in the SQL of that database, and its result can be joined like any table.

## Good to know

- Each table is read in its own transaction, so a query across databases doesn't see all of them at the same instant.
- Tables and columns are read when the connection opens. Reconnect to see new ones.
- A join keeps its smaller side in memory. Above 1 GB the query fails instead of using up the computer; change it with
  `memory_limit_mb = 4096` at the top of `trevo.toml`.
- Types without an equivalent (JSON, arrays, enums, intervals…) arrive as text.
- `numeric` without a declared precision is rounded to 20 decimal places. ClickHouse's `DateTime64` keeps microseconds.
- MySQL's date `0000-00-00` arrives as NULL.
- SQLite dates are the text stored in the file, and its decimals are floating point. A value that doesn't match the type of
  its column is an error, not a zero.
- A ClickHouse user with `readonly = 1` doesn't work, because Trevo sends settings along with the query. Use `readonly = 2`.
- PostgreSQL and MySQL use TLS when the server offers it. To require it and check the certificate, add
  `?sslmode=verify-full` (PostgreSQL) or `?ssl-mode=VERIFY_IDENTITY` (MySQL). For ClickHouse, use `https://user:password@host:8443/database`.
- `?` parameters are sent as values, never pasted into the SQL.
- The engine runs in a process of its own, copied from the JAR to the user's cache folder (`~/.cache/trevo` on Linux).
  If it stops, the program that uses the driver goes on.

## Without Java

```sh
cargo run --release -- query trevo.toml "select * from sales.orders limit 5"
```

## Development

```sh
docker compose -f dev/docker-compose.yml up -d --wait
sqlite3 dev/metas.sqlite < dev/fixtures/sqlite.sql
TREVO_TEST_DATABASES=1 cargo test    # the engine
jdbc/test.sh                         # builds the JAR and tests it through JDBC
```

| Where | What |
| --- | --- |
| `src/sources/` | one connector per database: lists tables, converts types, streams rows |
| `src/pushdown.rs` | which filters go to the database, and how they are written |
| `src/table.rs` | remote tables inside DataFusion, and `remote()` |
| `src/protocol.rs`, `jdbc/src/…/Wire.java` | the two sides of the conversation between the engine and the driver |
| `jdbc/src/` | the JDBC driver, with no dependencies |

The rule that matters most: **sending a filter may bring extra rows, never fewer.** A test compares, for each column, value and
operator, the result with and without sending the filter.

## License

[Apache-2.0](LICENSE). Joins, sorts and aggregations run on [Apache DataFusion](https://datafusion.apache.org).
Trevo is not related to DBeaver or UnityJDBC and has no code from them.
