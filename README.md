# Trevo

**English** | [Português](README.pt-BR.md)

One SQL query across several databases: PostgreSQL, MySQL/MariaDB, ClickHouse, SQLite, MongoDB, Splunk, ServiceNow,
spreadsheets, text files and any other that has a JDBC or ODBC driver, such as Oracle and SQL Server.
Trevo is a JDBC driver, so it works in DBeaver and in other programs that accept JDBC drivers. For the others, it can be
[a PostgreSQL server](#without-jdbc-as-a-postgresql-server). The engine is written in Rust.

```sql
select c.name, count(*) as visits, sum(o.total) as spent
from crm.customers c                                -- MySQL
join sales.orders o on o.customer_id = c.id         -- PostgreSQL
join events.visits v on v.customer_id = c.id        -- ClickHouse
where c.vip = 1
group by c.name
```

A *trevo* is a cloverleaf: the place where roads cross.

> **Trevo only reads until you say otherwise.** A database accepts INSERT, UPDATE and DELETE only with `writable = true`.
> It is also new: check important numbers against the source before you rely on them.

## Try it now

Double-click `trevo-jdbc-….jar` from the [latest release](https://github.com/Ferrugem-de-Minas/trevo/releases/latest), or run
`java -jar trevo-jdbc-….jar`. A window opens where you add databases, write queries, see their plan and export the result. It
can also create a sample with three small sources, so you need no database to start. Java 11 or newer is enough.

## Use it in DBeaver

1. Download `trevo-jdbc-….jar` from the [latest release](https://github.com/Ferrugem-de-Minas/trevo/releases/latest).
   It has the engine inside; the release notes list the systems it runs on.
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

`trevo init trevo.toml` writes the file for you: it asks about each database, tries to connect and saves the password encrypted.

In **SQuirreL SQL Client** (5.2, with Java 17), copy the JAR to its `plugins` folder with the name `trevo.jar` and restart it. The driver
appears in the list, and the window of Trevo in the menu of the plugins.

From Java, `DriverManager.getConnection("jdbc:trevo:/path/to/trevo.toml")` is enough. Without a file, use `jdbc:trevo:`
with one property per database, such as `source.sales` = `postgres://…`. The file can also be at an address: `jdbc:trevo:https://…/trevo.toml`.

## Names

- `source.table` uses the default schema: `public` in PostgreSQL, the database of the URL in MySQL and ClickHouse.
- `source.schema.table` names it in full.
- Names without quotes become lowercase, as in PostgreSQL. For the others, write `"Order Items"`.

The SQL is the one of [DataFusion](https://datafusion.apache.org/user-guide/sql/), close to PostgreSQL's.

## How it stays fast

Trevo sends to each database what it can and does the rest itself:

- **Only the columns** the query uses.
- **Filters** on numbers, dates, booleans and text, with the functions and the arithmetic that give the same there. Trevo filters again, so a different collation in the
  database doesn't change the result.
- **The keys of a join.** It reads the smaller table first and asks the other database only for the matching keys, up to 5,000.

- **Whole queries.** When everything is in the same database, it does the joins, the aggregations, the ORDER BY and the
  LIMIT by itself, as long as that can't change the result.

`explain analyze select …` shows what each database received. `explain select …` estimates, without
running the query, how many rows come out of each step and how many Trevo handles until there. For that, each database counts what it would
send, for at most 5 seconds; for tables beyond 5 million rows, Trevo uses the statistics that the database keeps. `explain_seconds = 0`, at the
top of the file, turns the counting off. A condition that only Trevo can check, such as a `like '%x%'`, is still a guess. `run_at_source = false`, at the top of `trevo.toml`, takes
the joins and aggregations off the databases.

To change that for some statements only, use `set run_at_source = false`, or `setRunAtSource(false)` in a statement of Java.

To write a query in the SQL of the database itself, use `remote()`. Its result can be joined like any table:

```sql
select * from remote('sales', 'select status, count(*) as n from orders group by status')
```

For a single expression, use `np('table', 'expression')`, where the table is the name it has in the `from`. A third argument converts the type:

```sql
select o.id, np('o', 'details->>''color''') as color, np('o', 'age(created_at)', 'text')
from sales.orders o join crm.customers c on c.id = o.customer_id
where np('o', 'details ? ''color''')
```

With `cache_seconds = 60` at the top of the file, repeating a query within a minute gives the same result without asking the databases again.

### Compared with UnityJDBC

[UnityJDBC](https://www.unityjdbc.com) is a commercial driver with the same purpose. Time of each query in milliseconds, so less is better:

| Query | Trevo 0.4.6 | UnityJDBC 4.4 |
| --- | ---: | ---: |
| `in (select …)` over the other database | **23** | 668 |
| Join that needs 500 of the 100,000 customers | **27** | 385 |
| Join of 3 tables | **31** | 464 |
| The 50 largest orders, with the customer | **190** | 1,916 |
| Join of 1 million rows, grouped | **193** | 1,814 |
| Group in a single database | 68 | 68 |
| Join that gives 10 rows | 4.0 | **2.1** |
| One row by its key | 2.0 | **1.3** |
| Opening the connection | 500 to 1,200 | **about 130** |

For a program that makes thousands of tiny queries, or that opens a connection for each one, UnityJDBC is faster.

Measured by the author of Trevo in December 2026: 1 million orders in PostgreSQL 16, 100,000 customers and 300,000 tickets in MySQL 8.4, everything in one computer
(Ryzen 5 5600G, Java 17). Both drivers with their usual settings, and UnityJDBC in its trial version, with the statistics of the tables collected. Each number is the mean of two rounds, in opposite orders;
each round takes the median of 7 runs after 2 to warm up. Both gave the same rows. Over a network, or with other databases and data, the numbers change.

## Changing data

```toml
[sources]
goals = { url = "sqlite:/home/ana/goals.sqlite", writable = true }
```

```sql
insert into goals.summary (customer, total)
select c.name, sum(o.total) from crm.customers c join sales.orders o on o.customer_id = c.id group by c.name;

update goals.summary set total = 0 where customer in (select name from crm.customers where vip = 0);

insert into goals.summary (customer, total) values ('Ana', 10)
on conflict (customer) do update set total = summary.total + excluded.total returning customer, total;

execute on goals create index by_customer on summary (customer);
```

- **Each statement is a transaction** in the database that it changes: it is saved whole or not at all. To save several together,
  see [Transactions](#transactions).
- When the condition needs data from another database, Trevo changes the rows by primary key. If one of them
  changed in the meantime, the statement fails and nothing is saved.
- **`on conflict` and `returning` work in every database that has transactions**, also in those without them, such as Oracle and SQL
  Server. Trevo does them by primary key, so the table needs one, and `on conflict` accepts no other columns. `on duplicate key update`
  works too. If another connection inserts the same key at the same moment, the statement fails and nothing is saved: run it again.
- `returning` gives columns of the table that changes, and not those of `update … from`. When the database chooses the key of a new row,
  it works in PostgreSQL, MySQL, MariaDB, SQLite, SQL Server and Db2. In JDBC, use `executeQuery` or `execute`.
- `execute on source …` sends the statement as it is, in the SQL of that database.
- ClickHouse has no transactions: an INSERT that fails halfway leaves what was already sent. UPDATE and DELETE need a
  condition that ClickHouse can check by itself.
- MongoDB, Splunk and ServiceNow are only read.

## Transactions

```sql
begin;
update sales.orders set status = 'paid' where id = 10;
insert into crm.payments (order_id, amount) values (10, 250);
commit;
```

Both databases save, or neither does. In JDBC, use `setAutoCommit(false)`, `commit()` and `rollback()` as with any driver.

- **In one database**, it works in every one that has transactions. Your connection sees what it changed, and the others only after the
  `commit`. A statement that fails is undone alone, and the transaction goes on; if the database can't do that, only `rollback` is left.
- **Across databases**, it works between PostgreSQL, MySQL (5.7.7 or newer) and MariaDB (10.5 or newer). A source that can't take part is
  refused when you try to change it, before anything is saved.
- **PostgreSQL comes with this turned off.** Its administrator has to set `max_prepared_transactions` to the number of connections, such as
  100, and restart it. A transaction in a single database doesn't need it.
- **If the program or the computer stops in the middle of a `commit`**, the next Trevo that opens the same sources ends it, always with the
  same result in all of them. Until then the changed rows stay locked, so after a crash you can run `trevo recover config.toml`. It has to be
  the same user of the same computer, with the sources still `writable`: what is pending is kept in the folder `transactions`, next to
  the key of the passwords, or in the one of `TREVO_TRANSACTIONS`. It has no passwords.
- While the databases save, another connection may see the change in one of them an instant before the other.
- Inside a transaction, what you read from a source that you changed waits in the memory, up to 512 MB for each table, and
  `execute on` only takes changes to rows: many databases save everything before a `create table`. ClickHouse is refused, because it
  can't undo.

## Other sources

```toml
[sources.legacy]
url = "jdbc:oracle:thin:@db.example.com:1521/ERP"
driver = "/home/ana/drivers/ojdbc11.jar"
user = "ana"
password = "enc:…"
include = ["ERP.*"]

[sources]
shop    = "mongodb://ana:${SHOP_PASSWORD}@mongo.example.com/shop?authSource=admin"
logs    = "splunk://ana:${LOGS_PASSWORD}@splunk.example.com:8089/?earliest=-7d"
tickets = "servicenow://ana:${TICKETS_PASSWORD}@acme.service-now.com/?tables=incident,problem"
```

- **Files**: `file:/home/ana/goals.csv`, a spreadsheet (`xlsx`, `xlsm`, `xlsb`, `xls`, `ods`), whose sheets are the tables, or a folder. They are only read.
  An empty cell is NULL. Options: `header=false`, `delimiter=;`, `encoding=windows-1252`, `decimal=comma` and `types=text`, which reads everything as text.
- **ODBC**: `odbc:Driver={PostgreSQL Unicode};Server=db.example.com;Database=sales`, or `odbc:DSN=sales`. The driver has to be installed in the system.
  The tests cover PostgreSQL and SQLite.
- **Access**: use [UCanAccess](https://github.com/spannm/ucanaccess), the JAR that ends in `-uber.jar`, with `jdbc:ucanaccess:///home/ana/shop.accdb`.
- **Sybase ASE**: use [jTDS](https://jtds.sourceforge.net), with `jdbc:jtds:sybase://host:5000/database`.
- **JDBC**: the driver runs in a Java process of its own. The tests cover Oracle, SQL Server, Db2, Sybase, Access, Cassandra, H2, HSQLDB and Derby. Other
  databases receive only the simplest SQL, and Trevo does the rest.
- **Cassandra**: use the [JDBC wrapper](https://github.com/ing-bank/cassandra-jdbc-wrapper/releases) whose name ends in `-bundle.jar`.
  Cassandra receives only equalities, and Trevo does the rest, so other conditions read the whole table. Change it with `execute on`.
- **MongoDB**: the columns come from the first 200 documents. `address.city` becomes `address_city`, and an array of
  documents becomes a table: `orders_items`, with `parent_id` and `position`. A later document with another type in the
  field is an error, not a wrong value. `remote()` takes `{"aggregate": "orders", "pipeline": […]}`.
- **Splunk**: each index is a table, with the fields of its latest events. Conditions on `_time` become the interval of
  the search. `remote()` takes a search in SPL. `verify=false` accepts a certificate that the server made itself.
- **ServiceNow**: without `tables=`, only the most common ones appear. `remote()` takes `incident?active=true^priority=1`.
- ServiceNow was tested against a server that imitates it, not against a real one. If something doesn't work,
  [open an issue](https://github.com/Ferrugem-de-Minas/trevo/issues).

## Configuration

| Option of a source | What it does |
| --- | --- |
| `url` | the address; `name = "url"` alone is the short form |
| `user`, `password` | when they are not in the URL |
| `writable` | `true` allows changes |
| `include`, `exclude` | which tables appear, such as `["public.*", "tmp_*"]` |
| `driver`, `class`, `properties` | the JAR, the class and the properties of a JDBC driver |

A password can be encrypted with `trevo encrypt`, which prints a text that starts with `enc:`. The key is in
`~/.config/trevo/key` (`%APPDATA%\trevo\key` on Windows), or comes from a phrase in `TREVO_KEY`, which is how the same file
works on another computer. This protects a file that leaks, not a computer that was broken into.

Functions of other databases also work, such as `year`, `dateadd`, `iif`, `ifnull`, `len`, `charindex` and `group_concat`. One that
only the database has, such as `to_char` or `soundex`, runs there. To find the same
person with two spellings, there are `match_text(a, b)`, `match_number(a, b, tolerance)`, `match_date(a, b, seconds)` and `similarity(a, b)`. You
can write your own in SQL:

```toml
[functions]
margin = "($1 - $2) / $1"
```

A function can have the SQL of each kind of database, or of one source, and an optional `sql` for everywhere else:

```toml
[functions]
code = { sql = "lpad($1, 8, '0')", at = { postgres = "to_char($1, 'FM00000000')", crm = "lpad($1, 8, '0')" } }
```

Or in Java, for one row (`RowFunction`) or for a group (`AggregateFunction`), compiled with the JAR of Trevo in the classpath:

```java
public class Median implements AggregateFunction {
    private final List<BigDecimal> values = new ArrayList<>();
    public void add(Object value) { if (value != null) values.add((BigDecimal) value); }
    public Object result() { values.sort(null); return values.isEmpty() ? null : values.get(values.size() / 2); }
}
```

```toml
[functions]
median = { class = "Median", jar = "/home/ana/functions.jar", returns = "decimal(12, 2)", aggregate = true }
```

`returns` is the type of the result. The function must always give the same result for the same values.

## From Java

```java
var source = new TrevoDataSource();      // also a ConnectionPoolDataSource
source.setFile("/path/to/trevo.toml");
try (var connection = source.getConnection()) {
    var trevo = connection.unwrap(TrevoConnection.class);
    trevo.putSource("extra", "sqlite:/tmp/extra.sqlite");   // only in this connection
    trevo.refresh("sales");                                 // reads the tables again
}
```

A query can also be built in Java, one step at a time, and joined with what your program already has:

```java
trevo.putTable("chosen", anyResultSet);                  // the rows of any other driver, only in this connection
var spent = trevo.table("sales.orders").as("o")
    .join(trevo.table("chosen").as("c"), "c.id = o.customer_id")
    .where("o.total > ?", 100)
    .groupBy("c.name")
    .select("c.name", "sum(o.total) as total");
for (Step step : spent.plan()) System.out.println(step); // what it would do, without running it
ResultSet rows = spent.execute();
```

Without a file, the options are properties: `source.sales` = `postgres://…`, `source.sales.writable` = `true`, `cache_seconds` = `60`.

A result that goes back (`TYPE_SCROLL_INSENSITIVE`) keeps the rows it has read in the memory of your program.

## Without JDBC: as a PostgreSQL server

Programs that have no JDBC, such as Metabase, Grafana, Power BI, psql and anything in Python, Go or Node, can use Trevo as if it were one PostgreSQL:

```sh
java -jar trevo-jdbc-….jar postgres trevo.toml
# Trevo is a PostgreSQL at 127.0.0.1:5433. To connect: psql postgres://trevo:1d9f…@127.0.0.1:5433/trevo
```

Each source is a schema: `select * from sales.orders`. The ones that aren't in the default schema of their database are in
`"source.schema"`, such as `"sales.archive".orders`. Tables, columns and primary keys appear in the lists of those programs.

| Variable | What |
| --- | --- |
| `TREVO_PASSWORD` | the password; without it, a new one is written on the screen every time |
| `TREVO_USER` | the only user, `trevo` when it isn't there |
| `TREVO_TLS_CERT`, `TREVO_TLS_KEY` | files in PEM, to accept encrypted connections |

- **Whoever connects can do what your `trevo.toml` can**, including changes in the sources with `writable = true`. Only this computer reaches
  the address, unless you choose another one: `postgres trevo.toml 0.0.0.0:5433`. Then set a password and TLS.
- **Transactions** are the ones [above](#transactions), with `begin`, `commit` and `rollback`. As in PostgreSQL, after an error only `rollback` is left.
  Several changes sent in one text without `begin` are saved together. `rollback to savepoint` works while nothing was changed after the savepoint; otherwise it is an error, and
  `rollback` undoes everything.
- **There is no** `copy`, `listen`, arrays as parameters, nor foreign keys in the lists. Cursors only go forward. A query can't have the
  catalog (`pg_catalog`, `information_schema`) and your tables at once.
- It takes up to 100 connections, each with its own `memory_limit_mb`. A new connection may take a minute to see a table created outside Trevo.

## Good to know

- Each table is read in its own transaction, except in a source that yours already changed, so a query across databases doesn't see all of them at the same instant.
- A connection to PostgreSQL, MySQL or MariaDB waits up to 30 seconds for the next query, at most 4 in each source, outside any
  transaction. Until then the database counts them as connected.
- A PostgreSQL table (14 or newer) with more than 100,000 rows, that a join, a group or a sort needs whole, is read in parts through up to
  4 connections, all seeing the same moment of it. If the server has no room for more, one reads everything.
- Tables and columns are read when the connection opens. Reconnect, or call `refresh`, to see new ones. With
  `tables_file = "/home/ana/.cache/tables.json"`, at the top of the file, they are kept there and the next connection opens without asking the databases.
- Trevo uses up to 1 GB of memory. A join that needs more goes to the disk, which is slower; change the limit with
  `memory_limit_mb = 4096` at the top of `trevo.toml`.
- Types without an equivalent (JSON, arrays, enums, intervals…) arrive as text. An enum is compared and sorted as text, not in the order of its declaration.
- The JSON operators of PostgreSQL work over those texts, from any database: `->`, `->>`, `#>`, `#>>`, `@>`, `<@`, `?`, `?|` and `?&`. So do
  those of lists: `x = any(list)`, `list[1]` (which gives text), `@>`, `<@`, `&&`, `cardinality(list)` and `unnest(list)`. Trevo computes them, so the rows come
  to it. In a JDBC `PreparedStatement`, write `??` for the operator `?`.
- An average or a division of `numeric` has 4 more decimal places than the values, rounded. `cast(2.7 as int)` gives 2; for 3, use `round`.
- A whole number that doesn't fit in the type of the result is an error, in `+`, `-`, `*` and `sum`: `cast(x as decimal(38, 0))` gives more room.
- `numeric` without a declared precision is rounded to 20 decimal places. ClickHouse's `DateTime64` keeps microseconds.
- MySQL's `TIME` goes to 838 hours, so it arrives as text. Its date `0000-00-00` arrives as NULL. ClickHouse keeps dates from 1900 to 2299 (its `Date` and `DateTime`, fewer), and writing another one is an error.
- Oracle keeps an empty text, and empty bytes, as NULL. A boolean written into a number with one digit, `number(1)`, is 1 or 0.
- A date plus whole days or months is a date, and plus some hours, a timestamp.
- SQLite dates are the text stored in the file, and its decimals are floating point. A value that doesn't match the type of
  its column is an error, not a zero.
- A ClickHouse user with `readonly = 1` doesn't work, because Trevo sends settings along with the query. Use `readonly = 2`.
- PostgreSQL and MySQL use TLS when the server offers it. To require it and check the certificate, add
  `?sslmode=verify-full` (PostgreSQL) or `?ssl-mode=VERIFY_IDENTITY` (MySQL). For ClickHouse, use `https://user:password@host:8443/database`.
- `?` parameters are sent as values, never pasted into the SQL.
- Dates with a time zone are compared by instant, even when each database keeps another zone. A `java.sql.Timestamp` given to `?` is
  that instant next to a column with a time zone, and the hour on the clock of your program next to one without.
- A text is compared with a number as a number: `'007' = 7`. When the text isn't one, it is an error; use `cast` to compare them as text.
- The engine runs in a process of its own, copied from the JAR to the user's cache folder (`~/.cache/trevo` on Linux).
  If it stops, the program that uses the driver goes on.

## Without Java

```sh
cargo install --git https://github.com/Ferrugem-de-Minas/trevo
trevo demo shop                        # a sample, in the folder shop
trevo query trevo.toml "select * from sales.orders limit 5"
trevo postgres trevo.toml              # as a PostgreSQL server
```

## Development

```sh
docker compose -f dev/docker-compose.yml up -d --wait
sqlite3 dev/metas.sqlite < dev/fixtures/sqlite.sql
TREVO_TEST_DATABASES=1 cargo test    # the engine
jdbc/test.sh                         # builds the JAR and tests it through JDBC, the window and SQuirreL
```

| Where | What |
| --- | --- |
| `src/domain/` | types, values and SQL dialects; knows nothing about networks or DataFusion's plans |
| `src/application/` | the engine: what goes to each database, writes, functions, cache |
| `src/infrastructure/` | the configuration, the encrypted passwords and one connector per kind of source |
| `src/interface/protocol.rs`, `jdbc/src/…/Wire.java` | the two sides of the conversation between the engine and the driver |
| `src/interface/postgres/` | the PostgreSQL server: its protocol, its types and its catalog |
| `vendor/` | two crates by other people, with fewer dependencies |
| `jdbc/src/` | the JDBC driver, with no dependencies |
| `jdbc/src/…/bridge/` | the Java process that runs the JDBC drivers of other databases and your functions |
| `jdbc/squirrel/` | the plugin of SQuirreL SQL Client |

`tests/jdbc.rs` needs the drivers that `dev/drivers.sh` downloads, and `tests/servers.rs` needs `dev/servers.yml`. The
[CI](.github/workflows/ci.yml) shows the variables of each.

The rule that matters most: **sending a filter may bring extra rows, never fewer.** A test compares, for each column, value and
operator, the result with and without sending the filter.

`tests/random.rs` writes queries and changes at random, over all the databases, and compares each result with the one of PostgreSQL
over a copy of the data. A push always runs the same ones; `gh workflow run ci` runs new ones over every database, without publishing.
A failure shows its seed: run it again with `TREVO_RANDOM_SEED=<seed>`, and `TREVO_RANDOM_QUERIES=1000` runs ten times as many.

## License

[Apache-2.0](LICENSE). Joins, sorts and aggregations run on [Apache DataFusion](https://datafusion.apache.org).
Trevo is not related to DBeaver or UnityJDBC and has no code from them.
