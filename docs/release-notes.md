**Update if you add or multiply large whole numbers across databases**: a result that doesn't fit in a `bigint` came out as a wrong number.

**Fixed: wrong results**
- **`+`, `-`, `*` and `sum()` past the largest `bigint` or `int`**, when Trevo computes them: the result started again from the smallest number, and an INSERT or an UPDATE could save it. It is now an error, as in the databases. Use `cast(x as decimal(38, 0))` when you need more.
- **Windows with `range … following` or `preceding`** next to the largest `bigint` counted the NULLs too.

**New: writing**
- **`insert … on conflict`** (`do nothing` and `do update set … where …`) in every database that has transactions, with the same SQL: PostgreSQL, MySQL, MariaDB, SQLite, Oracle, SQL Server, Db2, Sybase and others over JDBC. `on duplicate key update` works too. The conflict is that of the primary key.
- **`returning`** after INSERT, UPDATE and DELETE, with any expression over the columns of the table. In JDBC, `executeQuery` gives the rows. If the list has an error, nothing is saved.

**New: JSON and lists**
- **The operators of PostgreSQL over the JSON of any database**: `->`, `->>`, `#>`, `#>>`, `@>`, `<@`, `?`, `?|` and `?&`. In a `PreparedStatement`, `??` is the operator `?`.
- **Lists that arrive as text**, as those of PostgreSQL, ClickHouse and JSON columns: `x = any(list)`, `x > all(list)`, `list[1]`, `@>`, `<@`, `&&`, `cardinality`, `array_length` and `unnest`.

**Faster**
- **`in (select …)` inside an aggregation or a join condition**, when the subquery repeats the same few values many times.

**Tests**: all of this is in the random queries and changes, compared with PostgreSQL. New ones change the same rows from several connections at once, and cut the network in the middle of a change: it is saved whole or not at all. Oracle, SQL Server, Db2 and Sybase now run more than twice as many random queries, also over large tables.

The [README](https://github.com/Ferrugem-de-Minas/trevo#readme) explains each part.
