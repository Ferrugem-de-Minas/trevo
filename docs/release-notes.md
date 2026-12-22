Trevo now takes your own functions in Java, pieces of native SQL in the middle of a query, and results that go back.

**New**
- **Results that go back**: `previous`, `absolute`, `last` and the others, in statements created with `TYPE_SCROLL_INSENSITIVE`. The rows already read stay in the memory of your program.
- **Functions in Java**, for one row or for a group, such as a median. They run outside the engine, so one that crashes doesn't take it down.
- **`np('table', 'expression')`** uses an expression in the SQL of the database itself anywhere in a query.
- **`EXPLAIN` estimates** how many rows come out of each step. PostgreSQL, MySQL and ClickHouse say what they expect; the rest is a rough guess.
- **Db2 and Cassandra** are now tested. Cassandra is only read, except through `EXECUTE ON`, and receives only equalities.

**Fixed**
- A large join could fail with "resources exhausted" when an aggregation needed the last bytes of the memory.
- `isBeforeFirst` was true for the empty lists of tables and columns.

The [README](https://github.com/Ferrugem-de-Minas/trevo#readme) explains each part.
