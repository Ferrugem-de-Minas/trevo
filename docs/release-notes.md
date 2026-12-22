First version: one SQL query across PostgreSQL, MySQL/MariaDB, ClickHouse and SQLite, from DBeaver or any program that accepts JDBC drivers.

- Joins, aggregations and any other SELECT over tables of different databases.
- Each database receives the columns, the filters and the keys of the joins, so that only the rows that matter travel.
- `remote('source', 'select ...')` runs a query in the database's own SQL.
- Read-only. Canceling a query also stops it in the servers.

The [README](https://github.com/Ferrugem-de-Minas/trevo#use-it-in-dbeaver) explains how to set it up in DBeaver.
