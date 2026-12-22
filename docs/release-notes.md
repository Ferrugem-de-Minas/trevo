Trevo now writes, reaches many more databases and leaves whole queries to the database that can answer them.

**New**
- **INSERT, UPDATE and DELETE**, with values that come from any other database. Off by default: turn it on for each source with `writable = true`. Each statement is saved whole or not at all, except in ClickHouse, which has no transactions.
- **More sources**: MongoDB, Splunk, ServiceNow and any database with a JDBC driver, such as Oracle and SQL Server.
- **Joins, aggregations, ORDER BY and LIMIT run in the database** when everything is in the same one. In 0.1, a `count(*)` brought every row.
- `trevo init` writes the configuration for you, and `trevo encrypt` keeps passwords out of sight in it.
- Functions of other databases (`dateadd`, `iif`, `group_concat`…), functions to compare names with different spellings, and your own, written in SQL.
- `EXECUTE ON source …` sends a statement in the SQL of that database.
- An optional cache of results, and joins that use the disk when they don't fit in memory.
- In Java: batches, BLOB and CLOB, `TrevoDataSource` for connection pools, and sources that come and go while the connection is open.

**Fixed**
- Joins with ClickHouse by `UInt64` or `DateTime` columns failed.

Splunk and ServiceNow were tested against servers that imitate them, not against real ones: tell us how it goes.
MongoDB, Splunk and ServiceNow are only read.

The [README](https://github.com/Ferrugem-de-Minas/trevo#readme) explains each part.
