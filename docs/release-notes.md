**Update if you use `java.sql.Timestamp` with columns that have a time zone, join UUIDs of SQL Server, or write dates to ClickHouse**: these could give or store something else without an error.

**Fixed: wrong results**
- **A `java.sql.Timestamp` given to `?`, with a column that has a time zone**: `where created_at = ?` found nothing, and an INSERT or UPDATE could store a moment some hours away, unless your program runs in UTC. If you wrote to such columns this way, check those rows.
- **UUIDs of SQL Server** came in uppercase, so a join with another database found nothing. They now come in lowercase, as in the other databases.
- **Dates before 1900 or after 2299 in ClickHouse**, which it changes to the closest one that it knows. Writing one is now an error, and a filter with one no longer loses rows.
- **`day + interval '12 hours'`** lost the hours.
- **`avg(price) over (…)`** of `numeric` was cut at the last decimal place, and is now rounded.
- **`cast(x as timestamptz)`** lost the time zone.
- **An UPDATE that sets a column to itself** said that it changed 0 rows.

**Fixed: failures**
- **A long list of keys sent to MongoDB** and other sources of documents could stop the query with an internal error.
- **A join larger than the memory** sometimes failed with "Resources exhausted" instead of going to the disk.

**Fixed: what was refused**
- **`?` inside `sum`, `coalesce` and other functions**, a NULL in a parameter, and `setTimestamp` with a `Calendar`.
- **Writing to `DateTime` and `Date` columns of ClickHouse**, and binary values to Db2.
- **A boolean written into a number with one digit**, such as the `number(1)` of Oracle, where it is now 1 or 0.
- **A column next to its own cast**, as in `select a.day, cast(a.day as date)`, or `max(day)` with `max(cast(day as timestamp))`.
- **Two `string_agg` with different orders** in the same SELECT, and the function `variance`.
- **`case when a.total >= b.id then a.total else 0 end`** in a subquery with DISTINCT or GROUP BY.
- **`exists` and `in (select …)` inside a window function**.
- **A ClickHouse decimal compared with a column** that has larger numbers.
- **Dates far away**, such as `timestamp '9999-12-31 00:00:00'`.

Every change to Trevo is now tested with new random queries and changes, over PostgreSQL, MySQL, MariaDB, ClickHouse, SQLite, MongoDB, CSV files, Oracle, SQL Server, Db2 and Sybase. PostgreSQL says what each result has to be.

The [README](https://github.com/Ferrugem-de-Minas/trevo#readme) explains each part.
