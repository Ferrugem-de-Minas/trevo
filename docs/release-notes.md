**If you use `java.sql.Timestamp` with columns that have a time zone, update**: until now the driver sent the hour on the clock without its zone.

**Fixed: wrong results**
- **A `java.sql.Timestamp` given to `?`, with a column that has a time zone**: `where created_at = ?` found nothing, and an INSERT or UPDATE could store a moment some hours away, unless your program runs in UTC. If you wrote to such columns this way, check those rows.
- **`cast(x as timestamptz)`** lost the time zone.
- **An UPDATE that sets a column to itself** said that it changed 0 rows.

**Fixed: failures**
- **A long list of keys sent to MongoDB** and other sources of documents could stop the query with an internal error.
- **A join larger than the memory** sometimes failed with "Resources exhausted" instead of going to the disk.

**Fixed: queries that were refused**
- **`?` inside `sum`, `coalesce` and other functions**, and a NULL in a parameter.
- **A column next to its own cast**, as in `select a.day, cast(a.day as date)`, or `max(day)` with `max(cast(day as timestamp))`.
- **`case when a.total >= b.id then a.total else 0 end`** in a subquery with DISTINCT or GROUP BY.
- **A ClickHouse decimal compared with a column** that has larger numbers.
- **Dates far away**, such as `timestamp '9999-12-31 00:00:00'`.

Every change to Trevo is now tested with new random queries and changes, over all the databases of its tests, and PostgreSQL says what each result has to be.

The [README](https://github.com/Ferrugem-de-Minas/trevo#readme) explains each part.
