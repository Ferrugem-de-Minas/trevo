**If you compare or join decimals, update**: some of these comparisons lost rows without an error. This and the other problems came up when thousands of random queries, over up to five databases at the same time, were run both in Trevo and in PostgreSQL.

**Fixed: wrong results**
- **A large decimal compared with a number**, as in `where total = 999999999.999`, could find nothing.
- **A decimal joined or compared with a floating point number**, as when an amount in SQLite meets one in PostgreSQL. Rows were missing from joins, UNION, INTERSECT and EXCEPT when the amounts were large.
- **The average and the division of `numeric`** are rounded, instead of cut at the last decimal place: 0.8916667 and not 0.8916666.

**Fixed: queries that were refused**
- **The same column or function twice**, as in `select count(*), count(*)` or `select a.id, a.id`, also in a UNION and in a subquery.
- **`coalesce(day, '2024-01-01')`**: a date or a time with a text.
- **`exists` and `in (select …)` in the ON of a join**, or inside `count(case when …)`. In a LEFT, RIGHT or FULL JOIN, the subquery can use the columns of one side only.
- **`x in (select s.k … where s.k < …)`**, where the column of the subquery is also in its condition.
- **A join with ClickHouse** failed with "Convert overflow" when a key was too large for its column.
- **`abs`** of the smallest integer failed in the database, even in a row that the query didn't use.

The [README](https://github.com/Ferrugem-de-Minas/trevo#readme) explains each part.
