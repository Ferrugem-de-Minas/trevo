**Update if you use `RIGHT` or `FULL JOIN … USING`, or `NATURAL JOIN`**: the columns that both sides share could come out empty.

**Fixed: wrong results**
- **`right join … using (id)`, `full join … using (id)` and `natural join`**: `id` was NULL in the rows that only the right side has. It now comes from the side that has the row, also in `select *`, in the same order of columns as in PostgreSQL.
- **An expression that repeats a subquery next to a similar one**, as `case when d <> (select min(d) …) then (select min(d) …) when d <> (select max(d) …) …`, could use the value of one for the other.

**New: what was refused**
- **A subquery that looks up a value for each row**, as `(select c.name from customers c where c.id = o.customer_id)`, without `max()` around it. More than one row is an error, as in other databases. `limit 1`, with or without an `order by`, and `distinct` work too.
- **Subqueries with conditions other than `=`**, such as the running total `(select sum(s.total) from sales s where s.day <= x.day)`.
- **`select id, (select id from …)`**, where two columns have the same name.
- **Several joins in a row with `using`**, which said that the column was ambiguous.
- **A time compared with `cast(moment as time)`**, in joins, `in`, `between`, `union` and others.
- **`>= any (select …)` and `all`** when the subquery uses the same column in its condition.
- **JDBC sources that send a warning or a count before the result**: the query failed. When there is no result at all, the error now says what the database said.

**Faster**
- **`x < any (select …)` and `> all (select …)`** compare with the smallest or the largest value, and not with every row.

The random tests now also cover times, enums, JSON and lists, subqueries as values, `any` and `all`, `using` and `natural`, and windows with `range` and `groups`. A new test cuts the network in the middle of a result: it is always an error, and never fewer rows.

The [README](https://github.com/Ferrugem-de-Minas/trevo#readme) explains each part.
