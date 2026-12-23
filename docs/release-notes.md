**Joins that need a big PostgreSQL table are more than twice as fast.** Joining 1 million orders with 100,000 customers of a MySQL went from 0.5 to 0.2 seconds, with everything in one computer.

**Faster**
- **PostgreSQL sends the rows in its binary format**, with less work for both sides. A server that doesn't copy rows is read as before.
- **Big tables are read in parts, through up to 4 connections**, when a join, a group or a sort needs all their rows. All the parts see the same moment of the table, even while others change it. It needs PostgreSQL 14 or newer and a table with more than 100,000 rows.
- Trevo first asks PostgreSQL how it would read the table. If an index finds the few rows that matter, nothing changes. A plain `select` still uses one connection, and gives the rows in the same order as before.
- If the server has no room for more connections, one reads everything.
- **Decimal numbers of any database** are converted without going through other texts.

**Fixed**
- **A filter that computes something**, as `where a.x * 2 > 10`, could fail with an overflow over rows that the join leaves out. This was already in 0.4.5, but not in its notes.

**Tests**: new ones compare a table read in parts with the same table read at once, move values between its rows during the reading, take away the connections, and stop queries in the middle.

The [README](https://github.com/Ferrugem-de-Minas/trevo#readme) explains each part.
