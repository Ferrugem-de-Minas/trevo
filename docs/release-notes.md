**Change several databases together: all of them save, or none does.** `commit` and `rollback` now work, in one database or across PostgreSQL, MySQL and MariaDB.

```sql
begin;
update sales.orders set status = 'paid' where id = 10;
insert into crm.payments (order_id, amount) values (10, 250);
commit;
```

**New**
- **Several statements in one transaction**, in every database that has them. In JDBC, `setAutoCommit(false)`, `commit()` and `rollback()` work as in any driver. Your connection sees its own changes, and a statement that fails is undone alone.
- **One transaction across databases**, between PostgreSQL, MySQL 5.7.7 and MariaDB 10.5, or newer. PostgreSQL needs `max_prepared_transactions`, which comes turned off. A source that can't take part is refused before anything is saved.
- **A crash in the middle of a `commit` doesn't leave half of it.** The next Trevo that opens the same sources ends it, and `trevo recover config.toml` does it right away.

**Changed**
- **With autocommit off, a change is only saved by `commit()`.** Before, each statement was saved as soon as it ran, even then. A program that turns autocommit off and never says `commit()` now loses its changes, as with any other driver.
- `rollback()` undoes the changes, instead of being an error.
- With autocommit off, `execute on` only takes changes to rows. For `create table` and others, turn it on.

**Tests**: new ones kill the program at different moments of a `commit` over three databases, open Trevo again and compare what each one saved.

The [README](https://github.com/Ferrugem-de-Minas/trevo#transactions) explains each part.
