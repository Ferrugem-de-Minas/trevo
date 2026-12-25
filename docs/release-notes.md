**Use your databases together from any program that talks to PostgreSQL**: Metabase, Grafana, Power BI, psql, Python, Go, Node and others that have no JDBC.

```sh
java -jar trevo-jdbc-0.6.0.jar postgres trevo.toml
```

It writes the address and the password to connect. Each source of your `trevo.toml` is a schema, so `select * from sales.orders join crm.customers …` works there too.

**New**
- **Trevo as a PostgreSQL server**, with parameters, transactions, cursors, cancelling and time limits. A `commit` across PostgreSQL, MySQL and MariaDB saves in all of them or in none, as in the JDBC driver.
- **Tables, columns and primary keys appear in the lists** of the programs that connect.
- Only this computer reaches it unless you choose another address. The password is always required, and TLS is available.

**Limits**: there is no `copy`, `listen`, arrays as parameters or foreign keys in the lists, and `rollback to savepoint` only works if nothing was changed after the savepoint.

**Tests**: the values of each type were compared with a real PostgreSQL, through psql, the PostgreSQL JDBC driver, psycopg, asyncpg and SQLAlchemy. The queries that DBeaver, Metabase, Grafana, pgAdmin and pgcli send to list the tables were tested too, but not those programs themselves.

Nothing changes in the JDBC driver. The [README](https://github.com/Ferrugem-de-Minas/trevo#without-jdbc-as-a-postgresql-server) explains each part.
