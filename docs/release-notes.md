Trevo now has a window of its own, reads spreadsheets, text files and ODBC, and leaves much more of the work to each database.

**New**
- **A window**: double-click the JAR to add databases, write queries, see the plan and export the result. It creates a sample to start with.
- **Files as tables**: CSV and other delimited text, Excel (`xlsx`, `xlsm`, `xlsb`, `xls`) and OpenDocument.
- **ODBC**: any database with a driver installed in the system. Tested with PostgreSQL and SQLite.
- **Functions and arithmetic run in the database** when they give the same there. A function that only the database has, such as `to_char`, runs in it, and yours can have the SQL of each database.
- **Queries built in Java** with `table`, `join`, `where`, `groupBy`…, and **`putTable`**, which joins the rows of any ResultSet with your databases.
- **The plan and the progress of a query** as Java objects.
- **`run_at_source` for one statement**, a configuration read from an `https://` address, and `tables_file`, which keeps the tables so that connections open faster.
- **SQuirreL SQL Client**: the same JAR, in the folder `plugins`, is also the plugin.
- **Sybase ASE, Access and a real Splunk** are now in the tests.

**Fixed**
- With a real Splunk, the fields of the events were missing and a query that asked for `_time` failed.
- Some forms of `position` and `trim` gave a wrong result without an error. **If you use them, update.**
- More SQL from other databases that was refused now runs.
- When the engine stops, the error says why.

The [README](https://github.com/Ferrugem-de-Minas/trevo#readme) explains each part.
