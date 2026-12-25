package io.github.ferrugemdeminas.trevo;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.RowIdLifetime;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.TreeSet;
import java.util.regex.Pattern;

/** java.sql.DatabaseMetaData: a source is a catalog, and its schemas or databases are schemas. */
final class Metadata {
    private final Session session;

    Metadata(Session session) {
        this.session = session;
    }

    /** A JDBC pattern, where % is any text, _ any character and \ makes them ordinary. */
    static Pattern like(String pattern) {
        if (pattern == null) return Pattern.compile(".*", Pattern.DOTALL);
        StringBuilder out = new StringBuilder();
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '\\' && i + 1 < pattern.length()) out.append(Pattern.quote(String.valueOf(pattern.charAt(++i))));
            else if (c == '%') out.append(".*");
            else if (c == '_') out.append('.');
            else out.append(Pattern.quote(String.valueOf(c)));
        }
        return Pattern.compile(out.toString(), Pattern.DOTALL);
    }

    private interface Visitor {
        void visit(Catalog.Source source, Catalog.Table table);
    }

    private void tables(String catalog, String schema, String name, Visitor visitor) throws SQLException {
        Pattern schemas = like(schema), names = like(name);
        for (Catalog.Source source : session.metadata().sources) {
            if (catalog != null && !catalog.isEmpty() && !catalog.equals(source.name)) continue;
            for (Catalog.Table table : source.tables) {
                if (schemas.matcher(table.schema).matches() && names.matcher(table.name).matches()) visitor.visit(source, table);
            }
        }
    }

    private static Column[] columns(String... names) {
        // "#NAME" is a number.
        return Arrays.stream(names).map(n -> n.startsWith("#") ? Column.integer(n.substring(1)) : Column.text(n)).toArray(Column[]::new);
    }

    public ResultSet getCatalogs() throws SQLException {
        List<Object[]> rows = new ArrayList<>();
        for (Catalog.Source source : session.metadata().sources) rows.add(new Object[] {source.name});
        return Results.of(columns("TABLE_CAT"), rows);
    }

    public ResultSet getSchemas() throws SQLException {
        return getSchemas(null, null);
    }

    public ResultSet getSchemas(String catalog, String pattern) throws SQLException {
        List<Object[]> rows = new ArrayList<>();
        Pattern names = like(pattern);
        for (Catalog.Source source : session.metadata().sources) {
            if (catalog != null && !catalog.isEmpty() && !catalog.equals(source.name)) continue;
            TreeSet<String> schemas = new TreeSet<>();
            for (Catalog.Table table : source.tables) schemas.add(table.schema);
            for (String schema : schemas) if (names.matcher(schema).matches()) rows.add(new Object[] {schema, source.name});
        }
        return Results.of(columns("TABLE_SCHEM", "TABLE_CATALOG"), rows);
    }

    public ResultSet getTableTypes() {
        return Results.of(columns("TABLE_TYPE"), List.of(new Object[] {"TABLE"}, new Object[] {"VIEW"}));
    }

    public ResultSet getTables(String catalog, String schema, String name, String[] types) throws SQLException {
        List<Object[]> rows = new ArrayList<>();
        List<String> wanted = types == null ? null : Arrays.asList(types);
        tables(catalog, schema, name, (source, table) -> {
            String type = table.view ? "VIEW" : "TABLE";
            if (wanted != null && !wanted.contains(type)) return;
            rows.add(new Object[] {source.name, table.schema, table.name, type, null, null, null, null, null, null});
        });
        rows.sort(Comparator.comparing(r -> (String) r[3]));
        return Results.of(
                columns("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "TABLE_TYPE", "REMARKS", "TYPE_CAT", "TYPE_SCHEM", "TYPE_NAME",
                        "SELF_REFERENCING_COL_NAME", "REF_GENERATION"),
                rows);
    }

    public ResultSet getColumns(String catalog, String schema, String table, String name) throws SQLException {
        List<Object[]> rows = new ArrayList<>();
        Pattern names = like(name);
        tables(catalog, schema, table, (s, t) -> {
            for (int i = 0; i < t.fields.size(); i++) {
                Catalog.Field f = t.fields.get(i);
                if (!names.matcher(f.column.name).matches()) continue;
                int size = f.column.size();
                rows.add(new Object[] {
                    s.name, t.schema, t.name, f.column.name, f.column.sqlType(), f.nativeType, size, null, f.column.scale, 10,
                    f.nullable ? DatabaseMetaData.columnNullable : DatabaseMetaData.columnNoNulls, null, null, null, null, size, i + 1,
                    f.nullable ? "YES" : "NO", null, null, null, null, "NO", "NO"
                });
            }
        });
        return Results.of(
                columns("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "#DATA_TYPE", "TYPE_NAME", "#COLUMN_SIZE",
                        "#BUFFER_LENGTH", "#DECIMAL_DIGITS", "#NUM_PREC_RADIX", "#NULLABLE", "REMARKS", "COLUMN_DEF", "#SQL_DATA_TYPE",
                        "#SQL_DATETIME_SUB", "#CHAR_OCTET_LENGTH", "#ORDINAL_POSITION", "IS_NULLABLE", "SCOPE_CATALOG", "SCOPE_SCHEMA",
                        "SCOPE_TABLE", "#SOURCE_DATA_TYPE", "IS_AUTOINCREMENT", "IS_GENERATEDCOLUMN"),
                rows);
    }

    public ResultSet getPrimaryKeys(String catalog, String schema, String table) throws SQLException {
        List<Object[]> rows = new ArrayList<>();
        for (Catalog.Source source : session.metadata().sources) {
            if (catalog != null && !catalog.isEmpty() && !catalog.equals(source.name)) continue;
            for (Catalog.Table t : source.tables) {
                if (!t.name.equals(table) || (schema != null && !schema.isEmpty() && !schema.equals(t.schema))) continue;
                for (Catalog.Field f : t.fields) {
                    if (f.key > 0) rows.add(new Object[] {source.name, t.schema, t.name, f.column.name, f.key, "PRIMARY"});
                }
            }
        }
        rows.sort(Comparator.comparing(r -> (String) r[3]));
        return Results.of(columns("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "#KEY_SEQ", "PK_NAME"), rows);
    }

    public ResultSet getTypeInfo() {
        List<Object[]> rows = new ArrayList<>();
        for (int type = Column.BOOL; type <= Column.BINARY; type++) {
            Column c = new Column("", type, 76, 0);
            String quote = type >= Column.DATE && type <= Column.TEXT ? "'" : null;
            rows.add(new Object[] {
                c.typeName(), c.sqlType(), c.size(), quote, quote, null, DatabaseMetaData.typeNullable, type == Column.TEXT ? 1 : 0,
                DatabaseMetaData.typeSearchable, 0, 0, 0, c.typeName(), 0, type == Column.DECIMAL ? 20 : 0, null, null, 10
            });
        }
        rows.sort(Comparator.comparing(r -> (Integer) r[1]));
        return Results.of(
                columns("TYPE_NAME", "#DATA_TYPE", "#PRECISION", "LITERAL_PREFIX", "LITERAL_SUFFIX", "CREATE_PARAMS", "#NULLABLE",
                        "#CASE_SENSITIVE", "#SEARCHABLE", "#UNSIGNED_ATTRIBUTE", "#FIXED_PREC_SCALE", "#AUTO_INCREMENT",
                        "LOCAL_TYPE_NAME", "#MINIMUM_SCALE", "#MAXIMUM_SCALE", "#SQL_DATA_TYPE", "#SQL_DATETIME_SUB",
                        "#NUM_PREC_RADIX"),
                rows);
    }

    public Connection getConnection() { return session.shown; }
    public String getURL() { return session.url; }
    public boolean isReadOnly() throws SQLException { return !session.writable(); }
    public boolean supportsBatchUpdates() { return true; }
    public boolean supportsTransactions() { return true; }
    public boolean supportsDataManipulationTransactionsOnly() { return true; }
    public int getDefaultTransactionIsolation() { return Connection.TRANSACTION_READ_COMMITTED; }
    public boolean supportsTransactionIsolationLevel(int level) { return level == Connection.TRANSACTION_READ_COMMITTED; }
    public String getDatabaseProductName() { return "Trevo"; }
    public String getDatabaseProductVersion() { return TrevoDriver.VERSION; }
    public int getDatabaseMajorVersion() { return TrevoDriver.MAJOR; }
    public int getDatabaseMinorVersion() { return TrevoDriver.MINOR; }
    public String getDriverName() { return "Trevo JDBC"; }
    public String getDriverVersion() { return TrevoDriver.VERSION; }
    public int getDriverMajorVersion() { return TrevoDriver.MAJOR; }
    public int getDriverMinorVersion() { return TrevoDriver.MINOR; }
    public int getJDBCMajorVersion() { return 4; }
    public int getJDBCMinorVersion() { return 3; }
    public RowIdLifetime getRowIdLifetime() { return RowIdLifetime.ROWID_UNSUPPORTED; }
    public String getIdentifierQuoteString() { return "\""; }
    public String getSearchStringEscape() { return "\\"; }
    public String getCatalogSeparator() { return "."; }
    public String getCatalogTerm() { return "source"; }
    public String getSchemaTerm() { return "schema"; }
    public String getProcedureTerm() { return "procedure"; }
    public boolean isCatalogAtStart() { return true; }
    public boolean supportsCatalogsInDataManipulation() { return true; }
    public boolean supportsSchemasInDataManipulation() { return true; }
    public boolean storesLowerCaseIdentifiers() { return true; }
    public boolean supportsMixedCaseQuotedIdentifiers() { return true; }
    public boolean allTablesAreSelectable() { return true; }
    public boolean nullPlusNonNullIsNull() { return true; }
    public boolean supportsColumnAliasing() { return true; }
    public boolean supportsTableCorrelationNames() { return true; }
    public boolean supportsExpressionsInOrderBy() { return true; }
    public boolean supportsOrderByUnrelated() { return true; }
    public boolean supportsGroupBy() { return true; }
    public boolean supportsGroupByUnrelated() { return true; }
    public boolean supportsLikeEscapeClause() { return true; }
    public boolean supportsNonNullableColumns() { return true; }
    public boolean supportsMinimumSQLGrammar() { return true; }
    public boolean supportsANSI92EntryLevelSQL() { return true; }
    public boolean supportsOuterJoins() { return true; }
    public boolean supportsFullOuterJoins() { return true; }
    public boolean supportsLimitedOuterJoins() { return true; }
    public boolean supportsSubqueriesInComparisons() { return true; }
    public boolean supportsSubqueriesInExists() { return true; }
    public boolean supportsSubqueriesInIns() { return true; }
    public boolean supportsCorrelatedSubqueries() { return true; }
    public boolean supportsUnion() { return true; }
    public boolean supportsUnionAll() { return true; }
    public boolean supportsMultipleOpenResults() { return false; }
    public boolean supportsResultSetType(int type) { return type != ResultSet.TYPE_SCROLL_SENSITIVE; }
    public boolean supportsResultSetConcurrency(int type, int c) { return supportsResultSetType(type) && c == ResultSet.CONCUR_READ_ONLY; }
    public int getResultSetHoldability() { return ResultSet.HOLD_CURSORS_OVER_COMMIT; }
    public int getSQLStateType() { return DatabaseMetaData.sqlStateSQL; }
}
