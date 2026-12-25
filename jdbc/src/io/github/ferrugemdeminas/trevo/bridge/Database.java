package io.github.ferrugemdeminas.trevo.bridge;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Driver;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.concurrent.ConcurrentHashMap;

/** A database reached through its own JDBC driver, with a few idle connections kept for the next query. */
final class Database {
    private static final int IDLE = 8;
    private static final Map<String, ClassLoader> LOADERS = new ConcurrentHashMap<>();

    private final Driver driver;
    private final String url;
    private final Properties properties = new Properties();
    private final Deque<Connection> idle = new ArrayDeque<>();
    /** Without them, some drivers refuse even a rollback of nothing. */
    private volatile boolean transactions = true;

    Database(DataInputStream in) throws IOException, SQLException {
        url = Bridge.text(in);
        String className = Bridge.text(in);
        List<URL> jars = new ArrayList<>();
        for (int n = in.readInt(); n > 0; n--) {
            Path path = Path.of(Bridge.text(in));
            if (!Files.exists(path)) throw new SQLException("the driver " + path + " does not exist");
            jars.add(path.toUri().toURL());
        }
        for (int n = in.readInt(); n > 0; n--) properties.setProperty(Bridge.text(in), Bridge.text(in));
        // One loader for the same JARs: a driver may keep its databases in static fields.
        ClassLoader loader = LOADERS.computeIfAbsent(jars.toString(),
                key -> new URLClassLoader(jars.toArray(new URL[0]), ClassLoader.getPlatformClassLoader()));
        driver = find(loader, className);
    }

    private Driver find(ClassLoader loader, String className) throws SQLException {
        Thread.currentThread().setContextClassLoader(loader);
        if (!className.isEmpty()) {
            try {
                return (Driver) loader.loadClass(className).getDeclaredConstructor().newInstance();
            } catch (ReflectiveOperationException e) {
                throw new SQLException("can't load the driver " + className + ": " + e, e);
            }
        }
        for (Driver found : ServiceLoader.load(Driver.class, loader)) {
            if (found.acceptsURL(url)) return found;
        }
        throw new SQLException("no JDBC driver for this URL: give the path of its JAR in driver, and maybe the name of the class in class");
    }

    private Connection connect() throws SQLException {
        Thread.currentThread().setContextClassLoader(driver.getClass().getClassLoader());
        while (true) {
            Connection kept;
            synchronized (idle) {
                kept = idle.pollLast();
            }
            if (kept == null) break;
            if (alive(kept)) return kept;
            quietly(kept);
        }
        Properties copy = new Properties();
        copy.putAll(properties);
        Connection fresh = driver.connect(url, copy);
        if (fresh == null) throw new SQLException("the driver doesn't accept this URL");
        return fresh;
    }

    private static boolean alive(Connection connection) throws SQLException {
        try {
            return connection.isValid(5);
        } catch (LinkageError e) {
            // Older than JDBC 4. The ones that are, such as jTDS, talk to databases that take this.
            try (Statement statement = connection.createStatement()) {
                statement.setQueryTimeout(5);
                statement.execute("select 1");
                return true;
            } catch (SQLException failure) {
                return false;
            }
        }
    }

    /** A connection inside a transaction, which for a reader is only a precaution. */
    Connection borrow(boolean write) throws SQLException {
        Connection connection = connect();
        try {
            try {
                connection.setReadOnly(!write);
            } catch (SQLException e) {
                // Only a hint, that some drivers refuse.
                if (write) throw e;
            }
            if (transactions) connection.setAutoCommit(false);
            return connection;
        } catch (SQLException e) {
            quietly(connection);
            throw e;
        }
    }

    boolean undoes() {
        return transactions;
    }

    void giveBack(Connection connection) {
        try {
            if (transactions) {
                connection.rollback();
                connection.setAutoCommit(true);
            }
            synchronized (idle) {
                if (idle.size() < IDLE) {
                    idle.addLast(connection);
                    return;
                }
            }
        } catch (SQLException e) {
            // Not fit for another use.
        }
        quietly(connection);
    }

    void close() {
        synchronized (idle) {
            idle.forEach(Database::quietly);
            idle.clear();
        }
    }

    static void quietly(AutoCloseable resource) {
        try {
            if (resource != null) resource.close();
        } catch (Exception e) {
            // Nothing else to do with it.
        }
    }

    void describe(DataOutputStream out) throws SQLException, IOException {
        Connection connection = connect();
        try {
            DatabaseMetaData meta = connection.getMetaData();
            Bridge.put(out, meta.getDatabaseProductName());
            String quote = meta.getIdentifierQuoteString();
            Bridge.put(out, quote == null ? "" : quote.strip());
            out.writeBoolean(meta.storesUpperCaseIdentifiers());
            Bridge.put(out, home(connection));
            transactions = meta.supportsTransactions();
        } finally {
            if (transactions) connection.setAutoCommit(false);
            giveBack(connection);
        }
    }

    private boolean sybase() {
        return url.startsWith("jdbc:jtds:sybase:") || url.startsWith("jdbc:sybase:");
    }

    private String home(Connection connection) throws SQLException {
        // Its drivers only know the database, which has the tables of everybody in this schema.
        if (sybase()) return "dbo";
        String schema = null;
        try {
            schema = connection.getSchema();
        } catch (SQLException | LinkageError e) {
            // Older than JDBC 4.1.
        }
        if (schema == null || schema.isEmpty()) schema = connection.getCatalog();
        return schema;
    }

    private static final class Table {
        String schema;
        String name;
        boolean view;
        final Map<String, Integer> key = new HashMap<>();
        final List<Object[]> columns = new ArrayList<>();
    }

    void tables(DataOutputStream out) throws SQLException, IOException {
        // The driver of Cassandra learns about new tables late, except in a new connection.
        if (!transactions) close();
        Connection connection = borrow(false);
        try {
            // It refuses the procedure that knows the keys inside a transaction.
            if (sybase()) connection.setAutoCommit(true);
            DatabaseMetaData meta = connection.getMetaData();
            String catalog = connection.getCatalog();
            Map<List<String>, Table> found = new LinkedHashMap<>();
            try (ResultSet r = meta.getTables(catalog, null, "%", null)) {
                while (r.next()) {
                    String type = String.valueOf(r.getString("TABLE_TYPE")).toUpperCase(java.util.Locale.ROOT);
                    boolean view = type.contains("VIEW");
                    if (!(view || type.contains("TABLE")) || type.contains("SYSTEM") || type.contains("INDEX")) continue;
                    Table table = new Table();
                    table.schema = schema(r);
                    table.name = r.getString("TABLE_NAME");
                    table.view = view;
                    if (!internal(table.schema)) found.put(List.of(table.schema, table.name), table);
                }
            }
            try (ResultSet r = meta.getColumns(catalog, null, "%", "%")) {
                while (r.next()) {
                    Table table = found.get(List.of(schema(r), r.getString("TABLE_NAME")));
                    if (table == null) continue;
                    String name = r.getString("COLUMN_NAME");
                    int type = r.getInt("DATA_TYPE");
                    String declared = r.getString("TYPE_NAME");
                    int size = r.getInt("COLUMN_SIZE");
                    int scale = r.getInt("DECIMAL_DIGITS");
                    if (r.wasNull()) scale = -1;
                    boolean nullable = r.getInt("NULLABLE") != DatabaseMetaData.columnNoNulls;
                    table.columns.add(new Object[] {name, declared, type, size, scale, nullable});
                }
            }
            for (Table table : found.values()) {
                if (table.view || table.columns.isEmpty()) continue;
                boolean bySchema = !table.schema.isEmpty() && !table.schema.equals(catalog);
                try (ResultSet r = meta.getPrimaryKeys(catalog, bySchema ? table.schema : null, table.name)) {
                    while (r.next()) table.key.put(r.getString("COLUMN_NAME"), r.getInt("KEY_SEQ"));
                } catch (SQLException e) {
                    // Not every driver knows, and without it only some UPDATEs are lost.
                }
            }
            found.values().removeIf(t -> t.columns.isEmpty());
            out.writeInt(found.size());
            for (Table table : found.values()) {
                Bridge.put(out, table.schema);
                Bridge.put(out, table.name);
                out.writeBoolean(table.view);
                out.writeInt(table.columns.size());
                for (Object[] c : table.columns) {
                    column(out, (String) c[0], (String) c[1], (int) c[2], (int) c[3], (int) c[4], (boolean) c[5]);
                    out.writeInt(table.key.getOrDefault((String) c[0], 0));
                }
            }
        } finally {
            giveBack(connection);
        }
    }

    private static String schema(ResultSet r) throws SQLException {
        String schema = r.getString("TABLE_SCHEM");
        if (schema == null) schema = r.getString("TABLE_CAT");
        return schema == null ? "" : schema;
    }

    private static boolean internal(String schema) {
        switch (schema.toUpperCase(java.util.Locale.ROOT)) {
            case "INFORMATION_SCHEMA": case "SYS": case "SYSTEM_LOBS": case "SYSTEM": case "XDB": case "MDSYS": case "CTXSYS":
            case "WMSYS": case "OUTLN": case "DBSNMP": case "GSMADMIN_INTERNAL": case "LBACSYS": case "OLAPSYS": case "ORDSYS":
            case "ORDDATA": case "AUDSYS": case "DVSYS": case "OJVMSYS": case "DBSFWUSER": case "APPQOSSYS":
                return true;
            default:
                return schema.toUpperCase(java.util.Locale.ROOT).startsWith("SYSIBM") || schema.startsWith("SYSCAT");
        }
    }

    private static void column(DataOutputStream out, String name, String declared, int type, int size, int scale, boolean nullable)
            throws IOException {
        Bridge.put(out, name);
        Bridge.put(out, declared);
        out.writeInt(type);
        out.writeInt(size);
        out.writeInt(scale);
        out.writeBoolean(nullable);
    }

    void columns(String sql, DataOutputStream out) throws SQLException, IOException {
        Connection connection = borrow(false);
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            ResultSetMetaData meta = null;
            try {
                meta = statement.getMetaData();
            } catch (SQLException | RuntimeException e) {
                // Some only know after running.
            }
            if (meta != null) {
                columns(meta, out);
                return;
            }
            statement.setMaxRows(1);
            try (ResultSet r = statement.executeQuery()) {
                columns(r.getMetaData(), out);
            }
        } finally {
            giveBack(connection);
        }
    }

    private static void columns(ResultSetMetaData meta, DataOutputStream out) throws SQLException, IOException {
        out.writeInt(meta.getColumnCount());
        for (int i = 1; i <= meta.getColumnCount(); i++) {
            column(out, meta.getColumnLabel(i), meta.getColumnTypeName(i), meta.getColumnType(i), meta.getPrecision(i), meta.getScale(i), true);
        }
    }
}
