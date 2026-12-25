package io.github.ferrugemdeminas.trevo;

import java.io.DataInputStream;
import java.io.IOException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;

/** java.sql.Connection. The transactions are the ones of the engine, which may cover several databases. */
final class Session {
    final TrevoConnection connection = Shim.of(TrevoConnection.class, this);
    /** What the program sees as the connection: a pool puts its own in front. */
    volatile Connection shown = connection;
    final String url;
    final Wire wire;
    private final Set<Query> open = ConcurrentHashMap.newKeySet();
    private final Properties clientInfo = new Properties();
    private SQLWarning warnings;
    private volatile boolean closed;
    private boolean autoCommit = true;
    private boolean readOnly;
    private String catalog = "";
    private String schema = "";
    private Catalog metadata;

    Session(String url, Properties info) throws SQLException {
        this.url = url;
        String path = url.substring(TrevoDriver.PREFIX.length()).trim();
        Map<String, String> pairs = new TreeMap<>();
        boolean sources = false;
        for (String key : info.stringPropertyNames()) {
            boolean source = key.startsWith("source.");
            sources |= source;
            if (source || key.startsWith("function.") || TrevoDriver.OPTIONS.containsKey(key)) pairs.put(key, info.getProperty(key));
        }
        pairs.remove("engine");
        // Only the tables that the program gives, and the sources it adds later.
        boolean empty = path.equals(TrevoDriver.EMPTY) && !sources;
        if (!empty && path.isEmpty() != sources) {
            throw new SQLNonTransientConnectionException(
                    path.isEmpty()
                            ? "No database configured: use jdbc:trevo:/path/to/trevo.toml or properties such as source.sales = postgres://..."
                            : "Use either a file in the URL or source.* properties, not both",
                    "08001");
        }
        String engine = info.getProperty("engine", "").trim();
        wire = new Wire(engine.isEmpty() ? null : engine);
        try {
            DataInputStream in = wire.call(Wire.OPEN, out -> {
                out.writeByte(empty || path.isEmpty() ? 1 : 0);
                if (empty || path.isEmpty()) Wire.put(out, pairs);
                else Wire.put(out, path);
            });
            for (int n = in.readInt(); n > 0; n--) warn("Source unavailable: " + Wire.text(in));
            // About transactions that a crash left halfway.
            for (int n = in.readInt(); n > 0; n--) warn(Wire.text(in));
        } catch (IOException e) {
            wire.close();
            throw Wire.broken(e);
        } catch (SQLException e) {
            wire.close();
            throw e;
        }
    }

    private void warn(String text) {
        SQLWarning warning = new SQLWarning(text);
        if (warnings == null) warnings = warning;
        else warnings.setNextWarning(warning);
    }

    void check() throws SQLException {
        if (closed) throw new SQLNonTransientConnectionException("The connection is closed", "08003");
    }

    void forget(Query query) {
        open.remove(query);
    }

    private Query query(String sql) throws SQLException {
        return query(sql, ResultSet.TYPE_FORWARD_ONLY);
    }

    private Query query(String sql, int type) throws SQLException {
        check();
        Query query = new Query(this, sql, type != ResultSet.TYPE_FORWARD_ONLY);
        open.add(query);
        return query;
    }

    synchronized Catalog metadata() throws SQLException {
        check();
        if (metadata == null) metadata = Catalog.read(wire.call(Wire.METADATA, out -> {}));
        return metadata;
    }

    public Statement createStatement() throws SQLException {
        return query(null).proxy();
    }

    public Statement createStatement(int type, int concurrency) throws SQLException {
        return query(null, type).proxy();
    }

    public Statement createStatement(int type, int concurrency, int holdability) throws SQLException {
        return query(null, type).proxy();
    }

    public PreparedStatement prepareStatement(String sql) throws SQLException {
        return (PreparedStatement) query(sql).proxy();
    }

    public PreparedStatement prepareStatement(String sql, int type, int concurrency) throws SQLException {
        return (PreparedStatement) query(sql, type).proxy();
    }

    public PreparedStatement prepareStatement(String sql, int type, int concurrency, int holdability) throws SQLException {
        return (PreparedStatement) query(sql, type).proxy();
    }

    public PreparedStatement prepareStatement(String sql, int keys) throws SQLException {
        return prepareStatement(sql);
    }

    public String nativeSQL(String sql) {
        return sql;
    }

    public DatabaseMetaData getMetaData() throws SQLException {
        check();
        return Shim.lenient(DatabaseMetaData.class, new Metadata(this));
    }

    private void change(String catalog, String schema) throws SQLException {
        check();
        wire.call(Wire.USE, out -> {
            Wire.putOptional(out, catalog);
            Wire.putOptional(out, schema);
        });
    }

    public void setCatalog(String name) throws SQLException {
        String value = name == null ? "" : name;
        change(value, null);
        catalog = value;
    }

    public String getCatalog() throws SQLException {
        check();
        return catalog.isEmpty() ? null : catalog;
    }

    public void setSchema(String name) throws SQLException {
        String value = name == null ? "" : name;
        change(null, value);
        schema = value;
    }

    public String getSchema() throws SQLException {
        check();
        return schema.isEmpty() ? null : schema;
    }

    public void setAutoCommit(boolean value) throws SQLException {
        check();
        if (value == autoCommit) return;
        // Even when what was waiting can't be saved, which is an error, the mode changes.
        autoCommit = value;
        transaction(value ? 1 : 0);
    }

    /** 0 and 1 turn autocommit off and on, 2 saves and 3 undoes. */
    private void transaction(int how) throws SQLException {
        wire.call(Wire.TRANSACTION, out -> out.writeByte(how));
    }

    public boolean getAutoCommit() throws SQLException {
        check();
        return autoCommit;
    }

    public void commit() throws SQLException {
        check();
        transaction(2);
    }

    public void rollback() throws SQLException {
        check();
        transaction(3);
    }

    public void setReadOnly(boolean value) throws SQLException {
        check();
        readOnly = value;
    }

    public boolean isReadOnly() throws SQLException {
        return readOnly || !writable();
    }

    /** Whether some source accepts changes. */
    boolean writable() throws SQLException {
        for (Catalog.Source source : metadata().sources) if (source.writable) return true;
        return false;
    }

    boolean onlyQueries() {
        return readOnly;
    }

    /** After a change, which may have created or dropped tables. */
    synchronized void changed() {
        metadata = null;
    }

    // TrevoConnection

    public void putSource(String name, Map<String, String> options) throws SQLException {
        check();
        Map<String, String> pairs = new TreeMap<>();
        options.forEach((key, value) -> pairs.put("source." + name + "." + key, value));
        wire.call(Wire.PUT_SOURCE, out -> {
            Wire.put(out, name);
            Wire.put(out, pairs);
        });
        forgetMetadata();
    }

    /** Adds it to a configuration file, with the password encrypted. */
    void saveSource(String path, String name, Map<String, String> options) throws SQLException {
        check();
        wire.call(Wire.SAVE_SOURCE, out -> {
            Wire.put(out, path);
            Wire.put(out, name);
            Wire.put(out, options);
        });
    }

    public void putSource(String name, String url) throws SQLException {
        putSource(name, Map.of("url", url));
    }

    public boolean removeSource(String name) throws SQLException {
        check();
        try {
            return wire.call(Wire.REMOVE_SOURCE, out -> Wire.put(out, name)).readBoolean();
        } catch (IOException e) {
            throw Wire.broken(e);
        } finally {
            forgetMetadata();
        }
    }

    public void refresh(String name) throws SQLException {
        check();
        try {
            wire.call(Wire.REFRESH, out -> Wire.put(out, name));
        } finally {
            forgetMetadata();
        }
    }

    public long putTable(String name, ResultSet rows) throws SQLException {
        check();
        long count = new Given(rows).send(wire, name);
        forgetMetadata();
        return count;
    }

    public boolean removeTable(String name) throws SQLException {
        check();
        try {
            return wire.call(Wire.REMOVE_TABLE, out -> Wire.put(out, name)).readBoolean();
        } catch (IOException e) {
            throw Wire.broken(e);
        } finally {
            forgetMetadata();
        }
    }

    public Relation table(String name) throws SQLException {
        check();
        return Relation.table(connection, name);
    }

    public Relation query(String sql, Object... values) throws SQLException {
        check();
        return Relation.query(connection, sql, values);
    }

    public List<Step> plan(String sql, Object... values) throws SQLException {
        return plan(sql, null, values);
    }

    public List<Step> plan(String sql, Boolean runAtSource, Object[] values) throws SQLException {
        check();
        int[] count = {0};
        String numbered = Query.number(sql, count);
        if (count[0] != values.length) {
            throw new SQLException("The query has " + count[0] + " parameters, and " + values.length + " values came");
        }
        List<Object> bound = new ArrayList<>();
        for (Object value : values) bound.add(Query.normalize(value));
        return steps(wire.call(Wire.PLAN, out -> {
            Wire.put(out, numbered);
            Query.writeOptions(out, runAtSource, bound);
        }));
    }

    static List<Step> steps(DataInputStream in) throws SQLException {
        try {
            List<Step> steps = new ArrayList<>();
            for (int n = in.readInt(); n > 0; n--) steps.add(new Step(in.readInt(), Wire.text(in), in.readLong(), in.readLong()));
            return steps;
        } catch (IOException e) {
            throw Wire.broken(e);
        }
    }

    private synchronized void forgetMetadata() {
        metadata = null;
    }

    public java.sql.Blob createBlob() { return Lob.blob(new byte[0]); }
    public java.sql.Clob createClob() { return Lob.clob(""); }
    public java.sql.NClob createNClob() { return Lob.clob(""); }

    /** As it was when it opened, for the next user of a pool. */
    void reset() throws SQLException {
        new ArrayList<>(open).forEach(Query::close);
        // What the last user didn't save is undone.
        wire.call(Wire.RESET, out -> {});
        autoCommit = true;
        readOnly = false;
        catalog = schema = "";
        forgetMetadata();
    }

    public void setTransactionIsolation(int level) throws SQLException {
        check();
    }

    public int getTransactionIsolation() throws SQLException {
        check();
        return Connection.TRANSACTION_READ_COMMITTED;
    }

    public void setHoldability(int holdability) {}

    public int getHoldability() {
        return ResultSet.HOLD_CURSORS_OVER_COMMIT;
    }

    public SQLWarning getWarnings() throws SQLException {
        check();
        return warnings;
    }

    public void clearWarnings() {
        warnings = null;
    }

    public Map<String, Class<?>> getTypeMap() {
        return new java.util.HashMap<>();
    }

    public void setClientInfo(String name, String value) {
        if (value == null) clientInfo.remove(name);
        else clientInfo.setProperty(name, value);
    }

    public void setClientInfo(Properties properties) {
        clientInfo.clear();
        clientInfo.putAll(properties);
    }

    public String getClientInfo(String name) {
        return clientInfo.getProperty(name);
    }

    public Properties getClientInfo() {
        return clientInfo;
    }

    public void setNetworkTimeout(Executor executor, int milliseconds) {}

    public int getNetworkTimeout() {
        return 0;
    }

    public boolean isValid(int seconds) {
        if (closed || !wire.alive()) return false;
        try {
            long deadline = seconds == 0 ? 0 : System.nanoTime() + seconds * 1_000_000_000L;
            wire.await(wire.send(Wire.USE, out -> out.writeShort(0)), deadline);
            return true;
        } catch (SQLException e) {
            return false;
        }
    }

    public boolean isClosed() {
        return closed;
    }

    public void close() {
        if (closed) return;
        closed = true;
        List<Query> queries = new ArrayList<>(open);
        queries.forEach(Query::close);
        wire.close();
    }

    public void abort(Executor executor) {
        close();
    }

    @Override
    public String toString() {
        return "Trevo " + url;
    }
}
