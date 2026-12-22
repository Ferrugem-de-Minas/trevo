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

/** java.sql.Connection. Everything is read-only, so transactions are accepted and mean nothing. */
final class Session {
    final Connection connection = Shim.of(Connection.class, this);
    final String url;
    final Wire wire;
    private final Set<Query> open = ConcurrentHashMap.newKeySet();
    private final Properties clientInfo = new Properties();
    private SQLWarning warnings;
    private volatile boolean closed;
    private boolean autoCommit = true;
    private String catalog = "";
    private String schema = "";
    private Catalog metadata;

    Session(String url, Properties info) throws SQLException {
        this.url = url;
        String path = url.substring(TrevoDriver.PREFIX.length()).trim();
        Map<String, String> sources = new TreeMap<>();
        for (String key : info.stringPropertyNames()) {
            if (key.startsWith("source.")) sources.put(key.substring("source.".length()), info.getProperty(key));
        }
        if (path.isEmpty() == sources.isEmpty()) {
            throw new SQLNonTransientConnectionException(
                    path.isEmpty()
                            ? "No database configured: use jdbc:trevo:/path/to/trevo.toml or properties such as source.sales = postgres://..."
                            : "Use either a file in the URL or source.* properties, not both",
                    "08001");
        }
        int memory;
        try {
            memory = Integer.parseUnsignedInt(info.getProperty("memory_limit_mb", "0").trim());
        } catch (NumberFormatException e) {
            throw new SQLNonTransientConnectionException("memory_limit_mb must be a number", "08001");
        }
        String engine = info.getProperty("engine", "").trim();
        wire = new Wire(engine.isEmpty() ? null : engine);
        try {
            DataInputStream in = wire.call(Wire.OPEN, out -> {
                out.writeByte(path.isEmpty() ? 1 : 0);
                if (path.isEmpty()) {
                    out.writeInt(memory);
                    out.writeInt(sources.size());
                    for (Map.Entry<String, String> source : sources.entrySet()) {
                        Wire.put(out, source.getKey());
                        Wire.put(out, source.getValue());
                    }
                } else {
                    Wire.put(out, path);
                }
            });
            for (int n = in.readInt(); n > 0; n--) {
                SQLWarning warning = new SQLWarning("Source unavailable: " + Wire.text(in));
                if (warnings == null) warnings = warning;
                else warnings.setNextWarning(warning);
            }
        } catch (IOException e) {
            wire.close();
            throw Wire.broken(e);
        } catch (SQLException e) {
            wire.close();
            throw e;
        }
    }

    void check() throws SQLException {
        if (closed) throw new SQLNonTransientConnectionException("The connection is closed", "08003");
    }

    void forget(Query query) {
        open.remove(query);
    }

    private Query query(String sql) throws SQLException {
        check();
        Query query = new Query(this, sql);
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
        return createStatement();
    }

    public Statement createStatement(int type, int concurrency, int holdability) throws SQLException {
        return createStatement();
    }

    public PreparedStatement prepareStatement(String sql) throws SQLException {
        return (PreparedStatement) query(sql).proxy();
    }

    public PreparedStatement prepareStatement(String sql, int type, int concurrency) throws SQLException {
        return prepareStatement(sql);
    }

    public PreparedStatement prepareStatement(String sql, int type, int concurrency, int holdability) throws SQLException {
        return prepareStatement(sql);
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
        autoCommit = value;
    }

    public boolean getAutoCommit() throws SQLException {
        check();
        return autoCommit;
    }

    public void commit() throws SQLException {
        check();
    }

    public void rollback() throws SQLException {
        check();
    }

    public void setReadOnly(boolean value) throws SQLException {
        check();
    }

    public boolean isReadOnly() throws SQLException {
        check();
        return true;
    }

    public void setTransactionIsolation(int level) throws SQLException {
        check();
    }

    public int getTransactionIsolation() throws SQLException {
        check();
        return Connection.TRANSACTION_NONE;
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
