package io.github.ferrugemdeminas.trevo;

import java.io.DataInputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTimeoutException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

/** java.sql.Statement and java.sql.PreparedStatement. */
final class Query {
    private static final AtomicInteger CURSORS = new AtomicInteger();

    private final Session session;
    private final String prepared;
    private final int parameters;
    private final TreeMap<Integer, Object> values = new TreeMap<>();
    private final Statement proxy;
    private Results results;
    private volatile int cursor;
    private volatile boolean closed;
    private boolean closeOnCompletion;
    private int maxRows;
    private int fetchSize;
    private int timeout;
    private long deadline;

    Query(Session session, String sql) {
        this.session = session;
        if (sql == null) {
            prepared = null;
            parameters = 0;
        } else {
            int[] count = {0};
            prepared = number(sql, count);
            parameters = count[0];
        }
        proxy = sql == null ? Shim.of(Statement.class, this) : Shim.of(PreparedStatement.class, this);
    }

    Statement proxy() {
        return proxy;
    }

    /** Turns each ? into $1, $2... except inside texts, quoted names and comments. */
    static String number(String sql, int[] count) {
        StringBuilder out = new StringBuilder();
        for (int i = 0; i < sql.length(); ) {
            char c = sql.charAt(i);
            int end = i + 1;
            if (c == '\'' || c == '"') {
                // A doubled quote just opens another text right after.
                end = sql.indexOf(c, i + 1);
                end = end < 0 ? sql.length() : end + 1;
            } else if (sql.startsWith("--", i)) {
                end = sql.indexOf('\n', i);
                end = end < 0 ? sql.length() : end;
            } else if (sql.startsWith("/*", i)) {
                int depth = 0;
                end = i;
                do {
                    if (sql.startsWith("/*", end)) {
                        depth++;
                        end += 2;
                    } else if (sql.startsWith("*/", end)) {
                        depth--;
                        end += 2;
                    } else {
                        end++;
                    }
                } while (depth > 0 && end < sql.length());
                end = Math.min(end, sql.length());
            }
            if (c == '?') out.append('$').append(++count[0]);
            else out.append(sql, i, end);
            i = end;
        }
        return out.toString();
    }

    private void check() throws SQLException {
        if (closed) throw new SQLException("The statement is closed");
        session.check();
    }

    private Results run(String sql) throws SQLException {
        check();
        finish();
        List<Object> bound = new ArrayList<>();
        for (int i = 1; i <= parameters; i++) {
            if (!values.containsKey(i)) throw new SQLException("The parameter " + i + " has no value");
            bound.add(values.get(i));
        }
        int id = CURSORS.incrementAndGet();
        cursor = id;
        deadline = timeout == 0 ? 0 : System.nanoTime() + timeout * 1_000_000_000L;
        try {
            DataInputStream in = await(session.wire.send(Wire.EXECUTE, out -> {
                out.writeInt(id);
                Wire.put(out, sql);
                out.writeInt(maxRows);
                out.writeInt(bound.size());
                for (Object value : bound) writeParameter(out, value);
            }));
            Column[] columns = new Column[in.readInt()];
            for (int i = 0; i < columns.length; i++) columns[i] = Column.read(in);
            results = new Results(this, columns, () -> fetch(id, columns));
            return results;
        } catch (IOException e) {
            throw Wire.broken(e);
        } catch (SQLException e) {
            finish();
            throw e;
        }
    }

    private DataInputStream await(java.util.concurrent.CompletableFuture<DataInputStream> call) throws SQLException {
        try {
            return session.wire.await(call, deadline);
        } catch (SQLTimeoutException e) {
            cancel();
            throw e;
        }
    }

    /** The next rows, or null at the end. */
    private List<Object[]> fetch(int id, Column[] columns) throws SQLException {
        check();
        try {
            DataInputStream in = await(session.wire.send(Wire.FETCH, out -> out.writeInt(id)));
            int count = in.readInt();
            if (count < 0) return null;
            Object[][] rows = new Object[count][columns.length];
            for (int c = 0; c < columns.length; c++) {
                byte[] nulls = in.readNBytes(count);
                for (int r = 0; r < count; r++) {
                    if (nulls[r] == 0) rows[r][c] = columns[c].value(in);
                }
            }
            return List.of(rows);
        } catch (IOException e) {
            throw Wire.broken(e);
        }
    }

    private static void writeParameter(java.io.DataOutputStream out, Object v) throws IOException {
        if (v == null) {
            out.writeByte(0);
        } else if (v instanceof Boolean) {
            out.writeByte(Column.BOOL);
            out.writeBoolean((Boolean) v);
        } else if (v instanceof Long) {
            out.writeByte(Column.INT64);
            out.writeLong((Long) v);
        } else if (v instanceof Double) {
            out.writeByte(Column.FLOAT64);
            out.writeDouble((Double) v);
        } else if (v instanceof BigDecimal) {
            BigDecimal d = (BigDecimal) v;
            out.writeByte(Column.DECIMAL);
            Wire.put(out, (d.scale() < 0 ? d.setScale(0) : d).toPlainString());
        } else if (v instanceof LocalDate) {
            out.writeByte(Column.DATE);
            out.writeLong(((LocalDate) v).toEpochDay());
        } else if (v instanceof LocalTime) {
            out.writeByte(Column.TIME);
            out.writeLong(((LocalTime) v).toNanoOfDay() / 1000);
        } else if (v instanceof LocalDateTime) {
            out.writeByte(Column.TIMESTAMP);
            out.writeLong(micros(((LocalDateTime) v).toInstant(ZoneOffset.UTC)));
        } else if (v instanceof Instant) {
            out.writeByte(Column.TIMESTAMP_TZ);
            out.writeLong(micros((Instant) v));
        } else if (v instanceof byte[]) {
            out.writeByte(Column.BINARY);
            Wire.put(out, (byte[]) v);
        } else {
            out.writeByte(Column.TEXT);
            Wire.put(out, (String) v);
        }
    }

    private static long micros(Instant i) {
        return Math.addExact(Math.multiplyExact(i.getEpochSecond(), 1_000_000L), i.getNano() / 1000);
    }

    private static Object normalize(Object v) throws SQLException {
        if (v == null || v instanceof Boolean || v instanceof Long || v instanceof Double || v instanceof BigDecimal
                || v instanceof LocalDate || v instanceof LocalTime || v instanceof LocalDateTime || v instanceof Instant
                || v instanceof byte[] || v instanceof String) return v;
        if (v instanceof Integer || v instanceof Short || v instanceof Byte) return ((Number) v).longValue();
        // Through text, so that 0.1f becomes 0.1.
        if (v instanceof Float) return Double.valueOf(v.toString());
        if (v instanceof java.math.BigInteger) return new BigDecimal((java.math.BigInteger) v);
        if (v instanceof Date) return ((Date) v).toLocalDate();
        if (v instanceof Time) return ((Time) v).toLocalTime();
        if (v instanceof Timestamp) return ((Timestamp) v).toLocalDateTime();
        if (v instanceof java.util.Date) return ((java.util.Date) v).toInstant();
        if (v instanceof OffsetDateTime) return ((OffsetDateTime) v).toInstant();
        if (v instanceof ZonedDateTime) return ((ZonedDateTime) v).toInstant();
        if (v instanceof java.util.UUID || v instanceof Character) return v.toString();
        throw new SQLFeatureNotSupportedException("Trevo does not know how to send a " + v.getClass().getName());
    }

    private void set(int index, Object value) throws SQLException {
        check();
        if (index < 1 || index > parameters) {
            throw new SQLException("There is no parameter " + index + "; the query has " + parameters);
        }
        values.put(index, normalize(value));
    }

    // PreparedStatement

    private String sql() throws SQLException {
        if (prepared == null) throw new SQLException("This statement was not prepared with a query");
        return prepared;
    }

    public boolean execute() throws SQLException {
        run(sql());
        return true;
    }

    public ResultSet executeQuery() throws SQLException {
        return run(sql()).resultSet;
    }

    public int executeUpdate() throws SQLException {
        throw readOnly();
    }

    public ResultSetMetaData getMetaData() throws SQLException {
        check();
        return results == null ? null : results.getMetaData();
    }

    public void clearParameters() {
        values.clear();
    }

    public void setNull(int i, int type) throws SQLException { set(i, null); }
    public void setNull(int i, int type, String name) throws SQLException { set(i, null); }
    public void setBoolean(int i, boolean v) throws SQLException { set(i, v); }
    public void setByte(int i, byte v) throws SQLException { set(i, v); }
    public void setShort(int i, short v) throws SQLException { set(i, v); }
    public void setInt(int i, int v) throws SQLException { set(i, v); }
    public void setLong(int i, long v) throws SQLException { set(i, v); }
    public void setFloat(int i, float v) throws SQLException { set(i, v); }
    public void setDouble(int i, double v) throws SQLException { set(i, v); }
    public void setBigDecimal(int i, BigDecimal v) throws SQLException { set(i, v); }
    public void setString(int i, String v) throws SQLException { set(i, v); }
    public void setNString(int i, String v) throws SQLException { set(i, v); }
    public void setBytes(int i, byte[] v) throws SQLException { set(i, v); }
    public void setDate(int i, Date v) throws SQLException { set(i, v); }
    public void setTime(int i, Time v) throws SQLException { set(i, v); }
    public void setTimestamp(int i, Timestamp v) throws SQLException { set(i, v); }
    public void setObject(int i, Object v) throws SQLException { set(i, v); }
    public void setObject(int i, Object v, int type) throws SQLException { set(i, v); }
    public void setObject(int i, Object v, int type, int scale) throws SQLException { set(i, v); }

    // Statement

    public boolean execute(String sql) throws SQLException {
        run(sql);
        return true;
    }

    public ResultSet executeQuery(String sql) throws SQLException {
        return run(sql).resultSet;
    }

    public int executeUpdate(String sql) throws SQLException {
        throw readOnly();
    }

    private static SQLException readOnly() {
        return new SQLFeatureNotSupportedException("Trevo only reads: change the data in its own database");
    }

    public ResultSet getResultSet() throws SQLException {
        check();
        return results == null ? null : results.resultSet;
    }

    public int getUpdateCount() throws SQLException {
        check();
        return -1;
    }

    public long getLargeUpdateCount() throws SQLException {
        return getUpdateCount();
    }

    public boolean getMoreResults() throws SQLException {
        check();
        finish();
        return false;
    }

    public boolean getMoreResults(int current) throws SQLException {
        return getMoreResults();
    }

    public ResultSet getGeneratedKeys() {
        return Results.of(new Column[0], List.of());
    }

    public void setMaxRows(int max) throws SQLException {
        check();
        if (max < 0) throw new SQLException("The maximum number of rows can't be negative");
        maxRows = max;
    }

    public int getMaxRows() {
        return maxRows;
    }

    public void setLargeMaxRows(long max) throws SQLException {
        setMaxRows((int) Math.min(max, Integer.MAX_VALUE));
    }

    public long getLargeMaxRows() {
        return maxRows;
    }

    public void setQueryTimeout(int seconds) throws SQLException {
        check();
        if (seconds < 0) throw new SQLException("The timeout can't be negative");
        timeout = seconds;
    }

    public int getQueryTimeout() {
        return timeout;
    }

    public void setFetchSize(int rows) {
        fetchSize = rows;
    }

    public int getFetchSize() {
        return fetchSize;
    }

    public void setFetchDirection(int direction) {}

    public int getFetchDirection() {
        return ResultSet.FETCH_FORWARD;
    }

    public int getResultSetType() {
        return ResultSet.TYPE_FORWARD_ONLY;
    }

    public int getResultSetConcurrency() {
        return ResultSet.CONCUR_READ_ONLY;
    }

    public int getResultSetHoldability() {
        return ResultSet.HOLD_CURSORS_OVER_COMMIT;
    }

    public void setEscapeProcessing(boolean enable) {}

    public void setCursorName(String name) {}

    public void setMaxFieldSize(int max) {}

    public int getMaxFieldSize() {
        return 0;
    }

    public void setPoolable(boolean poolable) {}

    public boolean isPoolable() {
        return false;
    }

    public SQLWarning getWarnings() {
        return null;
    }

    public void clearWarnings() {}

    public Connection getConnection() {
        return session.connection;
    }

    /** Called from another thread while this one waits. */
    public void cancel() throws SQLException {
        int id = cursor;
        if (id != 0) session.wire.send(Wire.CANCEL, out -> out.writeInt(id));
    }

    public void closeOnCompletion() {
        closeOnCompletion = true;
    }

    public boolean isCloseOnCompletion() {
        return closeOnCompletion;
    }

    void completed() {
        finish();
        if (closeOnCompletion) close();
    }

    /** Lets go of the current result, stopping it if it is still running. */
    private void finish() {
        int id = cursor;
        cursor = 0;
        Results current = results;
        results = null;
        if (current != null) current.closed = true;
        if (id == 0) return;
        try {
            session.wire.send(Wire.CLOSE, out -> out.writeInt(id));
        } catch (SQLException ignored) {
            // The engine is gone, and the result with it.
        }
    }

    public void close() {
        if (closed) return;
        finish();
        closed = true;
        session.forget(this);
    }

    public boolean isClosed() {
        return closed;
    }
}
