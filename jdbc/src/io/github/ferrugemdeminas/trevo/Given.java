package io.github.ferrugemdeminas.trevo;

import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalTime;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

/** Any ResultSet, on its way to become a table of Trevo. */
final class Given {
    /** For the numbers that don't say their size, as the engine does with the ones of a database. */
    private static final int WIDE = 76, WIDE_SCALE = 20;
    private static final int BATCH = 2000;

    private final ResultSet rows;
    private final List<Column> columns = new ArrayList<>();

    Given(ResultSet rows) throws SQLException {
        this.rows = rows;
        ResultSetMetaData meta = rows.getMetaData();
        for (int i = 1; i <= meta.getColumnCount(); i++) columns.add(column(meta, i));
    }

    private static Column column(ResultSetMetaData meta, int i) throws SQLException {
        String name = meta.getColumnLabel(i);
        int size = 0, scale = 0, type;
        switch (meta.getColumnType(i)) {
            case Types.BIT:
                type = meta.getPrecision(i) > 1 ? Column.BINARY : Column.BOOL;
                break;
            case Types.BOOLEAN: type = Column.BOOL; break;
            case Types.TINYINT:
            case Types.SMALLINT: type = Column.INT32; break;
            case Types.INTEGER: type = meta.isSigned(i) ? Column.INT32 : Column.INT64; break;
            case Types.BIGINT:
                type = meta.isSigned(i) ? Column.INT64 : Column.DECIMAL;
                size = 20;
                break;
            case Types.REAL: type = Column.FLOAT32; break;
            case Types.FLOAT:
            case Types.DOUBLE: type = Column.FLOAT64; break;
            case Types.DECIMAL:
            case Types.NUMERIC:
                type = Column.DECIMAL;
                size = meta.getPrecision(i);
                scale = meta.getScale(i);
                if (size < 1 || size > WIDE || scale < 0 || scale > size) {
                    size = WIDE;
                    scale = WIDE_SCALE;
                }
                break;
            case Types.DATE: type = Column.DATE; break;
            case Types.TIME: type = Column.TIME; break;
            case Types.TIMESTAMP:
                // The driver of PostgreSQL gives the same code to both.
                type = "timestamptz".equalsIgnoreCase(meta.getColumnTypeName(i)) ? Column.TIMESTAMP_TZ : Column.TIMESTAMP;
                break;
            case Types.TIMESTAMP_WITH_TIMEZONE: type = Column.TIMESTAMP_TZ; break;
            case Types.BINARY:
            case Types.VARBINARY:
            case Types.LONGVARBINARY:
            case Types.BLOB: type = Column.BINARY; break;
            default: type = Column.TEXT;
        }
        return new Column(name, type, type == Column.DECIMAL ? size : 0, scale);
    }

    /** Sends everything that is left in the ResultSet, and returns how many rows. */
    long send(Wire wire, String name) throws SQLException {
        wire.call(Wire.PUT_TABLE, out -> {
            Wire.put(out, name);
            out.writeByte(0);
            out.writeInt(columns.size());
            for (Column c : columns) {
                Wire.put(out, c.name);
                out.writeByte(c.type);
                out.writeByte(c.precision);
                out.writeByte(c.scale);
            }
        });
        boolean done = false;
        try {
            long total = 0;
            List<Object[]> batch = new ArrayList<>();
            while (true) {
                boolean more = rows.next();
                if (more) {
                    Object[] row = new Object[columns.size()];
                    for (int i = 0; i < row.length; i++) row[i] = value(columns.get(i), i + 1);
                    batch.add(row);
                    total++;
                }
                if (batch.size() == BATCH || !more && !batch.isEmpty()) {
                    wire.call(Wire.PUT_TABLE, out -> {
                        Wire.put(out, name);
                        out.writeByte(1);
                        out.writeInt(batch.size());
                        for (Object[] row : batch) for (int i = 0; i < row.length; i++) write(out, columns.get(i), row[i]);
                    });
                    batch.clear();
                }
                if (!more) break;
            }
            finish(wire, name, 2);
            done = true;
            return total;
        } finally {
            if (!done && wire.alive()) finish(wire, name, 3);
        }
    }

    private static void finish(Wire wire, String name, int how) throws SQLException {
        wire.call(Wire.PUT_TABLE, out -> {
            Wire.put(out, name);
            out.writeByte(how);
        });
    }

    private Object value(Column column, int i) throws SQLException {
        Object value = read(column, i);
        return rows.wasNull() ? null : value;
    }

    private Object read(Column column, int i) throws SQLException {
        switch (column.type) {
            case Column.BOOL: return rows.getBoolean(i) ? 1L : 0L;
            case Column.INT32:
            case Column.INT64: return rows.getLong(i);
            // Through text, so that 0.1f stays 0.1.
            case Column.FLOAT32: return Double.valueOf(Float.toString(rows.getFloat(i)));
            case Column.FLOAT64: return rows.getDouble(i);
            case Column.DECIMAL: {
                BigDecimal value = rows.getBigDecimal(i);
                return value == null ? null : value.toPlainString();
            }
            case Column.DATE: {
                java.sql.Date value = rows.getDate(i);
                return value == null ? null : value.toLocalDate().toEpochDay();
            }
            case Column.TIME: {
                LocalTime value;
                try {
                    value = rows.getObject(i, LocalTime.class);
                } catch (SQLException | LinkageError e) {
                    // Older than JDBC 4.2, or without this type: no fractions of a second.
                    java.sql.Time old = rows.getTime(i);
                    value = old == null ? null : old.toLocalTime();
                }
                return value == null ? null : value.toNanoOfDay() / 1000;
            }
            case Column.TIMESTAMP: {
                LocalDateTime value;
                try {
                    // Not through Timestamp, which can't hold an hour that daylight saving skipped.
                    value = rows.getObject(i, LocalDateTime.class);
                } catch (SQLException | LinkageError e) {
                    Timestamp old = rows.getTimestamp(i);
                    value = old == null ? null : old.toLocalDateTime();
                }
                return value == null ? null : Query.micros(value.toInstant(ZoneOffset.UTC));
            }
            case Column.TIMESTAMP_TZ: {
                java.time.Instant value;
                try {
                    OffsetDateTime found = rows.getObject(i, OffsetDateTime.class);
                    value = found == null ? null : found.toInstant();
                } catch (SQLException | LinkageError e) {
                    Timestamp old = rows.getTimestamp(i);
                    value = old == null ? null : old.toInstant();
                }
                return value == null ? null : Query.micros(value);
            }
            case Column.BINARY: return rows.getBytes(i);
            default: return rows.getString(i);
        }
    }

    private static void write(DataOutputStream out, Column column, Object value) throws IOException {
        out.writeByte(value == null ? 0 : 1);
        if (value == null) return;
        if (value instanceof Long) out.writeLong((Long) value);
        else if (value instanceof Double) out.writeDouble((Double) value);
        else if (value instanceof byte[]) Wire.put(out, (byte[]) value);
        else Wire.put(out, (String) value);
    }
}
