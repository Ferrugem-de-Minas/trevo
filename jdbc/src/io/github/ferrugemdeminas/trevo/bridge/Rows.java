package io.github.ferrugemdeminas.trevo.bridge;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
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

/** The result of a query, a page at a time. The types are the codes of src/interface/protocol.rs. */
final class Rows {
    private static final int PAGE = 2048;
    private static final int PAGE_BYTES = 4 << 20;

    private final Database database;
    private final String sql;
    private final String[] names;
    private Connection connection;
    /** Outside the lock, because cancelling is for when something else has it. */
    private volatile Statement statement;
    private volatile boolean cancelled;
    private ResultSet result;
    private final int[] types;
    /** Where each column is in the result, or 0 when only the number of rows matters. */
    private final int[] places;
    /** The drivers that need it are also strict: a smallint is not a long for them. */
    private final boolean strict;
    private boolean open;
    private boolean borrowed;

    Rows(Database database, DataInputStream in) throws IOException {
        this.database = database;
        sql = Bridge.text(in);
        types = new int[in.readInt()];
        for (int i = 0; i < types.length; i++) types[i] = in.readUnsignedByte();
        places = new int[types.length];
        names = new String[types.length];
        strict = in.readBoolean();
        for (int i = 0; i < types.length; i++) {
            places[i] = i + 1;
            if (strict) names[i] = Bridge.text(in);
        }
    }

    void start() throws SQLException {
        start(null);
    }

    /** `within` is the connection of a transaction, which goes on after this. */
    synchronized void start(Connection within) throws SQLException {
        borrowed = within == null;
        connection = borrowed ? database.borrow(false) : within;
        try {
            statement = connection.createStatement();
            statement.setFetchSize(PAGE);
            if (cancelled) throw new SQLException("the query was cancelled");
            result = result(statement);
            for (int i = 0; strict && i < places.length; i++) places[i] = names[i].isEmpty() ? 0 : result.findColumn(names[i]);
            open = true;
        } catch (SQLException | RuntimeException e) {
            Database.quietly(statement);
            if (borrowed) database.giveBack(connection);
            throw e;
        }
    }

    /** Some databases send a count or a warning first, where `executeQuery` gives up. */
    private ResultSet result(Statement statement) throws SQLException {
        boolean rows = statement.execute(sql);
        while (!rows && statement.getUpdateCount() != -1) rows = statement.getMoreResults();
        ResultSet found = rows ? statement.getResultSet() : null;
        if (found != null) return found;
        SQLException wrong = new SQLException("the database gave no result");
        SQLWarning said = statement.getWarnings();
        throw said == null ? wrong : new SQLException("the database gave no result: " + said.getMessage(), said);
    }

    /** Writes the next rows. False when there are no more, and the result is closed. */
    synchronized boolean page(DataOutputStream out) throws SQLException, IOException {
        if (!open) throw new SQLException("the result is already closed");
        int rows = 0;
        int start = out.size();
        try {
            while (rows < PAGE && out.size() - start < PAGE_BYTES && result.next()) {
                out.writeByte(1);
                for (int i = 0; i < types.length; i++) {
                    if (places[i] > 0) {
                        cell(out, places[i], types[i]);
                    } else {
                        out.writeBoolean(true);
                        out.writeLong(1);
                    }
                }
                rows++;
            }
        } catch (SQLException | IOException | RuntimeException e) {
            close();
            throw e;
        }
        out.writeByte(0);
        boolean more = rows == PAGE || out.size() - start >= PAGE_BYTES;
        out.writeBoolean(more);
        if (!more) close();
        return more;
    }

    private void close() {
        open = false;
        Database.quietly(result);
        Database.quietly(statement);
        if (borrowed) database.giveBack(connection);
    }

    void cancel() {
        try {
            // Without the lock: a page may be on its way.
            cancelled = true;
            Statement running = statement;
            if (running != null) running.cancel();
        } catch (SQLException | LinkageError e) {
            // Not every driver can.
        }
        synchronized (this) {
            if (open) close();
        }
    }

    private void cell(DataOutputStream out, int i, int type) throws SQLException, IOException {
        if (strict && type >= 2 && type <= 7) {
            Object v = result.getObject(i);
            if (some(out, v != null)) Functions.write(out, v, type, "the driver");
            return;
        }
        if (strict && type == 9) {
            // Trevo asks for it as a text, because the driver drops the fraction of the second.
            String v = result.getString(i);
            if (some(out, v != null)) out.writeLong(LocalTime.parse(v).toNanoOfDay() / 1000);
            return;
        }
        switch (type) {
            case 1: {
                boolean v = result.getBoolean(i);
                if (some(out, !result.wasNull())) out.writeLong(v ? 1 : 0);
                break;
            }
            case 2: case 3: case 4: {
                long v = result.getLong(i);
                if (some(out, !result.wasNull())) out.writeLong(v);
                break;
            }
            case 5: case 6: {
                double v = result.getDouble(i);
                if (some(out, !result.wasNull())) out.writeDouble(v);
                break;
            }
            case 7: {
                BigDecimal v = result.getBigDecimal(i);
                if (some(out, v != null)) Bridge.put(out, v.toPlainString());
                break;
            }
            case 8: {
                LocalDate v = date(i);
                if (some(out, v != null)) out.writeLong(v.toEpochDay());
                break;
            }
            case 9: {
                LocalTime v = time(i);
                if (some(out, v != null)) out.writeLong(v.toNanoOfDay() / 1000);
                break;
            }
            case 10: {
                LocalDateTime v = timestamp(i);
                if (some(out, v != null)) out.writeLong(micros(v.toInstant(ZoneOffset.UTC)));
                break;
            }
            case 11: {
                Instant v = instant(i);
                if (some(out, v != null)) out.writeLong(micros(v));
                break;
            }
            case 13: {
                byte[] v = result.getBytes(i);
                if (some(out, v != null)) Bridge.put(out, v);
                break;
            }
            default: {
                String v = result.getString(i);
                if (some(out, v != null)) Bridge.put(out, v);
            }
        }
    }

    private static boolean some(DataOutputStream out, boolean present) throws IOException {
        out.writeBoolean(present);
        return present;
    }

    static long micros(Instant t) {
        return Math.addExact(Math.multiplyExact(t.getEpochSecond(), 1_000_000L), t.getNano() / 1000);
    }

    // The java.time classes came with JDBC 4.2. The older ones go through the time zone of this
    // computer, where some hours don't exist, so they are the last resort.
    private LocalDate date(int i) throws SQLException {
        try {
            return result.getObject(i, LocalDate.class);
        } catch (SQLException | RuntimeException | LinkageError e) {
            Date v = result.getDate(i);
            return v == null ? null : v.toLocalDate();
        }
    }

    private LocalTime time(int i) throws SQLException {
        try {
            return result.getObject(i, LocalTime.class);
        } catch (SQLException | RuntimeException | LinkageError e) {
            Object raw = result.getObject(i);
            if (raw instanceof String) return LocalTime.parse(((String) raw).strip());
            Time v = result.getTime(i);
            return v == null ? null : v.toLocalTime();
        }
    }

    private LocalDateTime timestamp(int i) throws SQLException {
        try {
            return result.getObject(i, LocalDateTime.class);
        } catch (SQLException | RuntimeException | LinkageError e) {
            // As jTDS gives the types that are newer than it, with all their digits.
            Object raw = result.getObject(i);
            if (raw instanceof String) return LocalDateTime.parse(((String) raw).strip().replace(' ', 'T'));
            Timestamp v = result.getTimestamp(i);
            return v == null ? null : v.toLocalDateTime();
        }
    }

    private Instant instant(int i) throws SQLException {
        try {
            OffsetDateTime v = result.getObject(i, OffsetDateTime.class);
            return v == null ? null : v.toInstant();
        } catch (SQLException | RuntimeException | LinkageError e) {
            Timestamp v = result.getTimestamp(i);
            return v == null ? null : v.toInstant();
        }
    }
}
