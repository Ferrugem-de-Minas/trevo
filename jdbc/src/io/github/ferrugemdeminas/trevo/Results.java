package io.github.ferrugemdeminas.trevo;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.Reader;
import java.io.StringReader;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Calendar;
import java.util.List;

/** java.sql.ResultSet, from the engine or from a list in memory. */
final class Results {
    interface Pages {
        /** The next rows, or null at the end. */
        List<Object[]> next() throws SQLException;
    }

    private static final DateTimeFormatter TIME = new DateTimeFormatterBuilder()
            .appendPattern("HH:mm:ss").appendFraction(ChronoField.MICRO_OF_SECOND, 0, 6, true).toFormatter();
    private static final DateTimeFormatter DATE_TIME = new DateTimeFormatterBuilder()
            .append(DateTimeFormatter.ISO_LOCAL_DATE).appendLiteral(' ').append(TIME).toFormatter();

    final ResultSet resultSet = Shim.of(ResultSet.class, this);
    final Column[] columns;
    private final Query query;
    private final Pages pages;
    /** Then `page` has every row read so far, and never loses any. */
    private final boolean scroll;
    /** No more pages. Only used with `scroll`. */
    private boolean complete;
    private List<Object[]> page = List.of();
    private int position = -1;
    private int row;
    private boolean ended;
    private boolean wasNull;
    volatile boolean closed;

    Results(Query query, Column[] columns, Pages pages, boolean scroll) {
        this.query = query;
        this.columns = columns;
        this.pages = pages;
        this.scroll = scroll;
        if (scroll) page = new java.util.ArrayList<>();
    }

    static ResultSet of(Column[] columns, List<Object[]> rows) {
        boolean[] given = {false};
        return new Results(null, columns, () -> {
            if (given[0]) return null;
            given[0] = true;
            return rows;
        }, true).resultSet;
    }

    private void check() throws SQLException {
        if (closed) throw new SQLException("The result is closed");
    }

    public boolean next() throws SQLException {
        check();
        if (ended) return false;
        if (scroll) return go(row + 1);
        position++;
        while (position >= page.size()) {
            position = 0;
            page = pages.next();
            if (page == null) {
                ended = true;
                page = List.of();
                return false;
            }
        }
        row++;
        return true;
    }

    /** Reads until there are this many rows, or no more. */
    private void load(int rows) throws SQLException {
        check();
        if (!scroll) throw new SQLException("This result only goes forward: create the statement with TYPE_SCROLL_INSENSITIVE");
        while (!complete && page.size() < rows) {
            List<Object[]> more = pages.next();
            if (more == null) complete = true;
            else page.addAll(more);
        }
    }

    /** Goes to a row, where 0 is before the first. Beyond the last, `row` stays at the last. */
    private boolean go(int target) throws SQLException {
        load(target);
        ended = target > page.size();
        row = Math.max(0, Math.min(target, page.size()));
        position = row - 1;
        return row > 0 && !ended;
    }

    /** The row where a movement starts, with a place of its own after the last. */
    private int here() {
        return ended ? row + 1 : row;
    }

    private int size() throws SQLException {
        load(Integer.MAX_VALUE);
        return page.size();
    }

    public boolean previous() throws SQLException { return go(Math.max(0, here() - 1)); }
    public boolean relative(int rows) throws SQLException { return go((int) Math.max(0, Math.min(Integer.MAX_VALUE, (long) here() + rows))); }
    public boolean absolute(int target) throws SQLException { return go(target >= 0 ? target : Math.max(0, size() + 1 + target)); }
    public boolean first() throws SQLException { return go(1); }
    public boolean last() throws SQLException { return go(size()); }
    public void beforeFirst() throws SQLException { go(0); }
    public void afterLast() throws SQLException { go(size() + 1); }

    public boolean isLast() throws SQLException {
        load(row + 1);
        return row > 0 && !ended && page.size() == row;
    }

    private Object raw(int index) throws SQLException {
        check();
        if (index < 1 || index > columns.length) throw new SQLException("There is no column " + index + "; the result has " + columns.length);
        if (row == 0 || ended) throw new SQLException("There is no current row: call next() first");
        Object value = page.get(position)[index - 1];
        wasNull = value == null;
        return value;
    }

    public int findColumn(String label) throws SQLException {
        check();
        for (int i = 0; i < columns.length; i++) if (columns[i].name.equals(label)) return i + 1;
        for (int i = 0; i < columns.length; i++) if (columns[i].name.equalsIgnoreCase(label)) return i + 1;
        throw new SQLException("There is no column " + label);
    }

    private static SQLException cant(Object value, String type) {
        return new SQLException("Can't read the value " + text(value) + " as " + type);
    }

    private static String text(Object v) {
        if (v == null) return null;
        if (v instanceof BigDecimal) return ((BigDecimal) v).toPlainString();
        if (v instanceof LocalTime) return TIME.format((LocalTime) v);
        if (v instanceof LocalDateTime) return DATE_TIME.format((LocalDateTime) v);
        if (v instanceof Instant) return DATE_TIME.format(((Instant) v).atOffset(ZoneOffset.UTC)) + "+00";
        if (v instanceof byte[]) {
            StringBuilder hex = new StringBuilder();
            for (byte b : (byte[]) v) hex.append(String.format("%02x", b));
            return hex.toString();
        }
        return v.toString();
    }

    private BigDecimal number(int i, String type) throws SQLException {
        Object v = raw(i);
        if (v == null) return null;
        if (v instanceof BigDecimal) return (BigDecimal) v;
        if (v instanceof Boolean) return (Boolean) v ? BigDecimal.ONE : BigDecimal.ZERO;
        try {
            return new BigDecimal(v.toString().trim());
        } catch (NumberFormatException e) {
            throw cant(v, type);
        }
    }

    private long integer(int i, long min, long max, String type) throws SQLException {
        BigDecimal v = number(i, type);
        if (v == null) return 0;
        BigDecimal whole = v.setScale(0, RoundingMode.DOWN);
        if (whole.compareTo(BigDecimal.valueOf(min)) < 0 || whole.compareTo(BigDecimal.valueOf(max)) > 0) throw cant(v, type);
        return whole.longValue();
    }

    private LocalDateTime dateTime(int i, ZoneId zone) throws SQLException {
        Object v = raw(i);
        if (v == null) return null;
        if (v instanceof LocalDateTime) return (LocalDateTime) v;
        if (v instanceof Instant) return LocalDateTime.ofInstant((Instant) v, zone);
        if (v instanceof LocalDate) return ((LocalDate) v).atStartOfDay();
        if (v instanceof LocalTime) return ((LocalTime) v).atDate(LocalDate.EPOCH);
        if (v instanceof String) {
            // SQLite keeps dates as text.
            String s = ((String) v).trim();
            try {
                return s.length() == 10 ? LocalDate.parse(s).atStartOfDay() : LocalDateTime.parse(s.replace(' ', 'T'));
            } catch (java.time.format.DateTimeParseException e) {
                throw cant(v, "a date");
            }
        }
        throw cant(v, "a date");
    }

    public boolean wasNull() { return wasNull; }
    public String getString(int i) throws SQLException { return text(raw(i)); }
    public String getNString(int i) throws SQLException { return getString(i); }
    public BigDecimal getBigDecimal(int i) throws SQLException { return number(i, "a decimal"); }
    public byte getByte(int i) throws SQLException { return (byte) integer(i, Byte.MIN_VALUE, Byte.MAX_VALUE, "byte"); }
    public short getShort(int i) throws SQLException { return (short) integer(i, Short.MIN_VALUE, Short.MAX_VALUE, "short"); }
    public int getInt(int i) throws SQLException { return (int) integer(i, Integer.MIN_VALUE, Integer.MAX_VALUE, "int"); }
    public long getLong(int i) throws SQLException { return integer(i, Long.MIN_VALUE, Long.MAX_VALUE, "long"); }

    public boolean getBoolean(int i) throws SQLException {
        Object v = raw(i);
        if (v == null) return false;
        if (v instanceof Boolean) return (Boolean) v;
        if (v instanceof Number) return ((Number) v).doubleValue() != 0;
        switch (v.toString().trim().toLowerCase(java.util.Locale.ROOT)) {
            case "true": case "t": case "1": return true;
            case "false": case "f": case "0": return false;
            default: throw cant(v, "boolean");
        }
    }

    public double getDouble(int i) throws SQLException {
        Object v = raw(i);
        if (v == null) return 0;
        // Through text, so that 0.1f becomes 0.1.
        if (v instanceof Float) return Double.parseDouble(v.toString());
        if (v instanceof Number) return ((Number) v).doubleValue();
        BigDecimal n = number(i, "double");
        return n.doubleValue();
    }

    public float getFloat(int i) throws SQLException {
        Object v = raw(i);
        return v instanceof Float ? (Float) v : (float) getDouble(i);
    }

    public byte[] getBytes(int i) throws SQLException {
        Object v = raw(i);
        if (v == null || v instanceof byte[]) return (byte[]) v;
        return text(v).getBytes(StandardCharsets.UTF_8);
    }

    public Date getDate(int i) throws SQLException {
        LocalDateTime v = dateTime(i, ZoneId.systemDefault());
        return v == null ? null : Date.valueOf(v.toLocalDate());
    }

    public Time getTime(int i) throws SQLException {
        LocalDateTime v = dateTime(i, ZoneId.systemDefault());
        return v == null ? null : Time.valueOf(v.toLocalTime());
    }

    public Timestamp getTimestamp(int i) throws SQLException {
        Object v = raw(i);
        if (v instanceof Instant) return Timestamp.from((Instant) v);
        LocalDateTime local = dateTime(i, ZoneId.systemDefault());
        return local == null ? null : Timestamp.valueOf(local);
    }

    public Timestamp getTimestamp(int i, Calendar calendar) throws SQLException {
        Object v = raw(i);
        if (calendar == null || v instanceof Instant) return getTimestamp(i);
        LocalDateTime local = dateTime(i, ZoneOffset.UTC);
        return local == null ? null : Timestamp.from(local.atZone(calendar.getTimeZone().toZoneId()).toInstant());
    }

    public Date getDate(int i, Calendar calendar) throws SQLException { return getDate(i); }
    public Time getTime(int i, Calendar calendar) throws SQLException { return getTime(i); }

    public Object getObject(int i) throws SQLException {
        Object v = raw(i);
        if (v instanceof LocalDate) return getDate(i);
        if (v instanceof LocalTime) return getTime(i);
        if (v instanceof LocalDateTime || v instanceof Instant) return getTimestamp(i);
        return v;
    }

    public Object getObject(int i, java.util.Map<String, Class<?>> map) throws SQLException { return getObject(i); }

    public Object getObject(int i, Class<?> type) throws SQLException {
        Object v = raw(i);
        if (v == null || type.isInstance(v)) return v;
        if (type == String.class) return text(v);
        if (type == Boolean.class) return getBoolean(i);
        if (type == Byte.class) return getByte(i);
        if (type == Short.class) return getShort(i);
        if (type == Integer.class) return getInt(i);
        if (type == Long.class) return getLong(i);
        if (type == Float.class) return getFloat(i);
        if (type == Double.class) return getDouble(i);
        if (type == BigDecimal.class) return getBigDecimal(i);
        if (type == java.math.BigInteger.class) return getBigDecimal(i).toBigInteger();
        if (type == byte[].class) return getBytes(i);
        if (type == Date.class) return getDate(i);
        if (type == Time.class) return getTime(i);
        if (type == Timestamp.class || type == java.util.Date.class) return getTimestamp(i);
        if (type == LocalDate.class) return dateTime(i, ZoneId.systemDefault()).toLocalDate();
        if (type == LocalTime.class) return dateTime(i, ZoneId.systemDefault()).toLocalTime();
        if (type == LocalDateTime.class) return dateTime(i, ZoneId.systemDefault());
        if (type == OffsetDateTime.class && v instanceof Instant) return ((Instant) v).atOffset(ZoneOffset.UTC);
        if (type == ZonedDateTime.class && v instanceof Instant) return ((Instant) v).atZone(ZoneOffset.UTC);
        if (type == java.util.UUID.class && v instanceof String) {
            try {
                return java.util.UUID.fromString((String) v);
            } catch (IllegalArgumentException e) {
                throw cant(v, "a UUID");
            }
        }
        throw cant(v, type.getName());
    }

    public InputStream getBinaryStream(int i) throws SQLException {
        byte[] v = getBytes(i);
        return v == null ? null : new ByteArrayInputStream(v);
    }

    public Reader getCharacterStream(int i) throws SQLException {
        String v = getString(i);
        return v == null ? null : new StringReader(v);
    }

    public java.sql.Blob getBlob(int i) throws SQLException {
        byte[] v = getBytes(i);
        return v == null ? null : Lob.blob(v);
    }

    public java.sql.Clob getClob(int i) throws SQLException {
        String v = getString(i);
        return v == null ? null : Lob.clob(v);
    }

    public java.sql.NClob getNClob(int i) throws SQLException {
        String v = getString(i);
        return v == null ? null : Lob.clob(v);
    }

    public java.sql.Blob getBlob(String c) throws SQLException { return getBlob(findColumn(c)); }
    public java.sql.Clob getClob(String c) throws SQLException { return getClob(findColumn(c)); }
    public java.sql.NClob getNClob(String c) throws SQLException { return getNClob(findColumn(c)); }
    public String getString(String c) throws SQLException { return getString(findColumn(c)); }
    public String getNString(String c) throws SQLException { return getString(findColumn(c)); }
    public BigDecimal getBigDecimal(String c) throws SQLException { return getBigDecimal(findColumn(c)); }
    public byte getByte(String c) throws SQLException { return getByte(findColumn(c)); }
    public short getShort(String c) throws SQLException { return getShort(findColumn(c)); }
    public int getInt(String c) throws SQLException { return getInt(findColumn(c)); }
    public long getLong(String c) throws SQLException { return getLong(findColumn(c)); }
    public boolean getBoolean(String c) throws SQLException { return getBoolean(findColumn(c)); }
    public double getDouble(String c) throws SQLException { return getDouble(findColumn(c)); }
    public float getFloat(String c) throws SQLException { return getFloat(findColumn(c)); }
    public byte[] getBytes(String c) throws SQLException { return getBytes(findColumn(c)); }
    public Date getDate(String c) throws SQLException { return getDate(findColumn(c)); }
    public Time getTime(String c) throws SQLException { return getTime(findColumn(c)); }
    public Timestamp getTimestamp(String c) throws SQLException { return getTimestamp(findColumn(c)); }
    public Date getDate(String c, Calendar k) throws SQLException { return getDate(findColumn(c)); }
    public Time getTime(String c, Calendar k) throws SQLException { return getTime(findColumn(c)); }
    public Timestamp getTimestamp(String c, Calendar k) throws SQLException { return getTimestamp(findColumn(c), k); }
    public Object getObject(String c) throws SQLException { return getObject(findColumn(c)); }
    public Object getObject(String c, Class<?> type) throws SQLException { return getObject(findColumn(c), type); }
    public InputStream getBinaryStream(String c) throws SQLException { return getBinaryStream(findColumn(c)); }
    public Reader getCharacterStream(String c) throws SQLException { return getCharacterStream(findColumn(c)); }

    public ResultSetMetaData getMetaData() throws SQLException {
        check();
        return Shim.lenient(ResultSetMetaData.class, new Description(columns));
    }

    public boolean isBeforeFirst() throws SQLException {
        // Never true without rows, which only a result that keeps them can tell in advance.
        if (scroll) load(1);
        return row == 0 && !ended && !(scroll && page.isEmpty());
    }


    public boolean isFirst() { return row == 1 && !ended; }
    public boolean isAfterLast() { return ended && row > 0; }
    public int getRow() { return ended ? 0 : row; }
    public int getType() { return scroll ? ResultSet.TYPE_SCROLL_INSENSITIVE : ResultSet.TYPE_FORWARD_ONLY; }
    public int getConcurrency() { return ResultSet.CONCUR_READ_ONLY; }
    public int getHoldability() { return ResultSet.HOLD_CURSORS_OVER_COMMIT; }
    public int getFetchDirection() { return ResultSet.FETCH_FORWARD; }
    public void setFetchDirection(int direction) {}
    public int getFetchSize() { return 0; }
    public void setFetchSize(int rows) {}
    public SQLWarning getWarnings() { return null; }
    public void clearWarnings() {}
    public boolean rowUpdated() { return false; }
    public boolean rowInserted() { return false; }
    public boolean rowDeleted() { return false; }
    public java.sql.Statement getStatement() { return query == null ? null : query.proxy(); }
    public boolean isClosed() { return closed; }

    public void close() {
        if (closed) return;
        closed = true;
        page = List.of();
        if (query != null) query.completed();
    }

    /** java.sql.ResultSetMetaData. */
    static final class Description {
        private final Column[] columns;

        Description(Column[] columns) {
            this.columns = columns;
        }

        private Column at(int i) throws SQLException {
            if (i < 1 || i > columns.length) throw new SQLException("There is no column " + i);
            return columns[i - 1];
        }

        public int getColumnCount() { return columns.length; }
        public String getColumnName(int i) throws SQLException { return at(i).name; }
        public String getColumnLabel(int i) throws SQLException { return at(i).name; }
        public int getColumnType(int i) throws SQLException { return at(i).sqlType(); }
        public String getColumnTypeName(int i) throws SQLException { return at(i).typeName(); }
        public String getColumnClassName(int i) throws SQLException { return at(i).javaClass().getName(); }
        public int getPrecision(int i) throws SQLException { return at(i).size() == Integer.MAX_VALUE ? 0 : at(i).size(); }
        public int getScale(int i) throws SQLException { return at(i).scale; }
        public int getColumnDisplaySize(int i) throws SQLException { return at(i).size(); }
        public int isNullable(int i) { return ResultSetMetaData.columnNullableUnknown; }
        public boolean isReadOnly(int i) { return true; }
        public boolean isSearchable(int i) { return true; }
        public boolean isCaseSensitive(int i) throws SQLException { return at(i).type == Column.TEXT; }
        public boolean isSigned(int i) throws SQLException { return at(i).type >= Column.INT16 && at(i).type <= Column.DECIMAL; }
    }
}
