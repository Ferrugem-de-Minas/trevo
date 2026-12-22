package io.github.ferrugemdeminas.trevo;

import java.io.DataInputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;

/** A column of a result. The codes are the ones in src/protocol.rs. */
final class Column {
    static final int BOOL = 1, INT16 = 2, INT32 = 3, INT64 = 4, FLOAT32 = 5, FLOAT64 = 6, DECIMAL = 7, DATE = 8, TIME = 9,
            TIMESTAMP = 10, TIMESTAMP_TZ = 11, TEXT = 12, BINARY = 13;

    final String name;
    final int type;
    final int precision;
    final int scale;

    Column(String name, int type, int precision, int scale) {
        this.name = name;
        this.type = type;
        this.precision = precision;
        this.scale = scale;
    }

    static Column text(String name) {
        return new Column(name, TEXT, 0, 0);
    }

    static Column integer(String name) {
        return new Column(name, INT32, 0, 0);
    }

    static Column read(DataInputStream in) throws IOException {
        return new Column(Wire.text(in), in.readUnsignedByte(), in.readUnsignedByte(), in.readByte());
    }

    int sqlType() {
        switch (type) {
            case BOOL: return Types.BOOLEAN;
            case INT16: return Types.SMALLINT;
            case INT32: return Types.INTEGER;
            case INT64: return Types.BIGINT;
            case FLOAT32: return Types.REAL;
            case FLOAT64: return Types.DOUBLE;
            case DECIMAL: return Types.DECIMAL;
            case DATE: return Types.DATE;
            case TIME: return Types.TIME;
            case TIMESTAMP: return Types.TIMESTAMP;
            case TIMESTAMP_TZ: return Types.TIMESTAMP_WITH_TIMEZONE;
            case BINARY: return Types.VARBINARY;
            default: return Types.VARCHAR;
        }
    }

    String typeName() {
        switch (type) {
            case BOOL: return "BOOLEAN";
            case INT16: return "SMALLINT";
            case INT32: return "INTEGER";
            case INT64: return "BIGINT";
            case FLOAT32: return "REAL";
            case FLOAT64: return "DOUBLE";
            case DECIMAL: return "DECIMAL";
            case DATE: return "DATE";
            case TIME: return "TIME";
            case TIMESTAMP: return "TIMESTAMP";
            case TIMESTAMP_TZ: return "TIMESTAMP WITH TIME ZONE";
            case BINARY: return "VARBINARY";
            default: return "VARCHAR";
        }
    }

    Class<?> javaClass() {
        switch (type) {
            case BOOL: return Boolean.class;
            case INT16:
            case INT32: return Integer.class;
            case INT64: return Long.class;
            case FLOAT32: return Float.class;
            case FLOAT64: return Double.class;
            case DECIMAL: return BigDecimal.class;
            case DATE: return java.sql.Date.class;
            case TIME: return java.sql.Time.class;
            case TIMESTAMP:
            case TIMESTAMP_TZ: return java.sql.Timestamp.class;
            case BINARY: return byte[].class;
            default: return String.class;
        }
    }

    int size() {
        switch (type) {
            case BOOL: return 1;
            case INT16: return 5;
            case INT32: return 10;
            case INT64: return 19;
            case FLOAT32: return 7;
            case FLOAT64: return 15;
            case DECIMAL: return precision;
            case DATE: return 10;
            case TIME: return 15;
            case TIMESTAMP: return 26;
            case TIMESTAMP_TZ: return 29;
            default: return Integer.MAX_VALUE;
        }
    }

    Object value(DataInputStream in) throws IOException {
        switch (type) {
            case BOOL: return in.readByte() != 0;
            case INT16: return (int) in.readShort();
            case INT32: return in.readInt();
            case INT64: return in.readLong();
            case FLOAT32: return in.readFloat();
            case FLOAT64: return in.readDouble();
            case DECIMAL: return new BigDecimal(Wire.text(in));
            case DATE: return LocalDate.ofEpochDay(in.readInt());
            case TIME: return LocalTime.ofNanoOfDay(in.readLong() * 1000);
            case TIMESTAMP: return LocalDateTime.ofInstant(instant(in.readLong()), ZoneOffset.UTC);
            case TIMESTAMP_TZ: return instant(in.readLong());
            case BINARY: return Wire.bytes(in);
            default: return Wire.text(in);
        }
    }

    private static Instant instant(long micros) {
        return Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1000);
    }
}
