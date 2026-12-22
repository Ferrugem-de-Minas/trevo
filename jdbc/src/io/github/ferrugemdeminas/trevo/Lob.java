package io.github.ferrugemdeminas.trevo;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.sql.Blob;
import java.sql.NClob;
import java.sql.SQLException;
import java.util.Arrays;

/** java.sql.Blob and java.sql.Clob, whole in memory. Positions start at 1. */
final class Lob {
    private Lob() {}

    static Blob blob(byte[] value) {
        return Shim.of(Blob.class, new Bytes(value));
    }

    static NClob clob(String value) {
        return Shim.of(NClob.class, new Text(value));
    }

    static byte[] read(InputStream in, long length) throws SQLException {
        if (in == null) return null;
        try {
            return in.readNBytes((int) Math.min(length, Integer.MAX_VALUE));
        } catch (IOException e) {
            throw new SQLException("Can't read the value of the parameter", e);
        }
    }

    static String read(Reader in, long length) throws SQLException {
        if (in == null) return null;
        try {
            StringBuilder out = new StringBuilder();
            char[] buffer = new char[8192];
            for (int n; length > 0 && (n = in.read(buffer, 0, (int) Math.min(length, buffer.length))) > 0; length -= n) out.append(buffer, 0, n);
            return out.toString();
        } catch (IOException e) {
            throw new SQLException("Can't read the value of the parameter", e);
        }
    }

    private static int start(long position, long size) throws SQLException {
        if (position < 1 || position > size + 1) throw new SQLException("The position " + position + " is outside the value");
        return (int) (position - 1);
    }

    static final class Bytes {
        private byte[] value;

        Bytes(byte[] value) {
            this.value = value;
        }

        public long length() { return value.length; }
        public InputStream getBinaryStream() { return new ByteArrayInputStream(value); }
        public InputStream getBinaryStream(long position, long length) throws SQLException {
            return new ByteArrayInputStream(getBytes(position, (int) length));
        }

        public byte[] getBytes(long position, int length) throws SQLException {
            int from = start(position, value.length);
            return Arrays.copyOfRange(value, from, from + Math.min(length, value.length - from));
        }

        public int setBytes(long position, byte[] bytes) throws SQLException {
            int from = start(position, value.length);
            value = Arrays.copyOf(value, Math.max(value.length, from + bytes.length));
            System.arraycopy(bytes, 0, value, from, bytes.length);
            return bytes.length;
        }

        public void truncate(long length) { value = Arrays.copyOf(value, (int) Math.min(length, value.length)); }
        public void free() { value = new byte[0]; }
    }

    static final class Text {
        private String value;

        Text(String value) {
            this.value = value;
        }

        public long length() { return value.length(); }
        public Reader getCharacterStream() { return new StringReader(value); }
        public Reader getCharacterStream(long position, long length) throws SQLException {
            return new StringReader(getSubString(position, (int) length));
        }
        public InputStream getAsciiStream() { return new ByteArrayInputStream(value.getBytes(StandardCharsets.US_ASCII)); }

        public String getSubString(long position, int length) throws SQLException {
            int from = start(position, value.length());
            return value.substring(from, from + Math.min(length, value.length() - from));
        }

        public long position(String search, long from) throws SQLException {
            int found = value.indexOf(search, start(from, value.length()));
            return found < 0 ? -1 : found + 1;
        }

        public int setString(long position, String text) throws SQLException {
            int from = start(position, value.length());
            value = value.substring(0, from) + text + value.substring(Math.min(value.length(), from + text.length()));
            return text.length();
        }

        public void truncate(long length) { value = value.substring(0, (int) Math.min(length, value.length())); }
        public void free() { value = ""; }
        @Override
        public String toString() { return value; }
    }
}
