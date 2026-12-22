import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.*;
import java.time.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Properties;

/** Uses the driver only through JDBC, against the databases of dev/docker-compose.yml. Run by jdbc/test.sh. */
public class DriverTest {
    interface Code {
        void run() throws Exception;
    }

    static void equal(Object expected, Object actual) {
        if (!Objects.equals(expected, actual)) throw new AssertionError("expected " + expected + " but got " + actual);
    }

    static void fails(String part, Code code) throws Exception {
        try {
            code.run();
        } catch (SQLException e) {
            if (!String.valueOf(e.getMessage()).contains(part)) throw new AssertionError("expected an error with \"" + part + "\"", e);
            return;
        }
        throw new AssertionError("expected an error with \"" + part + "\"");
    }

    static String rows(ResultSet r, String... columns) throws SQLException {
        List<String> out = new ArrayList<>();
        while (r.next()) {
            List<String> row = new ArrayList<>();
            for (String c : columns) row.add(r.getString(c));
            out.add(String.join("|", row));
        }
        return String.join(" ", out);
    }

    static void test(String name, Code code) throws Exception {
        long start = System.nanoTime();
        code.run();
        System.out.printf("ok  %-28s %d ms%n", name, (System.nanoTime() - start) / 1_000_000);
    }

    public static void main(String[] args) throws Exception {
        String url = "jdbc:trevo:" + Path.of("dev/trevo.toml").toAbsolutePath();
        try (Connection c = DriverManager.getConnection(url)) {
            test("types", () -> types(c));
            test("metadata", () -> metadata(c));
            test("parameters", () -> parameters(c));
            test("paging and max rows", () -> paging(c));
            test("cancel and timeout", () -> cancel(c));
            test("read only", () -> {
                equal(true, c.isReadOnly());
                fails("only reads", () -> c.createStatement().executeUpdate("delete from vendas.vazia"));
                fails("not supported", () -> c.createStatement().execute("delete from vendas.vazia"));
            });
            test("session", () -> session(c));
        }
        test("properties", DriverTest::properties);
        test("engine crash", () -> crash(url));
    }

    static void types(Connection c) throws Exception {
        try (Statement s = c.createStatement(); ResultSet r = s.executeQuery("select * from vendas.tipos order by id")) {
            equal(s, r.getStatement());
            equal(true, r.next());
            equal(true, r.getObject("b"));
            equal(7, r.getObject("i2"));
            equal(9007199254740993L, r.getObject("i8"));
            equal("9007199254740993", r.getString("i8"));
            fails("Can't read the value", () -> r.getInt("i8"));
            equal(0.1f, r.getObject("f4"));
            equal(0.1, r.getDouble("f4"));
            equal(new BigDecimal("12.34"), r.getBigDecimal("n"));
            equal(new BigDecimal("0.33333333333333333333"), r.getObject("livre"));
            equal(Date.valueOf("2026-02-28"), r.getDate("d"));
            equal(LocalTime.parse("13:14:15.123456"), r.getObject("t", LocalTime.class));
            equal(Timestamp.valueOf("2026-02-28 13:14:15.123456"), r.getObject("ts"));
            equal(Timestamp.from(Instant.parse("2026-02-28T13:14:15.123456Z")), r.getObject("tz"));
            equal(OffsetDateTime.parse("2026-02-28T13:14:15.123456Z"), r.getObject("tz", OffsetDateTime.class));
            equal("2026-02-28 13:14:15.123456+00", r.getString("tz"));
            equal("Ação d'água \\ 100%", r.getString("txt"));
            equal(2, r.getBytes("bin").length);
            equal(java.util.UUID.fromString("0b8a3f0e-1111-4222-8333-444455556666"), r.getObject("u", java.util.UUID.class));
            ResultSetMetaData m = r.getMetaData();
            equal(Types.DECIMAL, m.getColumnType(r.findColumn("n")));
            equal(2, m.getScale(r.findColumn("n")));
            equal("java.sql.Timestamp", m.getColumnClassName(r.findColumn("ts")));
            r.next();
            equal(true, Double.isNaN(r.getDouble("f8")));
            equal(Timestamp.valueOf("1969-12-31 23:59:59.999999"), r.getTimestamp("ts"));
            r.next();
            for (int i = 2; i <= m.getColumnCount(); i++) {
                equal(null, r.getObject(i));
                equal(true, r.wasNull());
            }
            equal(0, r.getInt("i8"));
            equal(false, r.next());
            fails("no current row", () -> r.getInt(1));
        }
    }

    static void metadata(Connection c) throws Exception {
        DatabaseMetaData m = c.getMetaData();
        equal("crm crm_maria eventos metas vendas", rows(m.getCatalogs(), "TABLE_CAT"));
        equal("Arquivo|vendas public|vendas", rows(m.getSchemas("vendas", null), "TABLE_SCHEM", "TABLE_CATALOG"));
        equal("pedidos|TABLE pedidos_recentes|VIEW", rows(m.getTables("vendas", "public", "pedidos%", null), "TABLE_NAME", "TABLE_TYPE"));
        equal("pedidos", rows(m.getTables("vendas", "%", "pedidos%", new String[] {"TABLE"}), "TABLE_NAME"));
        equal("", rows(m.getTables("vendas", "public", "pedidos\\_", null), "TABLE_NAME"));
        equal("id|-5|bigint|1|NO cliente_id|4|integer|2|NO chave|12|uuid|3|NO total|3|numeric(12,2)|4|NO criado|2014|timestamp with time zone|5|NO",
                rows(m.getColumns("vendas", "public", "pedidos", "%"), "COLUMN_NAME", "DATA_TYPE", "TYPE_NAME", "ORDINAL_POSITION", "IS_NULLABLE"));
        for (String[] t : new String[][] {{"vendas", "public", "pedidos", "id"}, {"crm", "crm", "clientes", "id"}, {"metas", "main", "metas", "cliente_id"}}) {
            equal(t[3] + "|1", rows(m.getPrimaryKeys(t[0], t[1], t[2]), "COLUMN_NAME", "KEY_SEQ"));
        }
        equal("", rows(m.getIndexInfo("vendas", "public", "pedidos", false, true)));
        equal("", rows(m.getImportedKeys("vendas", "public", "pedidos")));
        equal(13, rows(m.getTypeInfo(), "DATA_TYPE").split(" ").length);
        equal("\"", m.getIdentifierQuoteString());
        equal(false, m.supportsStoredProcedures());
    }

    static void parameters(Connection c) throws Exception {
        String sql = "select '?' as \"a?\", /* ? /* ? */ */ count(*) n from vendas.tipos -- ?\n where txt = ? and i8 = ? and n = ? and d = ? and ts = ? and tz = ? and b = ? and u = ?";
        try (PreparedStatement p = c.prepareStatement(sql)) {
            fails("The parameter 1 has no value", p::executeQuery);
            p.setString(1, "Ação d'água \\ 100%");
            p.setLong(2, 9007199254740993L);
            p.setBigDecimal(3, new BigDecimal("12.34"));
            p.setDate(4, Date.valueOf("2026-02-28"));
            p.setObject(5, LocalDateTime.parse("2026-02-28T13:14:15.123456"));
            p.setObject(6, OffsetDateTime.parse("2026-02-28T10:14:15.123456-03:00"));
            p.setBoolean(7, true);
            p.setString(8, "0b8a3f0e-1111-4222-8333-444455556666");
            equal("?|1", rows(p.executeQuery(), "a?", "n"));
            // A value is always a value, never SQL.
            p.setString(1, "' or '1'='1");
            equal("?|0", rows(p.executeQuery(), "a?", "n"));
            p.setNull(1, Types.VARCHAR);
            equal("?|0", rows(p.executeQuery(), "a?", "n"));
            fails("There is no parameter 9", () -> p.setInt(9, 1));
        }
        try (PreparedStatement p = c.prepareStatement("select nome from crm.clientes where id = ?")) {
            p.setInt(1, 3);
            equal("José", rows(p.executeQuery(), "nome"));
        }
    }

    static void paging(Connection c) throws Exception {
        try (Statement s = c.createStatement()) {
            ResultSet r = s.executeQuery("select id from vendas.pedidos order by id");
            long expected = 0;
            while (r.next()) equal(++expected, r.getLong(1));
            equal(300000L, expected);
            s.setMaxRows(5);
            int n = 0;
            for (r = s.executeQuery("select * from vendas.pedidos"); r.next(); ) n++;
            equal(5, n);
            equal(true, s.executeQuery("explain select * from vendas.pedidos").next());
            ResultSet old = s.executeQuery("select 1");
            s.executeQuery("select 2");
            fails("closed", old::next);
        }
    }

    static void cancel(Connection c) throws Exception {
        String slow = "select * from remote('vendas', 'select pg_sleep(60)::text as x')";
        try (Statement s = c.createStatement(); Statement other = c.createStatement()) {
            new Thread(() -> {
                try {
                    Thread.sleep(500);
                    s.cancel();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }).start();
            long start = System.nanoTime();
            fails("query canceled", () -> s.executeQuery(slow).next());
            s.setQueryTimeout(1);
            fails("timeout", () -> s.executeQuery(slow).next());
            equal(true, System.nanoTime() - start < 5_000_000_000L);
            // The statement and the connection go on working.
            equal(true, s.executeQuery("select 1").next());
            equal(true, other.executeQuery("select 1").next());
        }
    }

    static void session(Connection c) throws Exception {
        equal(true, c.isValid(2));
        equal(null, c.getWarnings());
        c.setAutoCommit(false);
        c.commit();
        c.setCatalog("crm");
        c.setSchema("crm");
        equal("crm", c.getCatalog());
        try (Statement s = c.createStatement()) {
            equal("4", rows(s.executeQuery("select count(*) n from clientes"), "n"));
        }
        c.setCatalog(null);
        c.setSchema(null);
        equal(null, c.getCatalog());
        fails("does not support", () -> c.prepareCall("x"));
        equal(true, c.unwrap(Connection.class) == c);
    }

    static void properties() throws Exception {
        fails("No database configured", () -> DriverManager.getConnection("jdbc:trevo:"));
        fails("can't read /nada.toml", () -> DriverManager.getConnection("jdbc:trevo:/nada.toml"));
        Properties p = new Properties();
        p.setProperty("source.a", "sqlite:dev/metas.sqlite");
        p.setProperty("source.fora", "postgres://u:segredo@127.0.0.1:1/x");
        Connection c = DriverManager.getConnection("jdbc:trevo:", p);
        equal(true, c.getWarnings().getMessage().contains("fora"));
        equal(false, c.getWarnings().getMessage().contains("segredo"));
        equal("3", rows(c.createStatement().executeQuery("select count(*) n from a.metas"), "n"));
        c.close();
        equal(true, c.isClosed());
        fails("closed", c::createStatement);
        p.remove("source.a");
        fails("no source is available", () -> DriverManager.getConnection("jdbc:trevo:", p));
    }

    static void crash(String url) throws Exception {
        List<ProcessHandle> before = ProcessHandle.current().children().toList();
        Connection c = DriverManager.getConnection(url);
        ProcessHandle engine = ProcessHandle.current().children().filter(h -> !before.contains(h)).findFirst().orElseThrow();
        Statement s = c.createStatement();
        engine.destroyForcibly();
        fails("engine stopped", () -> s.executeQuery("select 1"));
        equal(false, c.isValid(2));
        s.close();
        c.close();
    }
}
