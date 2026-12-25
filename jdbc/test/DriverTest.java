import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.*;
import java.time.*;
import io.github.ferrugemdeminas.trevo.Relation;
import io.github.ferrugemdeminas.trevo.Step;
import io.github.ferrugemdeminas.trevo.TrevoConnection;
import io.github.ferrugemdeminas.trevo.TrevoDataSource;
import io.github.ferrugemdeminas.trevo.TrevoStatement;
import io.github.ferrugemdeminas.trevo.function.AggregateFunction;
import io.github.ferrugemdeminas.trevo.function.RowFunction;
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
            test("every value as a parameter", () -> everyParameter(c));
            test("paging and max rows", () -> paging(c));
            test("going back", () -> scroll(c));
            test("cancel and timeout", () -> cancel(c));
            test("read only", () -> {
                equal(true, c.isReadOnly());
                fails("read-only", () -> c.createStatement().executeUpdate("delete from vendas.vazia"));
                fails("only queries", () -> c.createStatement().executeQuery("delete from vendas.vazia"));
                fails("read-only", () -> c.createStatement().executeQuery("delete from vendas.vazia returning id"));
            });
            test("session", () -> session(c));
            test("sources at run time", () -> sources(c));
            test("relations", () -> relations(c));
            test("progress", () -> progress(c));
        }
        test("tables of the program", DriverTest::given);
        test("properties", DriverTest::properties);
        test("functions in Java", DriverTest::functions);
        test("writes", DriverTest::writes);
        test("data source and pool", DriverTest::pool);
        // The JAR of H2, which test.sh downloads.
        String h2 = System.getProperty("h2");
        if (h2 != null) test("bridge", () -> bridge(h2));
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
        equal("crm crm_maria eventos loja metas vendas", rows(m.getCatalogs(), "TABLE_CAT"));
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

    /** What was read goes back as a parameter, and is still the same. */
    static void everyParameter(Connection c) throws Exception {
        int checked = 0;
        for (String table : new String[] {"vendas.tipos", "crm.tipos", "crm_maria.tipos", "eventos.tipos"}) {
            List<Object[]> all = new ArrayList<>();
            List<String> names = new ArrayList<>();
            try (Statement s = c.createStatement(); ResultSet r = s.executeQuery("select * from " + table)) {
                ResultSetMetaData m = r.getMetaData();
                for (int i = 1; i <= m.getColumnCount(); i++) names.add(m.getColumnName(i));
                while (r.next()) {
                    for (String name : names) {
                        Object value = r.getObject(name);
                        // The class of JDBC for a time has no microseconds.
                        if (value instanceof java.sql.Time) value = r.getObject(name, java.time.LocalTime.class);
                        // 0.1 is another number with fewer bits, and nothing is equal to NaN.
                        boolean odd = value instanceof Float || value instanceof Double && ((Double) value).isNaN();
                        if (value != null && !odd) all.add(new Object[] {name, r.getInt("id"), value});
                    }
                }
            }
            for (Object[] one : all) {
                String x = "x.\"" + one[0] + "\"";
                String sql = "select ? as sent, coalesce(?, " + x + ") as same, max(?) as most, count(*) as n, count(nullif(?, " + x + ")) as other from "
                    + table + " x where x.id = ? and " + x + " = ? and ? in (" + x + ") group by " + x;
                try (PreparedStatement p = c.prepareStatement(sql)) {
                    for (int i = 1; i <= 7; i++) p.setObject(i, i == 5 ? one[1] : one[2]);
                    ResultSet r = p.executeQuery();
                    if (!r.next()) throw new AssertionError(table + "." + one[0] + " = " + one[2] + " finds nothing");
                    for (String name : new String[] {"sent", "same", "most"}) {
                        Object back = one[2] instanceof java.time.LocalTime ? r.getObject(name, java.time.LocalTime.class) : r.getObject(name);
                        String got = text(back);
                        if (!text(one[2]).equals(got)) throw new AssertionError(table + "." + one[0] + ": " + text(one[2]) + " came back as " + got);
                    }
                    equal("1|0", r.getString("n") + "|" + r.getString("other"));
                    checked++;
                } catch (SQLException e) {
                    throw new AssertionError(table + "." + one[0] + " = " + text(one[2]), e);
                }
            }
        }
        if (checked < 80) throw new AssertionError("only " + checked);
        moments(c);
    }

    /** The hour of the clock with a column without a time zone, and the instant with one that has it. */
    static void moments(Connection c) throws Exception {
        java.util.TimeZone before = java.util.TimeZone.getDefault();
        try {
            for (String zone : new String[] {"America/Sao_Paulo", "UTC", "Asia/Kolkata"}) {
                java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone(zone));
                Timestamp instant = Timestamp.from(Instant.parse("2026-02-28T13:14:15.123456Z"));
                Timestamp clock = Timestamp.valueOf("2026-02-28 13:14:15.123456");
                java.util.Calendar utc = java.util.Calendar.getInstance(java.util.TimeZone.getTimeZone("UTC"));
                equal("1", moment(c, "tz = ?", p -> p.setTimestamp(1, instant)));
                equal("1", moment(c, "ts = ?", p -> p.setTimestamp(1, clock)));
                equal("1", moment(c, "tz = ?", p -> p.setTimestamp(1, instant, utc)));
                equal("1", moment(c, "ts = ?", p -> p.setTimestamp(1, instant, utc)));
                equal("1", moment(c, "date_trunc('second', tz) = date_trunc('second', cast(? as timestamptz))",
                    p -> p.setObject(1, new java.util.Date(instant.getTime()))));
                equal("1", moment(c, "date_trunc('second', ts) = date_trunc('second', ?)", p -> p.setObject(1, new java.util.Date(clock.getTime()))));
            }
        } finally {
            java.util.TimeZone.setDefault(before);
        }
    }

    interface Setter { void set(PreparedStatement p) throws SQLException; }

    static String moment(Connection c, String condition, Setter setter) throws SQLException {
        try (PreparedStatement p = c.prepareStatement("select count(*) from vendas.tipos where " + condition)) {
            setter.set(p);
            ResultSet r = p.executeQuery();
            r.next();
            return r.getString(1);
        }
    }

    /** A number is the same with more zeros, and bytes don't know how to compare themselves. */
    static String text(Object value) {
        if (value instanceof byte[]) return java.util.Arrays.toString((byte[]) value);
        if (value instanceof BigDecimal) return ((BigDecimal) value).stripTrailingZeros().toPlainString();
        if (value instanceof Number && !(value instanceof Double)) return new BigDecimal(value.toString()).stripTrailingZeros().toPlainString();
        return String.valueOf(value);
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

    static void scroll(Connection c) throws Exception {
        equal(true, c.getMetaData().supportsResultSetType(ResultSet.TYPE_SCROLL_INSENSITIVE));
        // Several pages, so that going to the end has to fetch them.
        String sql = "select id from vendas.pedidos where id <= 20000 order by id";
        try (Statement s = c.createStatement(ResultSet.TYPE_SCROLL_INSENSITIVE, ResultSet.CONCUR_READ_ONLY); ResultSet r = s.executeQuery(sql)) {
            equal(ResultSet.TYPE_SCROLL_INSENSITIVE, r.getType());
            equal(ResultSet.TYPE_SCROLL_INSENSITIVE, s.getResultSetType());
            equal(true, r.isBeforeFirst());
            equal(false, r.previous());
            equal(true, r.next() && r.isFirst() && r.next());
            equal(2, r.getInt(1));
            equal(true, r.previous());
            equal(1, r.getInt(1));
            equal(true, r.last() && r.isLast());
            equal(20000, r.getInt(1));
            equal(20000, r.getRow());
            equal(false, r.next());
            equal(true, r.isAfterLast());
            equal(0, r.getRow());
            fails("", () -> r.getInt(1));
            equal(true, r.previous());
            equal(20000, r.getInt(1));
            equal(true, r.absolute(9000) && r.relative(-1000));
            equal(8000, r.getInt(1));
            equal(true, r.absolute(-1));
            equal(20000, r.getInt(1));
            equal(false, r.absolute(20001));
            equal(true, r.isAfterLast());
            equal(false, r.absolute(-20001));
            equal(true, r.isBeforeFirst());
            r.afterLast();
            int count = 0;
            for (int expected = 20000; r.previous(); expected--, count++) equal(expected, r.getInt(1));
            equal(20000, count);
            equal(true, r.first());
            equal(1, r.getInt(1));
            equal(false, r.relative(Integer.MIN_VALUE));
        }
        try (PreparedStatement s = c.prepareStatement("select id from vendas.pedidos where id < ?", ResultSet.TYPE_SCROLL_INSENSITIVE, ResultSet.CONCUR_READ_ONLY)) {
            s.setInt(1, -1);
            try (ResultSet r = s.executeQuery()) {
                equal(false, r.first() || r.last() || r.isBeforeFirst() || r.isAfterLast() || r.next());
            }
        }
        try (Statement s = c.createStatement(); ResultSet r = s.executeQuery("select 1")) {
            equal(ResultSet.TYPE_FORWARD_ONLY, r.getType());
            fails("TYPE_SCROLL_INSENSITIVE", r::previous);
        }
    }

    /** What its arguments are, or an error when the first is negative. */
    public static class Describe implements RowFunction {
        public Object call(Object... arguments) {
            if (arguments.length > 0 && arguments[0] instanceof Long && (Long) arguments[0] < 0) throw new IllegalArgumentException("negative");
            StringBuilder out = new StringBuilder();
            for (Object a : arguments) out.append(a == null ? "null" : a.getClass().getSimpleName() + "=" + a).append(' ');
            return out.toString().strip();
        }
    }

    public static class Same implements RowFunction {
        public Object call(Object... arguments) { return arguments[0]; }
    }

    public static class Median implements AggregateFunction {
        private final List<BigDecimal> all = new ArrayList<>();

        public void add(Object value) {
            if (value != null) all.add(new BigDecimal(value.toString()));
        }

        public Object result() {
            all.sort(null);
            return all.isEmpty() ? null : all.get(all.size() / 2);
        }
    }

    static void functions() throws Exception {
        String here = Path.of(DriverTest.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        Properties p = new Properties();
        p.setProperty("source.metas", "sqlite:" + Path.of("dev/metas.sqlite").toAbsolutePath());
        String[][] all = {{"what", "Describe", "text"}, {"day", "Same", "date"}, {"moment", "Same", "timestamp"}, {"amount", "Same", "decimal(10,2)"},
            {"number", "Same", "int"}, {"median", "Median", "decimal(10, 2)"}, {"absent", "Absent", "int"}};
        for (String[] f : all) {
            p.setProperty("function." + f[0] + ".class", "DriverTest$" + f[1]);
            p.setProperty("function." + f[0] + ".jar", here);
            p.setProperty("function." + f[0] + ".returns", f[2]);
        }
        p.setProperty("function.median.aggregate", "true");
        try (Connection c = DriverManager.getConnection("jdbc:trevo:", p); Statement s = c.createStatement()) {
            String sql = "select what(1, 'é', 1.5, true, null, date '2026-02-28', timestamp '2026-02-28 13:14:15.123456')";
            try (ResultSet r = s.executeQuery(sql)) {
                r.next();
                equal("Long=1 String=é BigDecimal=1.5 Boolean=true null LocalDate=2026-02-28 LocalDateTime=2026-02-28T13:14:15.123456",
                        r.getString(1).replace("Double", "BigDecimal"));
            }
            sql = "select day(date '1900-01-01') a, moment(timestamp '1969-12-31 23:59:59.999999') b, amount(12.34) c, number(null) d, number(7) e";
            equal("1900-01-01|1969-12-31 23:59:59.999999|12.34|null|7", rows(s.executeQuery(sql), "a", "b", "c", "d", "e"));
            sql = "select v % 2 g, median(v) m, median(v) filter (where v > 100) n from generate_series(1, 9) t(v) group by 1 order by 1";
            equal("0|6.00|null 1|5.00|null", rows(s.executeQuery(sql), "g", "m", "n"));
            equal("null", rows(s.executeQuery("select median(v) m from generate_series(1, 9) t(v) where v > 10"), "m"));
            // More rows than a batch.
            equal("100000", rows(s.executeQuery("select count(*) n from generate_series(1, 100000) t(v) where number(v) = v"), "n"));
            fails("negative", () -> s.executeQuery("select what(v) from generate_series(-1, 1) t(v)").next());
            fails("not of the type", () -> s.executeQuery("select day('x')").next());
            fails("not of the type", () -> s.executeQuery("select number(1.5)").next());
            fails("no class", () -> s.executeQuery("select absent(1)").next());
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

    static void sources(Connection c) throws Exception {
        TrevoConnection t = c.unwrap(TrevoConnection.class);
        t.putSource("outra", "sqlite:dev/metas.sqlite");
        equal("3", rows(c.createStatement().executeQuery("select count(*) n from outra.metas"), "n"));
        equal("metas", rows(c.getMetaData().getTables("outra", null, "metas", null), "TABLE_NAME"));
        t.refresh("outra");
        fails("source nova", () -> t.putSource("nova", "sqlite:/nada/x.sqlite"));
        equal(true, t.removeSource("outra"));
        equal(false, t.removeSource("outra"));
        equal("", rows(c.getMetaData().getTables("outra", null, null, null), "TABLE_NAME"));
    }

    static void relations(Connection c) throws Exception {
        TrevoConnection t = c.unwrap(TrevoConnection.class);
        Relation orders = t.table("vendas.pedidos").as("p").where("p.id <= ?", 1000);
        Relation joined = orders.join(t.table("crm.clientes").as("c"), "c.id = p.cliente_id and c.id < ?", 3);
        Relation cities = joined.groupBy("c.id").select("c.id", "count(*) as n");
        String written = "select c.id, count(*) as n from vendas.pedidos p join crm.clientes c on c.id = p.cliente_id"
                + " where p.id <= 1000 and c.id < 3 group by c.id";
        for (Boolean there : new Boolean[] {null, true, false}) {
            equal(rows(c.createStatement().executeQuery(written + " order by 1"), "id", "n"),
                    rows(cities.orderBy("c.id").runAtSource(there).execute(), "id", "n"));
        }
        // Each step leaves the one before it as it was.
        equal("1000", rows(orders.select("count(*) as n").execute(), "n"));
        equal("3 4", rows(orders.orderBy("p.id").limit(4).where("p.id > 2").select("p.id").orderBy("p.id").execute(), "id"));
        equal("5", rows(orders.orderBy("p.id").offset(4).limit(1).select("p.id").execute(), "id"));
        equal("1 1", rows(orders.where("p.id = ?", 1).unionAll(t.query("select * from vendas.pedidos where id = ?;", 1)).select("id").execute(), "id"));
        equal("2", rows(t.query("select 1 as a").join(t.query("select 1 as b"), "a = b").leftJoin(t.query("select 2 as d"), "a = d")
                .where("d is null").select("a + b as n").execute(), "n"));
        String there = String.valueOf(t.table("vendas.pedidos").groupBy("cliente_id").select("cliente_id", "count(*)").plan());
        equal(false, there.contains("Aggregate"));
        List<Step> plan = t.table("vendas.pedidos").groupBy("cliente_id").select("cliente_id", "count(*)").runAtSource(false).plan();
        equal(true, plan.toString().contains("Aggregate"));
        Step last = plan.get(plan.size() - 1);
        equal(true, last.name().startsWith("reading vendas") && last.rows() > 1000 && last.depth() > 0);
        fails("has 1 parameters, and 0", () -> t.plan("select ?"));
        fails("nada", () -> t.table("vendas.nada").execute());
    }

    static void progress(Connection c) throws Exception {
        try (Statement s = c.createStatement()) {
            TrevoStatement t = s.unwrap(TrevoStatement.class);
            equal(0, t.progress().size());
            t.setRunAtSource(false);
            ResultSet r = s.executeQuery("select cliente_id, count(*) from vendas.pedidos group by 1");
            while (r.next()) {}
            List<Step> steps = t.progress();
            long read = steps.get(steps.size() - 1).rows();
            equal(rows(c.createStatement().executeQuery("select count(*) n from vendas.pedidos"), "n"), String.valueOf(read));
            // The session's own choice, and how to leave it.
            s.execute("set run_at_source = false");
            t.setRunAtSource(null);
            equal(true, plan(s).contains("Aggregate"));
            s.execute("SET run_at_source TO true;");
            equal(false, plan(s).contains("Aggregate"));
            fails("only knows", () -> s.execute("set nada = 1"));
            fails("can't be", () -> s.execute("set run_at_source = talvez"));
        }
    }

    static String plan(Statement s) throws SQLException {
        return rows(s.executeQuery("explain select cliente_id, count(*) from vendas.pedidos group by 1"), "plan");
    }

    static void given() throws Exception {
        String file = "jdbc:trevo:" + Path.of("dev/trevo.toml").toAbsolutePath();
        try (Connection from = DriverManager.getConnection(file); Connection to = DriverManager.getConnection("jdbc:trevo:empty")) {
            TrevoConnection t = to.unwrap(TrevoConnection.class);
            equal("1", rows(to.createStatement().executeQuery("select 1 n"), "n"));
            String all = "select id, b, i2, livre, i8, f4, f8, n, d, t, ts, tz, txt, bin from TIPOS order by id";
            Statement s = from.createStatement();
            equal(3L, t.putTable("tipos", s.executeQuery(all.replace("TIPOS", "vendas.tipos"))));
            try (ResultSet a = s.executeQuery(all.replace("TIPOS", "vendas.tipos")); ResultSet b = to.createStatement().executeQuery(all.replace("TIPOS", "tipos"))) {
                while (a.next()) {
                    equal(true, b.next());
                    for (int i = 1; i <= a.getMetaData().getColumnCount(); i++) equal(a.getString(i), b.getString(i));
                }
                equal(false, b.next());
            }
            equal("trevo|public|tipos", rows(to.getMetaData().getTables(null, null, "%", null), "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME"));
            long many = t.putTable("Muitos", s.executeQuery("select id, cliente_id from vendas.pedidos where id <= 50000"));
            equal(50000L, many);
            equal("50000", rows(to.createStatement().executeQuery("select count(*) n from \"Muitos\" m left join tipos t on t.id = m.id"), "n"));
            equal(true, t.plan("select * from \"Muitos\"").toString().contains("rows=50000"));
            // The same name again takes the place of the first, and a result that is open goes on.
            ResultSet open = to.createStatement().executeQuery("select id from \"Muitos\"");
            open.next();
            equal(1L, t.putTable("Muitos", s.executeQuery("select 7 as x")));
            int left = 1;
            while (open.next()) left++;
            equal(50000, left);
            equal("7", rows(to.createStatement().executeQuery("select x from \"Muitos\""), "x"));
            equal(0L, t.putTable("vazia", s.executeQuery("select id from vendas.vazia")));
            equal("0", rows(to.createStatement().executeQuery("select count(*) n from vazia"), "n"));
            equal(true, t.removeTable("Muitos"));
            equal(false, t.removeTable("Muitos"));
            fails("Muitos", () -> to.createStatement().executeQuery("select * from \"Muitos\""));
            t.putSource("m", "sqlite:dev/metas.sqlite");
            equal("3", rows(to.createStatement().executeQuery("select count(*) n from m.metas"), "n"));
        }
    }

    static void writes() throws Exception {
        Path file = Files.createTempFile("trevo", ".sqlite");
        Properties p = new Properties();
        p.setProperty("source.a", "sqlite:" + file);
        p.setProperty("source.a.writable", "true");
        p.setProperty("source.metas", "sqlite:dev/metas.sqlite");
        try (Connection c = DriverManager.getConnection("jdbc:trevo:", p); Statement s = c.createStatement()) {
            equal(false, c.isReadOnly());
            s.execute("execute on a create table t (id integer primary key, nome text, dados blob)");
            equal("t", rows(c.getMetaData().getTables("a", null, null, null), "TABLE_NAME"));
            equal(false, s.execute("insert into a.t (id, nome) values (1, 'um'), (2, 'dois')"));
            equal(2, s.getUpdateCount());
            equal(null, s.getResultSet());
            equal(false, s.getMoreResults());
            equal(-1, s.getUpdateCount());
            try (PreparedStatement i = c.prepareStatement("insert into a.t (id, nome, dados) values (?, ?, ?)")) {
                equal(3, i.getParameterMetaData().getParameterCount());
                for (int n = 3; n <= 5; n++) {
                    i.setInt(1, n);
                    i.setClob(2, new java.io.StringReader("n'" + n));
                    Blob blob = c.createBlob();
                    blob.setBytes(1, new byte[] {1, 2, (byte) n});
                    i.setBlob(3, blob);
                    i.addBatch();
                }
                equal("[1, 1, 1]", java.util.Arrays.toString(i.executeBatch()));
            }
            try (ResultSet r = s.executeQuery("select nome, dados from a.t where id = 4")) {
                r.next();
                equal("n'4", r.getClob(1).getSubString(1, 10));
                equal(3L, r.getBlob("dados").length());
                equal((byte) 4, r.getBlob("dados").getBytes(3, 5)[0]);
            }
            equal(5, s.executeUpdate("update a.t set nome = 'x'"));
            s.addBatch("delete from a.t where id = 1");
            s.addBatch("insert into a.t (id) values (2)");
            s.addBatch("delete from a.t");
            fails("Statement 2 of the batch failed", s::executeBatch);
            equal("4", rows(s.executeQuery("select count(*) n from a.t"), "n"));
            fails("only queries", () -> s.executeQuery("delete from a.t"));
            fails("read-only", () -> s.executeUpdate("delete from metas.metas"));
            c.setAutoCommit(false);
            c.rollback();
            String left = "select count(*) n from a.t";
            equal(1, s.executeUpdate("delete from a.t where id = 5"));
            equal("3", rows(s.executeQuery(left), "n"));
            c.rollback();
            equal("4", rows(s.executeQuery(left), "n"));
            equal(1, s.executeUpdate("delete from a.t where id = 5"));
            equal(1, s.executeUpdate("delete from a.t where id = 4"));
            c.commit();
            c.rollback();
            equal("2", rows(s.executeQuery(left), "n"));
            String upsert = "insert into a.t (id, nome) values (?, 'novo') on conflict (id) do update set nome = excluded.nome returning id, nome";
            try (PreparedStatement q = c.prepareStatement(upsert)) {
                q.setInt(1, 90);
                equal("90|novo", rows(q.executeQuery(), "id", "nome"));
                // It is a change, although it gives rows.
                c.rollback();
                equal("0", rows(s.executeQuery("select count(*) n from a.t where id = 90"), "n"));
                q.executeQuery().close();
                fails("use executeQuery", q::executeUpdate);
            }
            equal(true, s.execute("delete from a.t where id = 90 returning nome"));
            equal("novo", rows(s.getResultSet(), "nome"));
            c.commit();
            // The operator ? of JSON is written twice, because one is a parameter.
            try (PreparedStatement q = c.prepareStatement("select '{\"a\": 1}' ?? ? as x, '?' as y")) {
                q.setString(1, "a");
                equal("true|?", rows(q.executeQuery(), "x", "y"));
            }
            c.setReadOnly(true);
            fails("only queries", () -> s.executeUpdate("delete from a.t"));
            fails("only queries", () -> s.executeQuery("delete from a.t returning id"));
            fails("only queries", () -> s.executeUpdate("execute on a drop table t"));
            equal("2", rows(s.executeQuery("select count(*) n from a.t"), "n"));
        } finally {
            Files.delete(file);
        }
    }

    static void pool() throws Exception {
        TrevoDataSource source = new TrevoDataSource();
        source.setFile(Path.of("dev/trevo.toml").toAbsolutePath().toString());
        try (Connection c = source.getConnection()) {
            equal(true, c.isValid(2));
        }
        javax.sql.PooledConnection pooled = source.getPooledConnection();
        int[] returned = {0, 0};
        pooled.addConnectionEventListener(new javax.sql.ConnectionEventListener() {
            public void connectionClosed(javax.sql.ConnectionEvent e) {
                if (e.getSource() == pooled) returned[0]++;
            }

            public void connectionErrorOccurred(javax.sql.ConnectionEvent e) {
                returned[1]++;
            }
        });
        Connection first = pooled.getConnection();
        first.setCatalog("crm");
        Statement s = first.createStatement();
        equal(first, s.getConnection());
        first.close();
        first.close();
        equal(1, returned[0]);
        equal(true, first.isClosed());
        fails("closed", first::createStatement);
        fails("closed", () -> s.executeQuery("select 1"));
        Connection second = pooled.getConnection();
        equal(null, second.getCatalog());
        equal(true, second.createStatement().executeQuery("select 1").next());
        pooled.close();
        fails("closed", second::createStatement);
    }

    /** The driver starts itself again to reach a database that only has a JDBC driver. */
    static void bridge(String jars) throws Exception {
        Properties p = new Properties();
        p.setProperty("source.h", "jdbc:h2:mem:t;DB_CLOSE_DELAY=-1");
        p.setProperty("source.h.driver", jars);
        p.setProperty("source.h.writable", "true");
        try (Connection c = DriverManager.getConnection("jdbc:trevo:", p); Statement s = c.createStatement()) {
            s.execute("execute on h create table t (id int primary key, nome varchar(20))");
            equal(1, s.executeUpdate("insert into h.t values (1, 'Ação')"));
            equal("Ação", rows(s.executeQuery("select nome from h.t where id = 1"), "nome"));
            String all = "select id from h.t order by id";
            c.setAutoCommit(false);
            equal(1, s.executeUpdate("insert into h.t values (2, 'b')"));
            // Only the statement that fails is undone.
            fails("", () -> s.executeUpdate("insert into h.t values (3, 'c'), (1, 'again')"));
            equal("1 2", rows(s.executeQuery(all), "id"));
            c.rollback();
            equal("1", rows(s.executeQuery(all), "id"));
            equal(1, s.executeUpdate("insert into h.t values (4, 'd')"));
            // As JDBC says, this saves.
            c.setAutoCommit(true);
            equal("1 4", rows(s.executeQuery(all), "id"));
        }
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
