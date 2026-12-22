package io.github.ferrugemdeminas.trevo;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * A query built step by step in Java instead of written whole. Each method gives another relation and
 * leaves this one as it was, so a plan can be changed and compared before it runs. The expressions are SQL.
 *
 * <pre>
 * trevo.table("sales.orders").as("o")
 *      .join(trevo.table("crm.customers").as("c"), "c.id = o.customer_id")
 *      .where("o.total &gt; ?", 100)
 *      .groupBy("c.city")
 *      .select("c.city", "sum(o.total) as total")
 *      .orderBy("total desc")
 *      .execute();
 * </pre>
 */
public final class Relation {
    private final TrevoConnection connection;
    private String from;
    private List<Object> fromValues = List.of();
    /** How the conditions call it. Empty when there is more than one table. */
    private String alias = "";
    private boolean several;
    /** Names invented for what had none. */
    private int invented;
    private List<String> where = List.of();
    private List<Object> whereValues = List.of();
    private List<String> groups = List.of();
    private String select = "";
    private String order = "";
    private long limit = -1;
    private long offset;
    private Boolean runAtSource;

    private Relation(TrevoConnection connection, String from) {
        this.connection = connection;
        this.from = from;
    }

    private Relation(Relation other) {
        connection = other.connection;
        from = other.from;
        fromValues = other.fromValues;
        alias = other.alias;
        several = other.several;
        invented = other.invented;
        where = other.where;
        whereValues = other.whereValues;
        groups = other.groups;
        select = other.select;
        order = other.order;
        limit = other.limit;
        offset = other.offset;
        runAtSource = other.runAtSource;
    }

    static Relation table(TrevoConnection connection, String name) {
        return new Relation(connection, name);
    }

    static Relation query(TrevoConnection connection, String sql, Object... values) {
        Relation relation = new Relation(connection, "(" + bare(sql) + "\n)");
        relation.fromValues = list(values);
        return relation.as("q1");
    }

    private static String bare(String sql) {
        String text = sql.trim();
        return text.endsWith(";") ? text.substring(0, text.length() - 1) : text;
    }

    private static <T> List<T> joined(List<T> a, List<T> b) {
        List<T> all = new ArrayList<>(a);
        all.addAll(b);
        return Collections.unmodifiableList(all);
    }

    /** Unlike List.of, takes nulls. */
    private static List<Object> list(Object... values) {
        return joined(java.util.Arrays.asList(values), List.of());
    }

    static String quoted(String name) {
        return '"' + name.replace("\"", "\"\"") + '"';
    }

    private boolean shaped() {
        return !groups.isEmpty() || !select.isEmpty() || !order.isEmpty() || limit >= 0 || offset > 0;
    }

    /** The same rows as one table, for what can only come after everything that is here. */
    private Relation wrapped() {
        Relation outer = new Relation(connection, "(" + sql() + ")");
        outer.fromValues = values();
        outer.runAtSource = runAtSource;
        outer.invented = invented;
        if (alias.isEmpty()) return outer.as("q" + ++outer.invented);
        return outer.as(alias);
    }

    private Relation open() {
        return new Relation(shaped() ? wrapped() : this);
    }

    /** Gives it a name for the expressions of the next steps. */
    public Relation as(String name) {
        boolean plain = !shaped() && where.isEmpty() && alias.isEmpty() && !several;
        Relation next = new Relation(connection, plain ? from : "(" + sql() + ")");
        next.fromValues = values();
        next.runAtSource = runAtSource;
        next.invented = invented;
        next.from += " as " + quoted(name);
        next.alias = name;
        return next;
    }

    /** Keeps the rows that match. Each ? takes a value, in order. */
    public Relation where(String condition, Object... values) {
        Relation next = open();
        next.where = joined(next.where, List.of(condition));
        next.whereValues = joined(next.whereValues, list(values));
        return next;
    }

    public Relation join(Relation other, String on, Object... values) {
        return join("join", other, on, values);
    }

    /** Keeps the rows from here that match nothing there. */
    public Relation leftJoin(Relation other, String on, Object... values) {
        return join("left join", other, on, values);
    }

    /** Keeps the rows of both sides that match nothing on the other. */
    public Relation fullJoin(Relation other, String on, Object... values) {
        return join("full join", other, on, values);
    }

    private Relation join(String kind, Relation other, String on, Object... values) {
        Relation next = where.isEmpty() ? open() : wrapped();
        Relation right = other;
        if (right.shaped() || !right.where.isEmpty() || right.several) {
            right = new Relation(right);
            right.invented += next.invented;
            right = right.wrapped();
        }
        next.from += "\n" + kind + " " + right.from + " on " + on;
        next.fromValues = joined(joined(next.fromValues, right.fromValues), list(values));
        next.invented = Math.max(next.invented, right.invented);
        next.alias = "";
        next.several = true;
        return next;
    }

    /** What makes a group. Say what to compute for each with select. */
    public Relation groupBy(String... expressions) {
        Relation next = open();
        next.groups = List.of(expressions);
        return next;
    }

    /** The columns to give, instead of all. */
    public Relation select(String... expressions) {
        boolean grouping = !groups.isEmpty() && select.isEmpty() && order.isEmpty() && limit < 0 && offset == 0;
        Relation next = grouping ? new Relation(this) : open();
        next.select = String.join(", ", expressions);
        return next;
    }

    public Relation orderBy(String... expressions) {
        Relation next = new Relation(order.isEmpty() && limit < 0 && offset == 0 ? this : wrapped());
        next.order = String.join(", ", expressions);
        return next;
    }

    public Relation limit(long rows) {
        Relation next = new Relation(limit < 0 ? this : wrapped());
        next.limit = rows;
        return next;
    }

    /** Skips the first rows of what is here, so it comes before limit. */
    public Relation offset(long rows) {
        Relation next = new Relation(limit < 0 && offset == 0 ? this : wrapped());
        next.offset = rows;
        return next;
    }

    /** The rows of both, repeated ones included. */
    public Relation unionAll(Relation other) {
        Relation next = new Relation(connection, "(select * from (" + sql() + ") as a union all select * from (" + other.sql() + ") as b)");
        next.fromValues = joined(values(), other.values());
        next.runAtSource = runAtSource;
        return next.as("q1");
    }

    /** The same as {@link TrevoStatement#setRunAtSource}, for this query. */
    public Relation runAtSource(Boolean value) {
        Relation next = new Relation(this);
        next.runAtSource = value;
        return next;
    }

    /** The query as text, with a ? for each value. */
    public String sql() {
        StringBuilder sql = new StringBuilder("select ");
        sql.append(!select.isEmpty() ? select : groups.isEmpty() ? "*" : String.join(", ", groups)).append(" from ").append(from);
        // The line ends keep a comment inside an expression from hiding the rest.
        for (int i = 0; i < where.size(); i++) sql.append(i == 0 ? "\nwhere (" : "\nand (").append(where.get(i)).append("\n)");
        if (!groups.isEmpty()) sql.append("\ngroup by ").append(String.join(", ", groups));
        if (!order.isEmpty()) sql.append("\norder by ").append(order);
        if (limit >= 0) sql.append("\nlimit ").append(limit);
        if (offset > 0) sql.append("\noffset ").append(offset);
        return sql.toString();
    }

    private List<Object> values() {
        return joined(fromValues, whereValues);
    }

    /** Ready to run, for who wants the statement to cancel it or follow its progress. */
    public TrevoPreparedStatement prepare() throws SQLException {
        PreparedStatement statement = connection.prepareStatement(sql());
        TrevoPreparedStatement ready = statement.unwrap(TrevoPreparedStatement.class);
        try {
            ready.setRunAtSource(runAtSource);
            int i = 0;
            for (Object value : values()) ready.setObject(++i, value);
            return ready;
        } catch (SQLException e) {
            ready.close();
            throw e;
        }
    }

    /** Runs it. Closing the result closes everything that it used. */
    public ResultSet execute() throws SQLException {
        TrevoPreparedStatement statement = prepare();
        try {
            statement.closeOnCompletion();
            return statement.executeQuery();
        } catch (SQLException e) {
            statement.close();
            throw e;
        }
    }

    /** The steps that it would take, with how many rows are expected of each, without running it. */
    public List<Step> plan() throws SQLException {
        return connection.plan(sql(), runAtSource, values().toArray());
    }

    @Override
    public String toString() {
        return sql();
    }
}
