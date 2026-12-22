package io.github.ferrugemdeminas.trevo;

/** One operation of a query. The ones it takes rows from come after it in the list, one level deeper. */
public final class Step {
    private final int depth;
    private final String name;
    private final long rows;
    private final long cost;

    Step(int depth, String name, long rows, long cost) {
        this.depth = depth;
        this.name = name;
        this.rows = rows;
        this.cost = cost;
    }

    /** 0 for the operation that gives the result. */
    public int depth() {
        return depth;
    }

    /** Such as "HashJoin" or "reading sales.public.orders". */
    public String name() {
        return name;
    }

    /** How many rows are expected to come out, or have come out so far; -1 when unknown. */
    public long rows() {
        return rows;
    }

    /** How many rows Trevo is expected to handle until there; -1 when unknown. */
    public long cost() {
        return cost;
    }

    @Override
    public String toString() {
        return "  ".repeat(depth) + name + ": rows=" + (rows < 0 ? "?" : rows) + (cost < 0 ? "" : ", cost=" + cost);
    }
}
