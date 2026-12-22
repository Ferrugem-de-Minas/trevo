package io.github.ferrugemdeminas.trevo.function;

/**
 * An aggregation of your own for the queries, such as a median. See [functions] in the README.
 *
 * <p>It needs a constructor without parameters. Each group gets a new object.
 */
public interface AggregateFunction {
    /** Receives a value of the group, in no particular order. The types are the ones of {@link RowFunction}. */
    void add(Object value) throws Exception;

    /** The value of the group, which may have had no values at all. */
    Object result() throws Exception;
}
