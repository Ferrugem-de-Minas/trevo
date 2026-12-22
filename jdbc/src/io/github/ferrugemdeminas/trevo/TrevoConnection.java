package io.github.ferrugemdeminas.trevo;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** What a connection of Trevo has besides java.sql: {@code connection.unwrap(TrevoConnection.class)}. */
public interface TrevoConnection extends Connection {
    /**
     * Adds a database, or connects again to one that already exists.
     *
     * @param options the same of trevo.toml: url, user, password, writable, include, exclude, driver, class, properties.NAME
     */
    void putSource(String name, Map<String, String> options) throws SQLException;

    void putSource(String name, String url) throws SQLException;

    /** Returns whether there was one with this name. */
    boolean removeSource(String name) throws SQLException;

    /** Reads the tables and columns of a database again. */
    void refresh(String name) throws SQLException;

    /**
     * Copies what is left of a ResultSet, of any driver, to a table that only this connection has. The queries
     * call it by its name alone. It waits in a temporary file, so it may be larger than the memory.
     *
     * @return how many rows it has
     */
    long putTable(String name, ResultSet rows) throws SQLException;

    /** Returns whether there was one with this name. */
    boolean removeTable(String name) throws SQLException;

    /** The start of a query built in Java, from a table called as in SQL: {@code sales.orders}. */
    Relation table(String name) throws SQLException;

    /** The same, from a query. */
    Relation query(String sql, Object... values) throws SQLException;

    /** The steps that a query would take, with how many rows are expected of each, without running it. */
    List<Step> plan(String sql, Object... values) throws SQLException;

    /** The same, with {@link TrevoStatement#setRunAtSource}. */
    List<Step> plan(String sql, Boolean runAtSource, Object[] values) throws SQLException;
}
