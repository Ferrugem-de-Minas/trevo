package io.github.ferrugemdeminas.trevo;

import java.sql.Connection;
import java.sql.SQLException;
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
}
