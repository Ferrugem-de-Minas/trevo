package io.github.ferrugemdeminas.trevo;

import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

/** What a statement of Trevo has besides java.sql: {@code statement.unwrap(TrevoStatement.class)}. */
public interface TrevoStatement extends Statement {
    /**
     * With false, Trevo does the joins and aggregations of the next queries itself, instead of leaving
     * to a database what it can do alone. With null, it is as the session says.
     */
    void setRunAtSource(Boolean value) throws SQLException;

    /** How many rows each step of the current query has given so far. May be called by another thread. */
    List<Step> progress() throws SQLException;
}
