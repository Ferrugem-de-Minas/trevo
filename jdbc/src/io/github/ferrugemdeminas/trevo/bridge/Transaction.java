package io.github.ferrugemdeminas.trevo.bridge;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

/** What an INSERT, UPDATE or DELETE runs in. */
final class Transaction {
    private final Database database;
    private final Connection connection;

    Transaction(Database database) throws SQLException {
        this.database = database;
        connection = database.borrow(true);
    }

    synchronized long execute(String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            return statement.execute(sql) ? 0 : Math.max(0, statement.getUpdateCount());
        }
    }

    synchronized void commit() throws SQLException {
        try {
            connection.commit();
        } finally {
            database.giveBack(connection);
        }
    }

    synchronized void close() {
        database.giveBack(connection);
    }
}
