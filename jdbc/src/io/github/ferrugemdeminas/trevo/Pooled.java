package io.github.ferrugemdeminas.trevo;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.sql.ConnectionEvent;
import javax.sql.ConnectionEventListener;
import javax.sql.PooledConnection;

/** javax.sql.PooledConnection: closing what it lends gives the connection back instead of ending it. */
final class Pooled {
    private final Session session;
    private final List<ConnectionEventListener> listeners = new CopyOnWriteArrayList<>();
    private Connection lent;

    Pooled(Session session) {
        this.session = session;
    }

    /** Only the last one lent works. */
    public synchronized Connection getConnection() throws SQLException {
        session.check();
        session.reset();
        boolean[] closed = {false};
        lent = (Connection) Proxy.newProxyInstance(Pooled.class.getClassLoader(), new Class<?>[] {TrevoConnection.class}, (proxy, method, args) -> {
            switch (method.getName()) {
                case "equals": return proxy == args[0];
                case "hashCode": return System.identityHashCode(proxy);
                case "toString": return session.toString();
                case "isWrapperFor": return ((Class<?>) args[0]).isInstance(proxy);
                case "unwrap":
                    if (((Class<?>) args[0]).isInstance(proxy)) return proxy;
                    throw new SQLException("Not a wrapper for " + ((Class<?>) args[0]).getName());
                default:
            }
            boolean gone = closed[0] || lent != proxy;
            if (method.getName().equals("isClosed")) return gone || session.isClosed();
            if (method.getName().equals("close")) {
                if (gone) return null;
                closed[0] = true;
                giveBack();
                return null;
            }
            if (gone) throw new SQLNonTransientConnectionException("The connection is closed", "08003");
            try {
                return method.invoke(session.connection, args);
            } catch (InvocationTargetException e) {
                if (e.getCause() instanceof SQLException && !session.isClosed() && !session.wire.alive()) {
                    ConnectionEvent event = new ConnectionEvent((PooledConnection) source(), (SQLException) e.getCause());
                    listeners.forEach(l -> l.connectionErrorOccurred(event));
                }
                throw e.getCause();
            }
        });
        session.shown = lent;
        return lent;
    }

    private Object source;

    /** What the listeners know as this object. */
    private Object source() {
        if (source == null) source = Shim.of(PooledConnection.class, this);
        return source;
    }

    private void giveBack() {
        SQLException failure = null;
        try {
            session.reset();
        } catch (SQLException e) {
            failure = e;
        }
        ConnectionEvent event = new ConnectionEvent((PooledConnection) source(), failure);
        for (ConnectionEventListener l : listeners) {
            if (failure == null) l.connectionClosed(event);
            else l.connectionErrorOccurred(event);
        }
    }

    PooledConnection proxy() {
        return (PooledConnection) source();
    }

    public void close() { session.close(); }
    public void addConnectionEventListener(ConnectionEventListener listener) { listeners.add(listener); }
    public void removeConnectionEventListener(ConnectionEventListener listener) { listeners.remove(listener); }
    // Statements are never kept for reuse, so there is nothing to tell.
    public void addStatementEventListener(javax.sql.StatementEventListener listener) {}
    public void removeStatementEventListener(javax.sql.StatementEventListener listener) {}
}
