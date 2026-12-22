package io.github.ferrugemdeminas.trevo;

import java.io.PrintWriter;
import java.io.Serializable;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;
import java.util.logging.Logger;
import javax.sql.ConnectionPoolDataSource;
import javax.sql.DataSource;
import javax.sql.PooledConnection;

/** For application servers and connection pools, which configure it by its properties. */
public class TrevoDataSource implements DataSource, ConnectionPoolDataSource, Serializable {
    private static final long serialVersionUID = 1;

    private String url = TrevoDriver.PREFIX;
    private Properties properties = new Properties();

    /** jdbc:trevo:/path/to/trevo.toml */
    public String getUrl() { return url; }
    public void setUrl(String url) { this.url = url; }

    /** The ones of the driver, such as source.sales. */
    public Properties getProperties() { return properties; }
    public void setProperties(Properties properties) { this.properties = properties; }

    /** The path of trevo.toml, instead of the URL. */
    public void setFile(String path) { url = TrevoDriver.PREFIX + path; }

    private Session open() throws SQLException {
        if (url == null || !url.startsWith(TrevoDriver.PREFIX)) throw new SQLException("The URL must start with " + TrevoDriver.PREFIX);
        return new Session(url, properties);
    }

    @Override
    public Connection getConnection() throws SQLException { return open().connection; }

    /** Each database has its own user, so these are ignored. */
    @Override
    public Connection getConnection(String user, String password) throws SQLException { return getConnection(); }

    @Override
    public PooledConnection getPooledConnection() throws SQLException { return new Pooled(open()).proxy(); }

    @Override
    public PooledConnection getPooledConnection(String user, String password) throws SQLException { return getPooledConnection(); }

    @Override
    public PrintWriter getLogWriter() { return null; }
    @Override
    public void setLogWriter(PrintWriter out) {}
    @Override
    public void setLoginTimeout(int seconds) {}
    @Override
    public int getLoginTimeout() { return 0; }
    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException { throw new SQLFeatureNotSupportedException(); }

    @Override
    public boolean isWrapperFor(Class<?> type) { return type.isInstance(this); }

    @Override
    public <T> T unwrap(Class<T> type) throws SQLException {
        if (!type.isInstance(this)) throw new SQLException("Not a wrapper for " + type.getName());
        return type.cast(this);
    }
}
