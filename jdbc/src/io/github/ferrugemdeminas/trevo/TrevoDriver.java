package io.github.ferrugemdeminas.trevo;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * jdbc:trevo:/path/to/trevo.toml, or just jdbc:trevo: with one property source.NAME per database.
 */
public final class TrevoDriver implements Driver {
    static final String PREFIX = "jdbc:trevo:";
    static final int MAJOR, MINOR;
    static final String VERSION;

    static {
        String version = TrevoDriver.class.getPackage().getImplementationVersion();
        VERSION = version == null ? "0.0.0" : version;
        String[] parts = VERSION.split("\\.");
        MAJOR = Integer.parseInt(parts[0]);
        MINOR = Integer.parseInt(parts[1]);
        try {
            DriverManager.registerDriver(new TrevoDriver());
        } catch (SQLException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @Override
    public boolean acceptsURL(String url) {
        return url != null && url.startsWith(PREFIX);
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        if (!acceptsURL(url)) return null;
        return new Session(url, info == null ? new Properties() : info).connection;
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
        DriverPropertyInfo memory = new DriverPropertyInfo("memory_limit_mb", null);
        memory.description = "Memory for joins, sorts and aggregations, when the sources come from properties (default: 1024)";
        DriverPropertyInfo engine = new DriverPropertyInfo("engine", null);
        engine.description = "Path of a trevo program to use instead of the one inside the JAR";
        return new DriverPropertyInfo[] {memory, engine};
    }

    @Override
    public int getMajorVersion() {
        return MAJOR;
    }

    @Override
    public int getMinorVersion() {
        return MINOR;
    }

    @Override
    public boolean jdbcCompliant() {
        return false;
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException();
    }
}
