package io.github.ferrugemdeminas.trevo;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Map;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * jdbc:trevo:/path/to/trevo.toml, jdbc:trevo:https://address/of/trevo.toml, or just jdbc:trevo: with one
 * property source.NAME per database. jdbc:trevo:empty starts with none, for programs that add them later.
 */
public final class TrevoDriver implements Driver {
    static final String PREFIX = "jdbc:trevo:";
    /** What comes after it when there is no database yet. */
    static final String EMPTY = "empty";
    /** The properties besides source.* and function.*, which only count when there is no file. */
    static final Map<String, String> OPTIONS = new java.util.TreeMap<>(Map.of(
            "memory_limit_mb", "Memory for joins, sorts and aggregations (default: 1024)",
            "run_at_source", "false makes Trevo do every join and aggregation itself (default: true)",
            "cache_seconds", "For how long a repeated query may get the same result without asking the databases (default: 0)",
            "explain_seconds", "How long EXPLAIN lets each database count (default: 5)",
            "tables_file", "Where to save the description of the tables, to connect faster the next time",
            "engine", "Path of a trevo program to use instead of the one inside the JAR"));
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
        return OPTIONS.entrySet().stream().map(option -> {
            DriverPropertyInfo property = new DriverPropertyInfo(option.getKey(), info == null ? null : info.getProperty(option.getKey()));
            property.description = option.getValue();
            return property;
        }).toArray(DriverPropertyInfo[]::new);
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
