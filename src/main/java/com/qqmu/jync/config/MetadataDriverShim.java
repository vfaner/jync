package com.qqmu.jync.config;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * Hikari-facing shim for a metadata JDBC driver loaded from an external jar.
 *
 * <p>Hikari is configured by class name, but a driver in a child class loader cannot be loaded
 * by Hikari's application class loader. This class lives on the application class loader and
 * delegates to the driver instance installed by {@link MetadataStoreBootstrap}; the configured
 * {@code spring.datasource.driver-class-name} points here, not at the jar's own class.
 */
public class MetadataDriverShim implements Driver {

    private static volatile Driver delegate;

    /** Called by the environment bootstrap before the DataSource is created. */
    static void install(Driver driver) {
        delegate = driver;
    }

    private static Driver delegate() {
        Driver current = delegate;
        if (current == null) {
            throw new IllegalStateException(
                    "The external metadata JDBC driver has not been installed; set "
                    + MetadataStoreBootstrap.DRIVER_JAR + " / "
                    + MetadataStoreBootstrap.DRIVER_CLASS);
        }
        return current;
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        try {
            thread.setContextClassLoader(delegate().getClass().getClassLoader());
            return delegate().connect(url, info);
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    @Override
    public boolean acceptsURL(String url) throws SQLException {
        return delegate().acceptsURL(url);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) throws SQLException {
        return delegate().getPropertyInfo(url, info);
    }

    @Override
    public int getMajorVersion() {
        return delegate().getMajorVersion();
    }

    @Override
    public int getMinorVersion() {
        return delegate().getMinorVersion();
    }

    @Override
    public boolean jdbcCompliant() {
        return delegate().jdbcCompliant();
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        return delegate().getParentLogger();
    }

    @Override
    public String toString() {
        return "MetadataDriverShim[" + delegate().getClass().getName() + "]";
    }
}
