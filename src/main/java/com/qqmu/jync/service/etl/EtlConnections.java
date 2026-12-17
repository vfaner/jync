package com.qqmu.jync.service.etl;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.service.connection.DataSourceManager;

import com.zaxxer.hikari.HikariDataSource;

/**
 * Short-lived pools for one ETL run. Each endpoint gets its own two-connection pool, and both
 * pools are closed when the run ends — an ETL job must never borrow from, or linger in, the
 * pools the real-time sync engine is using.
 */
public final class EtlConnections implements EtlConnectionProvider, AutoCloseable {

    private final DataSourceManager dataSourceManager;
    private final int maxPoolSize;
    private final Map<Long, HikariDataSource> pools = new ConcurrentHashMap<>();

    public EtlConnections(DataSourceManager dataSourceManager) {
        this(dataSourceManager, 2);
    }

    EtlConnections(DataSourceManager dataSourceManager, int maxPoolSize) {
        this.dataSourceManager = dataSourceManager;
        this.maxPoolSize = Math.max(2, maxPoolSize);
    }

    @Override
    public Connection open(DatabaseConfig config) throws SQLException {
        Long key = config.getId() != null
                ? config.getId() : (long) System.identityHashCode(config);
        HikariDataSource pool = pools.computeIfAbsent(key, ignored -> maxPoolSize == 2
                ? dataSourceManager.createTransientDataSource(config)
                : dataSourceManager.createTransientDataSource(config, maxPoolSize));
        return pool.getConnection();
    }

    @Override
    public void close() {
        for (HikariDataSource pool : pools.values()) {
            pool.close();
        }
        pools.clear();
    }
}
