package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Component;

/**
 * Spring adapter around {@link LogMinerSession#open}: the default session factory every
 * LOGMINER_CDC consumer is handed. The dialect is chosen by capability probe, so an Oracle
 * source takes the exact code path v1.6.0 shipped and a DM source uses SYS.DBMS_LOGMNR with
 * its own discovery and command syntax. Extracted into its own @Component so the manager can
 * inject it via constructor and tests can substitute a fake.
 */
@Component
public class LogMinerSessionFactoryBean implements LogMinerSessionFactory {

    /** Bound the probe-result cache; long-running multi-source deployments rotate URLs. */
    private static final int DIALECT_CACHE_MAX = 64;

    /**
     * Capability-probe results per JDBC URL. The probe runs a real catalog query (and on DM
     * first fails the Oracle probe), and a consumer opens a session every poll; repeating it
     * once per cycle is pure round-trip waste. A failed probe is never cached, so a source
     * that becomes reachable still detects normally.
     */
    private final ConcurrentHashMap<String, MiningDialect> dialectCache =
            new ConcurrentHashMap<>();

    @Override
    public LogMinerSession open(Connection source, long startScn, int batchSize)
            throws SQLException {
        return LogMinerSession.open(source, startScn, batchSize, dialectFor(source));
    }

    @Override
    public LogMinerSession open(Connection source, Connection activeTransactionSource,
                                long startScn, int batchSize) throws SQLException {
        return LogMinerSession.open(source, activeTransactionSource, startScn, batchSize,
                dialectFor(source));
    }

    @Override
    public LogMinerSession open(Connection source, Connection activeTransactionSource,
                                long startScn, int batchSize, Long resumeFloorScn)
            throws SQLException {
        return LogMinerSession.open(source, activeTransactionSource, startScn, batchSize,
                dialectFor(source), resumeFloorScn);
    }

    @Override
    public LogMinerSession open(Connection source, Connection activeTransactionSource,
                                long startScn, int batchSize, Long resumeFloorScn,
                                LogMinerSession.ContentsFilter filter)
            throws SQLException {
        return LogMinerSession.open(source, activeTransactionSource, startScn, batchSize,
                dialectFor(source), resumeFloorScn, filter);
    }

    /** Package-private seam for tests; production always probes through the URL key. */
    MiningDialect dialectFor(Connection source) throws SQLException {
        String url = urlOf(source);
        if (url == null || url.isBlank()) {
            return MiningDialects.detect(source);
        }
        MiningDialect cached = dialectCache.get(url);
        if (cached != null) {
            return cached;
        }
        MiningDialect detected = MiningDialects.detect(source);
        if (dialectCache.size() >= DIALECT_CACHE_MAX) {
            dialectCache.clear();
        }
        dialectCache.put(url, detected);
        return detected;
    }

    private static String urlOf(Connection source) {
        try {
            return source.getMetaData() == null ? null : source.getMetaData().getURL();
        } catch (SQLException | RuntimeException ignored) {
            // Hand-built/mocked connections may not expose metadata; probe without caching.
            return null;
        }
    }
}
