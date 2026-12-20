package com.qqmu.jync.service.fanout;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.service.cdc.CdcMysqlColumnDetails;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.sync.SyncContext;

import lombok.extern.slf4j.Slf4j;

/**
 * Source-side binding cache shared by every target of a fan-out project: one catalog read per
 * table, not one per target. The capture owns the source connection; targets never open the
 * source themselves.
 *
 * <p>A table whose metadata cannot be read, or that has no primary key, resolves to null and
 * the target workers skip it (CDC cannot address a keyless row reliably).
 */
@Slf4j
public final class FanoutBindingResolver implements CdcBindingResolver {

    private final SyncContext sourceCtx;
    private final Map<String, CdcTableBinding> cache = new ConcurrentHashMap<>();
    /**
     * One JDBC connection serves every target worker; JDBC connections are not thread-safe
     * (SQL Server's driver corrupts its TDS stream outright when two threads read metadata
     * concurrently, closing the connection and making both targets skip the table). Catalog
     * reads are rare — once per table — so serializing them costs nothing.
     */
    private final Object readLock = new Object();
    /** When a negative ("no PK / missing") resolution was cached; rechecked after a minute. */
    private final Map<String, Long> negativeCachedAt = new ConcurrentHashMap<>();
    /** Bumped by invalidateAll(); a resolve that started earlier must not repopulate the cache. */
    private final AtomicLong invalidationGeneration = new AtomicLong();
    private static final long NEGATIVE_TTL_MS = 60_000L;
    /**
     * Last WARN per table for a failed catalog read. One high-volume table whose metadata
     * cannot be read must not print a warning per row event; a minute between warnings keeps
     * it visible without drowning the log.
     */
    private final Map<String, Long> lastWarnAt = new ConcurrentHashMap<>();
    private static final long WARN_INTERVAL_MS = 60_000L;

    public FanoutBindingResolver(SyncContext sourceCtx) {
        this.sourceCtx = sourceCtx;
    }

    @Override
    public CdcTableBinding resolve(String schema, String table) {
        if (table == null) {
            return null;
        }
        String key = (schema == null ? "" : schema) + "." + table;
        CdcTableBinding cached = cache.get(key);
        if (cached != null) {
            if (cached != NULL_BINDING) {
                return cached;
            }
            Long negativeAt = negativeCachedAt.get(key);
            if (negativeAt != null
                    && System.currentTimeMillis() - negativeAt < NEGATIVE_TTL_MS) {
                return null;
            }
            cache.remove(key);
            negativeCachedAt.remove(key);
        }
        try {
            long generation = invalidationGeneration.get();
            TableMeta meta;
            String actualTable = table;
            CdcMysqlColumnDetails details = null;
            boolean mysql = isMysqlFamily();
            synchronized (readLock) {
                // A connection per (cache-miss) read: the runtime holds no long-lived
                // binding connection, so a source restart or an idle timeout cannot leave
                // every target resolving against a dead socket.
                try (Connection conn = sourceCtx.getConnectionProvider()
                        .open(sourceCtx.getSourceConfig())) {
                    String sourceSchema = sourceCtx.getSourceSchema();
                    meta = sourceCtx.getSourceReader().readTable(conn, sourceSchema, table);
                    if ((meta == null || !meta.hasPrimaryKey())
                            && conn != null && mysql) {
                        // MySQL TABLE_MAP spelling can differ in case from the catalog name
                        // and MetadataReader matches exact case; resolve the on-disk name.
                        String resolved = resolveActualTableName(conn, sourceSchema, table);
                        if (resolved != null && !resolved.equals(table)) {
                            TableMeta again = sourceCtx.getSourceReader()
                                    .readTable(conn, sourceSchema, resolved);
                            if (again != null
                                    && (meta == null || again.hasPrimaryKey())) {
                                meta = again;
                                actualTable = resolved;
                            }
                        }
                    }
                    if (mysql && meta != null && meta.hasPrimaryKey()) {
                        details = CdcMysqlColumnDetails.read(conn,
                                sourceSchema == null || sourceSchema.isBlank()
                                        ? schema : sourceSchema,
                                actualTable, 0);
                    }
                }
            }
            if (meta == null || !meta.hasPrimaryKey()) {
                // Do not let a read that raced a DDL invalidate repopulate the negative cache.
                if (invalidationGeneration.get() == generation) {
                    cache.put(key, NULL_BINDING);
                    negativeCachedAt.put(key, System.currentTimeMillis());
                }
                return null;
            }
            CdcTableBinding binding = details == null
                    ? CdcTableBinding.of(schema, actualTable, meta,
                            sourceCtx.getConfig().targetTableName(actualTable), null)
                    : CdcTableBinding.of(schema, actualTable, meta,
                            sourceCtx.getConfig().targetTableName(actualTable),
                            details.charsets, details.enums, details.unsigned);
            // A concurrent invalidateAll() must win: caching this pre-DDL binding would keep
            // stale column lists/types for the rest of the run. The caller still gets the
            // freshly read binding (or the next event re-resolves if that fails).
            if (invalidationGeneration.get() == generation) {
                cache.put(key, binding);
                negativeCachedAt.remove(key);
            }
            return binding;
        } catch (SQLException | RuntimeException e) {
            // NOT cached, and NOT reported as null: null means "this table is not synced",
            // which the applier treats as rows to skip and then ACKS. A failed catalog read
            // must fail the transaction so the worker replays it instead of dropping data.
            long now = System.currentTimeMillis();
            Long last = lastWarnAt.get(key);
            if (last == null || now - last >= WARN_INTERVAL_MS) {
                lastWarnAt.put(key, now);
                log.warn("Fan-out binding for {}.{} unavailable (transaction will retry): {}",
                        schema, table, e.toString());
            } else {
                log.debug("Fan-out binding for {}.{} still unavailable: {}",
                        schema, table, e.toString());
            }
            throw new IllegalStateException("fan-out binding for " + key + " unavailable", e);
        }
    }

    /** A DDL invalidates every cached layout; the next TABLE_MAP re-reads it. */
    public void invalidateAll() {
        invalidationGeneration.incrementAndGet();
        cache.clear();
        negativeCachedAt.clear();
    }

    private boolean isMysqlFamily() {
        com.qqmu.jync.model.DatabaseConfig source = sourceCtx == null
                ? null : sourceCtx.getSourceConfig();
        return source != null && source.getType() != null
                && source.getType().getFamily()
                        == com.qqmu.jync.model.DatabaseType.DialectFamily.MYSQL;
    }

    private static String resolveActualTableName(Connection conn, String schema, String table)
            throws SQLException {
        try (java.sql.PreparedStatement ps = conn.prepareStatement(
                "SELECT TABLE_NAME FROM information_schema.TABLES"
                        + " WHERE TABLE_SCHEMA = ? AND LOWER(TABLE_NAME) = LOWER(?) LIMIT 1")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (java.sql.ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    private static final CdcTableBinding NULL_BINDING =
            CdcTableBinding.of("", "", null, "", null);
}
