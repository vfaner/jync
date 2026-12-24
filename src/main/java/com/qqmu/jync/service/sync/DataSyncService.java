package com.qqmu.jync.service.sync;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.Reader;
import java.io.Writer;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Savepoint;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.ChunkCheckpoint;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.repository.ChunkCheckpointRepository;
import com.qqmu.jync.service.connection.PoolContentionException;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.cdc.SequenceAlignmentService;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.converter.VastbaseDialect;
import com.qqmu.jync.service.converter.VendorTypeMap;
import com.qqmu.jync.service.lob.LobReadPolicy;
import com.qqmu.jync.service.lob.LobSpillSession;
import com.qqmu.jync.service.lob.LobValue;
import com.qqmu.jync.service.lob.LobSpillStore;
import com.qqmu.jync.service.lob.LobValues;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.monitor.CursorStrategy;
import com.qqmu.jync.util.CollectionUtil;
import com.qqmu.jync.util.TargetTableVerifier;
import com.qqmu.jync.util.DbErrorHints;
import com.qqmu.jync.util.JdbcUtil;
import com.qqmu.jync.service.iotdb.IotdbJdbcSupport;
import com.qqmu.jync.service.iotdb.IotdbReadQuery;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

/**
 * Copies row changes from source to target.
 *
 * <h2>Why concurrent source writes cannot lose or duplicate data</h2>
 *
 * The sync reads a bounded window {@code (lastCursor, currentHighWatermark]} and only
 * advances the stored cursor after the target has committed the rows in that window. Three
 * things make that safe while the source is being written to:
 *
 * <ol>
 *   <li><b>The window is closed at read time.</b> The upper bound is captured from the source
 *       before reading and every query is bounded by it, so rows written during the read
 *       simply fall outside this window and are picked up next cycle. Without the upper
 *       bound, a long-running read could advance the cursor past rows it never actually saw.
 *   <li><b>The cursor advances only after a successful commit.</b> A crash between the target
 *       commit and the cursor update replays the window; a crash before the commit rolls the
 *       batch back. Either way no row is skipped.
 *   <li><b>Replays are harmless.</b> Every write is an upsert keyed on the primary key, so
 *       applying the same row twice converges to the same state. This is what turns
 *       at-least-once delivery into effectively-once results.
 * </ol>
 *
 * <p>The remaining hazard is a source transaction that assigns its timestamp before our read
 * but commits after it, which would place a committed row below an already-advanced
 * watermark. {@link SyncProperties#getSafetyLagMs()} rewinds the persisted watermark by a
 * small margin so those rows are re-read on the following cycle.
 */
@Service
@Slf4j
public class DataSyncService {

    /** Immutable and thread-safe: one instance instead of one allocation per binary cell. */
    private static final java.util.HexFormat HEX_FORMAT = java.util.HexFormat.of();

    private final SyncProperties properties;
    private final com.qqmu.jync.config.I18nConfig.MessageSourceAccessorHolder messages;

    /**
     * Intra-table resume points of chunked full loads. Null only in hand-built instances
     * (unit tests); when null, initial loads keep using the single streamed read.
     */
    private final ChunkCheckpointRepository checkpoints;

    /**
     * Temp-file store for spilled LOB values. Built on first use so a hand-constructed
     * instance in a unit test never touches the filesystem; the directory is created only
     * when a value actually spills.
     */
    private volatile LobSpillStore lobSpillStore;

    /**
     * Tables already told about a skipped bookkeeping count, so the INFO line appears once per
     * table rather than on every poll of a two-second cycle. Debug after that.
     */
    private final Set<String> guardedScanNotices =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /**
     * Cursor columns already checked for a leading index, so the advisory costs one dictionary
     * lookup per table per run rather than one per poll.
     */
    private final Set<String> cursorIndexChecked =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** Short-lived cache of the cursor-index dictionary verdict (DDL can add an index). */
    private static final long CURSOR_INDEX_VERDICT_TTL_MS = 300_000L;
    private record CursorIndexVerdict(boolean indexed, long checkedAt) { }
    private final Map<String, CursorIndexVerdict> cursorIndexVerdicts =
            new java.util.concurrent.ConcurrentHashMap<>();
    private final Map<String, CursorIndexVerdict> targetCursorIndexVerdicts =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** Tables already told that their cursor column only ever holds the minimum sentinel. */
    private final Set<String> sentinelCursorNotices =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** Tables already told that a target generated column is omitted from the write list. */
    private final Set<String> generatedColumnNotices =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /**
     * Projects already told that their source cannot sample keys (MySQL 5.7 and its kin), so
     * the explanation appears once instead of on every table of every full load.
     */
    private final Set<Long> windowFunctionNotices =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /**
     * Tables whose NULL-cursor COUNT already ran this process: the probe is a full scan of a
     * keyless table and its verdict does not change cycle to cycle, so re-scanning every poll
     * only to repeat the same WARN is pure source load.
     */
    /** Reduced full-load batch for a table that hit MySQL's max_allowed_packet. */
    private final Map<String, Integer> packetCappedBatch =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** Tables whose NULL-cursor row count exceeded the cap (key: project|TABLE|column). */
    private final Map<String, Boolean> nullCursorOverCap =
            new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Per (project, table, cursor column) delivery state for NULL-cursor rows: the greatest
     * primary key covered and when a full NULL rescan last ran. In-memory only — a restart
     * starts with a full scan, which is always safe.
     */
    private static final class NullCursorState {
        private Object pk;
        private long fullScanAt;
    }

    private final Map<String, NullCursorState> nullCursorStates =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** Cached "any NULL cursor row?" answer per (project, table, cursor column). */
    private record NullCursorPresence(boolean hasNull, long checkedAt) {
    }

    private final Map<String, NullCursorPresence> nullCursorPresence =
            new java.util.concurrent.ConcurrentHashMap<>();

    private record PendingNullScan(String key, Object nextPk, boolean fullScan) {
    }

    private record NullCursorPlan(String clause, java.util.List<Object> params,
                                  PendingNullScan pending) {
    }

    private final Set<String> nullCursorChecked =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /**
     * Target table's actual column spellings, keyed by project/schema/table/source-columns.
     * PG-family targets in a MySQL-compatible lower-case mode may have stored a quoted
     * {@code "WERKS"} as {@code werks}; the upsert must quote the catalog's spelling or the
     * server reports "Column ... not found in upsert attrno state initialization". Cached per
     * table shape, so the dictionary lookup costs one query per table per process.
     */
    private final Map<String, Map<String, String>> targetColumnSpellings =
            new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Whether the upsert can carry a "nothing changed" guard, per table shape. The target's
     * column types change only on DDL, but the answer was re-read with a full
     * {@code DatabaseMetaData.getColumns} for every table on every poll cycle. A short TTL
     * keeps a DDL change visible without paying that catalog query forever.
     */
    private final Map<String, CachedGuardVerdict> guardVerdicts =
            new java.util.concurrent.ConcurrentHashMap<>();
    private static final long GUARD_VERDICT_TTL_MS = 60_000L;
    /**
     * Below this many rows per configured worker, extra workers spend more time on range
     * queries, connection borrowing and thread setup than they save. Cap the useful worker
     * count (never below 2 when parallel is enabled so small opt-in windows still exercise
     * the parallel path).
     */
    private static final long MIN_PARALLEL_INCREMENTAL_ROWS_PER_WORKER = 5_000L;

    private record CachedGuardVerdict(boolean guardable, long at) {
    }

    /**
     * The cursor column's DECIMAL_DIGITS only changes with DDL, but the row-count audit read
     * it from the target catalog every 60 s per table (twice on MySQL-flavoured targets when
     * the first lookup misses). A long TTL for a real scale, a short one for a failed read so
     * a transient catalog hiccup does not leave the audit untruncated for ten minutes.
     */
    private final Map<String, CachedScale> cursorScales =
            new java.util.concurrent.ConcurrentHashMap<>();
    private static final long CURSOR_SCALE_TTL_MS = 10 * 60_000L;
    private static final long CURSOR_SCALE_FAILED_TTL_MS = 60_000L;

    private record CachedScale(int scale, long at) {
    }

    /**
     * The target's A-compatibility blob columns (OpenGauss/GaussDB bind path) are DDL-shaped
     * too; without a cache every busy cycle paid one catalog read per binary-column table.
     * Same window as the guard verdicts: a stale answer degrades to the bytea bind every
     * earlier release did unconditionally.
     */
    /**
     * One target dictionary snapshot per table per window, shared by the generated /
     * NVARCHAR / A-compatibility-blob decisions (they used to issue up to three
     * {@code getColumns} calls per table per pass).
     */
    private final Map<String, CachedTargetColumns> targetColumnsByTable =
            new java.util.concurrent.ConcurrentHashMap<>();
    /** MySQL's real generated columns (information_schema), cached separately. */
    private final Map<String, CachedBlobColumns> generatedColumnsByTable =
            new java.util.concurrent.ConcurrentHashMap<>();

    private record CachedBlobColumns(Set<String> names, long at) {
    }

    /** SQL Server identity column casts for a staging create, cached per table/TTL. */
    private record CachedIdentityCasts(Map<String, String> casts, long at) {
    }

    private final Map<String, CachedIdentityCasts> identityCastsByTable =
            new java.util.concurrent.ConcurrentHashMap<>();

    private record CachedTargetColumns(
            Map<String, TargetTableVerifier.TargetColumnSnapshot> columns, long at) {
    }

    /**
     * COPY health per (project, target, table). A chunked full load calls the writer once
     * per page, so a latch local to the writer reset every chunk and a fork whose COPY is
     * deterministically rejected paid two doomed COPY attempts + rollbacks per page. The
     * latch is cached for the table across chunks; a later load of the same table in the
     * next few minutes keeps the batched path rather than re-probing the same wall.
     */
    private static final long COPY_LATCH_TTL_MS = 300_000L;

    private static final class CopyLatch {
        private int failures;
        private boolean broken;
        private String breakReason;

        synchronized boolean broken() {
            return broken;
        }

        /**
         * Disables COPY for the rest of this table without a failed round trip — a streamed
         * value the CSV renderer cannot take (too large, or not replayable) makes every
         * later attempt pointless. @return true when this call broke the latch.
         */
        synchronized boolean breakCopy(String reason) {
            if (broken) {
                return false;
            }
            broken = true;
            breakReason = reason;
            return true;
        }

        synchronized String breakReason() {
            return breakReason;
        }

        /** @return true when this failure crossed the threshold (log the warning then). */
        synchronized boolean recordFailure() {
            if (broken) {
                return false;
            }
            return ++failures >= 2 && (broken = true);
        }

        synchronized void recordSuccess() {
            if (!broken) {
                failures = 0;
            }
        }
    }

    /**
     * A staging-table bulk merge cannot continue for this pass (COPY/materialization
     * failure). Retryable: the chunk retry notices the broken table latch and replays the
     * chunk through the established batched upsert.
     */
    private static final class StagingFallbackException extends SQLException {
        StagingFallbackException(String message) {
            super(message);
        }

        StagingFallbackException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private record CachedCopyLatch(CopyLatch latch, long at) {
    }

    private final Map<String, CachedCopyLatch> copyLatches =
            new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Staging has its own latch: a broken COPY/LOAD DATA protocol must not disable the
     * set-based staging merge for the remaining chunks. The staging table is empty, so the
     * ordinary batched INSERT can fill it without either protocol, and the merge still runs
     * as one statement. Only a failure of the staging write/merge itself (reported as
     * {@link StagingFallbackException}) breaks this one.
     */
    private final Map<String, CachedCopyLatch> stagingLatches =
            new java.util.concurrent.ConcurrentHashMap<>();

    private CopyLatch copyLatch(SyncContext ctx, String targetTable) {
        return latchFor(copyLatches, ctx, targetTable);
    }

    private CopyLatch stagingLatch(SyncContext ctx, String targetTable) {
        return latchFor(stagingLatches, ctx, targetTable);
    }

    private static CopyLatch latchFor(Map<String, CachedCopyLatch> latches, SyncContext ctx,
                                      String targetTable) {
        long now = System.currentTimeMillis();
        String key = cacheProjectId(ctx) + "|" + targetDbId(ctx) + "|" + ctx.getTargetSchema()
                + "|" + targetTable.toUpperCase(java.util.Locale.ROOT);
        CachedCopyLatch existing = latches.get(key);
        if (existing != null && now - existing.at() < COPY_LATCH_TTL_MS) {
            return existing.latch();
        }
        if (existing != null) {
            latches.remove(key, existing);
        }
        // Sweep expired siblings only on a miss, not on every chunk write: the per-call
        // removeIf scanned every cached latch across all tables on a hot parallel load.
        if (latches.size() > 64) {
            latches.entrySet().removeIf(e -> now - e.getValue().at() >= COPY_LATCH_TTL_MS);
        }
        CopyLatch latch = new CopyLatch();
        latches.put(key, new CachedCopyLatch(latch, now));
        return latch;
    }

    private record LocalInfileProbe(boolean enabled, long at) {
    }

    private static final long LOCAL_INFILE_PROBE_TTL_MS = 5 * 60_000L;

    /** Server-side {@code local_infile}, asked once per target (5-minute TTL). */
    private final Map<String, LocalInfileProbe> localInfileProbes =
            new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Whether the MySQL-family target will accept {@code LOAD DATA LOCAL INFILE}.
     *
     * <p>The server rejects it with error 3948 when its global {@code local_infile} is OFF,
     * and no client-side URL parameter can override that. The old behavior paid a full
     * segment render plus one failed statement and a WARN per table on every full load.
     * A probe failure (a fork without the variable, a permission error, a transient) keeps
     * the previous attempt-and-fallback behavior rather than silently disabling the path.
     */
    boolean mysqlLocalInfileEnabled(Connection targetConn, SyncContext ctx) {
        String key = cacheProjectId(ctx) + "|" + targetDbId(ctx);
        long now = System.currentTimeMillis();
        LocalInfileProbe cached = localInfileProbes.get(key);
        if (cached != null && now - cached.at() < LOCAL_INFILE_PROBE_TTL_MS) {
            return cached.enabled();
        }
        boolean enabled = true;
        try (Statement st = targetConn.createStatement();
             ResultSet rs = st.executeQuery("SELECT @@global.local_infile")) {
            if (rs.next()) {
                enabled = rs.getInt(1) != 0;
            }
        } catch (SQLException | RuntimeException unknown) {
            enabled = true;
        }
        boolean firstOff = !enabled && (cached == null || cached.enabled());
        localInfileProbes.put(key, new LocalInfileProbe(enabled, now));
        if (firstOff) {
            log.info("MySQL target for project {} reports local_infile=OFF; full loads use"
                    + " batched INSERT. Enable it on the server (SET PERSIST local_infile = ON,"
                    + " requires SYSTEM_VARIABLES_ADMIN) to use the LOAD DATA fast path",
                    cacheProjectId(ctx));
        }
        return enabled;
    }

    /** Unique suffix for the transient UNLOGGED staging tables of a bulk-merge load. */
    /**
     * Staging table reused across the chunks of one table load on one thread. Key
     * {@code projectId|TABLE|threadId}; created on the first chunk, TRUNCATEd between
     * chunks and dropped when the table's load ends. Parallel workers each get their own.
     */
    private final Map<String, String> reusableStagingTables =
            new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Staging keys whose CREATE failed (no privilege, missing column, fork refusal). The
     * pass calls the writer once per chunk, so without this every chunk of every table
     * would retry the same doomed DDL — hundreds of failed statements and WARNs per pass
     * for a target account that simply cannot create tables.
     */
    private final Map<String, Long> stagingUnavailableUntil =
            new java.util.concurrent.ConcurrentHashMap<>();

    private static final long STAGING_UNAVAILABLE_TTL_MS = 300_000L;

    private static final java.util.concurrent.atomic.AtomicLong STAGING_SEQ =
            new java.util.concurrent.atomic.AtomicLong();

    /**
     * Creates the per-pass staging table for a non-empty target: an UNLOGGED copy of the
     * target's synced columns (types/collation inherited) with no keys or indexes. Returns
     * null when the target refuses (no CREATE privilege, a column the target lost, a
     * non-native PG fork); the caller then keeps the batched upsert for this pass.
     */
    private String createStagingTable(Connection targetConn, SyncContext ctx,
                                      String targetTable, List<String> columns) {
        String name = stagingName(ctx, targetTable);
        java.util.Map<String, String> casts = ctx.getTargetConfig() != null
                && ctx.getTargetConfig().effectiveType() == DatabaseType.SQLSERVER
                ? identityCastTypesCached(targetConn, ctx, targetTable)
                : java.util.Map.of();
        if (casts == null) {
            return null;                 // identity metadata unavailable: batched upsert
        }
        String sql = stagingCreateSql(ctx.getTargetDialect(), ctx.getTargetSchema(),
                name, targetTable, columns, casts);
        // The DDL runs inside the pass's target transaction. A failed CREATE aborts that
        // transaction on PostgreSQL, which would make the promised batched fallback die on
        // 25P02; a savepoint keeps the connection usable.
        java.sql.Savepoint savepoint = null;
        try {
            savepoint = targetConn.setSavepoint("jync_stage");
        } catch (SQLException | RuntimeException ignored) {
            // Autocommit or a driver without savepoints: a failed DDL is either harmless
            // (implicit commit on MySQL/Oracle) or the caller's rollback handles it.
        }
        try (Statement st = targetConn.createStatement()) {
            JdbcUtil.applyQueryTimeout(st, properties.getQueryTimeoutSeconds());
            st.execute(sql);
            log.debug("Bulk-merge baseline of {} stages its rows in {}", targetTable, name);
            return name;
        } catch (SQLException | RuntimeException e) {
            if (savepoint != null) {
                try {
                    targetConn.rollback(savepoint);
                } catch (SQLException | RuntimeException rollbackError) {
                    log.warn("Could not roll back the failed staging DDL for {} ({}); the"
                            + " transaction may be left aborted", targetTable,
                            rollbackError.getMessage());
                }
            }
            log.warn("Bulk-merge baseline for {} is unavailable ({}); using batched upsert",
                    targetTable, e.getMessage());
            return null;
        } finally {
            if (savepoint != null) {
                try {
                    targetConn.releaseSavepoint(savepoint);
                } catch (SQLException | RuntimeException ignored) {
                    // Releasing after a rollback-to-savepoint may fail; harmless.
                }
            }
        }
    }

    /** The staging DDL: types cloned from the target, no keys or indexes. */
    static String stagingCreateSql(SqlDialect dialect, String schema, String stagingTable,
                                   String targetTable, List<String> columns) {
        return stagingCreateSql(dialect, schema, stagingTable, targetTable, columns,
                java.util.Map.of());
    }

    /**
     * @param castTypes SQL Server only: columns to wrap as {@code CAST(col AS type)}. SQL
     *     Server's {@code SELECT ... INTO} copies the IDENTITY property (verified on 2022),
     *     which would make the staging BulkCopy generate new keys instead of carrying the
     *     source's explicit values; a CAST expression drops it. Empty elsewhere.
     */
    static String stagingCreateSql(SqlDialect dialect, String schema, String stagingTable,
                                   String targetTable, List<String> columns,
                                   java.util.Map<String, String> castTypes) {
        String stage = dialect.qualify(schema, stagingTable);
        String target = dialect.qualify(schema, targetTable);
        String columnList = columns.stream().map(dialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        if (dialect.family() == DatabaseType.DialectFamily.SQLSERVER) {
            // T-SQL's CTAS is SELECT ... INTO; an always-false predicate keeps it empty.
            String select = columns.stream()
                    .map(column -> {
                        String quoted = dialect.quoteIdentifier(column);
                        String cast = castTypeFor(castTypes, column);
                        return cast == null ? quoted
                                : "CAST(" + quoted + " AS " + cast + ") AS " + quoted;
                    })
                    .collect(java.util.stream.Collectors.joining(", "));
            return "SELECT " + select + " INTO " + stage + " FROM " + target
                    + " WHERE 1=0";
        }
        if (dialect.family() == DatabaseType.DialectFamily.MYSQL
                || dialect.family() == DatabaseType.DialectFamily.ORACLE) {
            // MySQL and Oracle have no UNLOGGED; CTAS with an always-false predicate copies
            // the column types without rows, indexes or constraints.
            return "CREATE TABLE " + stage + " AS SELECT " + columnList + " FROM " + target
                    + " WHERE 1=0";
        }
        return "CREATE UNLOGGED TABLE " + stage + " AS SELECT " + columnList + " FROM "
                + target + " WITH NO DATA";
    }

    /**
     * SQL Server's sys.columns reports the physical target column spelling (after any case
     * policy), while source metadata carries the source spelling. Match the cast type
     * case-insensitively so a case-converted identity column is still CAST away.
     */
    private static String castTypeFor(java.util.Map<String, String> castTypes,
                                      String column) {
        if (castTypes == null || castTypes.isEmpty() || column == null) {
            return null;
        }
        String direct = castTypes.get(column);
        if (direct != null) {
            return direct;
        }
        for (java.util.Map.Entry<String, String> entry : castTypes.entrySet()) {
            if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(column)) {
                return entry.getValue();
            }
        }
        return null;
    }

    /**
     * One set-based merge for a staged chunk: {@code INSERT ... SELECT ... ON CONFLICT (pk)
     * DO UPDATE}. Non-PK unique conflicts still fail exactly like the row-wise upsert does.
     */
    private int mergeStagingTable(Connection targetConn, SyncContext ctx, String targetTable,
                                  String stagingTable, List<String> columns,
                                  List<String> pkColumns) throws SQLException {
        return mergeStagingTable(targetConn, ctx, targetTable, stagingTable, columns, pkColumns,
                false);
    }

    private int mergeStagingTable(Connection targetConn, SyncContext ctx, String targetTable,
                                  String stagingTable, List<String> columns,
                                  List<String> pkColumns, boolean guardUnchanged)
            throws SQLException {
        String sql = stagingMergeSql(ctx.getTargetDialect(), ctx.getTargetSchema(), targetTable,
                stagingTable, columns, pkColumns, guardUnchanged);
        int affected;
        try (Statement st = targetConn.createStatement()) {
            JdbcUtil.applyQueryTimeout(st, properties.getCopyTimeoutSeconds());
            affected = st.executeUpdate(sql);
        }
        ctx.requireLease();
        return affected;
    }

    /**
     * SQL Server: identity columns of the target, with the type to CAST them to in the
     * staging SELECT. {@code SELECT ... INTO} copies the IDENTITY property; a CAST
     * expression is a plain column, so the staging BulkCopy carries the explicit source
     * values instead of letting the server generate new keys.
     */
    /**
     * The identity-cast map for staging creation, cached for {@link #GUARD_VERDICT_TTL_MS}:
     * the dictionary query otherwise ran on every pass of a non-empty SQL Server load.
     */
    private Map<String, String> identityCastTypesCached(Connection targetConn, SyncContext ctx,
                                                        String targetTable) {
        String key = cacheProjectId(ctx) + "|" + ctx.getTargetSchema() + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT) + "|" + targetDbId(ctx);
        long now = System.currentTimeMillis();
        CachedIdentityCasts cached = identityCastsByTable.get(key);
        if (cached != null && now - cached.at() < GUARD_VERDICT_TTL_MS) {
            return cached.casts();
        }
        Map<String, String> casts = identityCastTypes(targetConn, ctx, targetTable);
        identityCastsByTable.put(key, new CachedIdentityCasts(casts, now));
        return casts;
    }

    static java.util.Map<String, String> identityCastTypes(Connection targetConn,
                                                           SyncContext ctx,
                                                           String targetTable) {
        java.util.Map<String, String> casts = new java.util.LinkedHashMap<>();
        String qualified = mssqlQualified(ctx, targetTable);
        String sql = "SELECT c.name, t.name, c.precision, c.scale FROM sys.columns c"
                + " JOIN sys.types t ON c.user_type_id = t.user_type_id"
                + " WHERE c.object_id = OBJECT_ID(?) AND c.is_identity = 1";
        try (PreparedStatement ps = targetConn.prepareStatement(sql)) {
            ps.setString(1, qualified);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String type = rs.getString(2).toLowerCase(java.util.Locale.ROOT);
                    if ("decimal".equals(type) || "numeric".equals(type)) {
                        type = "decimal(" + rs.getInt(3) + "," + rs.getInt(4) + ")";
                    }
                    casts.put(rs.getString(1), type);
                }
            }
        } catch (SQLException e) {
            // A staging table cloned without the CAST keeps the IDENTITY property, and
            // BulkCopy would generate new keys instead of carrying the source's, so the
            // merge can never match. Refuse the staging path rather than guess: null tells
            // the caller to keep the batched upsert for this pass.
            log.warn("Could not read identity columns of {} ({}); skipping the staging"
                    + " merge for this pass", targetTable, e.getMessage());
            return null;
        }
        return casts;
    }

    private static String stagingChangeGuard(List<String> updatable, SqlDialect dialect,
                                               String leftAlias, String rightAlias) {
        if (updatable == null || updatable.isEmpty()) {
            return null;
        }
        return "(" + updatable.stream().map(column -> {
            String left = leftAlias + "." + dialect.quoteIdentifier(column);
            String right = rightAlias + "." + dialect.quoteIdentifier(column);
            return left + " <> " + right
                    + " OR (" + left + " IS NULL AND " + right + " IS NOT NULL)"
                    + " OR (" + left + " IS NOT NULL AND " + right + " IS NULL)";
        }).collect(java.util.stream.Collectors.joining(" OR ")) + ")";
    }

    /** The set-based merge statement; kept static so the SQL shape is unit-testable. */
    static String stagingMergeSql(SqlDialect dialect, String schema, String targetTable,
                                  String stagingTable, List<String> columns,
                                  List<String> pkColumns) {
        return stagingMergeSql(dialect, schema, targetTable, stagingTable, columns, pkColumns,
                false);
    }

    static String stagingMergeSql(SqlDialect dialect, String schema, String targetTable,
                                  String stagingTable, List<String> columns,
                                  List<String> pkColumns, boolean guardUnchanged) {
        String target = dialect.qualify(schema, targetTable);
        String stage = dialect.qualify(schema, stagingTable);
        String columnList = columns.stream().map(dialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        java.util.Set<String> keys = new java.util.HashSet<>();
        for (String pk : pkColumns) {
            keys.add(pk.toUpperCase(java.util.Locale.ROOT));
        }
        String conflict = pkColumns.stream().map(dialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        if (dialect.family() == DatabaseType.DialectFamily.SQLSERVER) {
            String on = pkColumns.stream()
                    .map(column -> "t." + dialect.quoteIdentifier(column) + " = s."
                            + dialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(" AND "));
            List<String> updatable = columns.stream()
                    .filter(column -> !keys.contains(column.toUpperCase(java.util.Locale.ROOT)))
                    .toList();
            String updates = updatable.stream()
                    .map(column -> "t." + dialect.quoteIdentifier(column) + " = s."
                            + dialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(", "));
            String insertValues = columns.stream()
                    .map(column -> "s." + dialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(", "));
            StringBuilder merge = new StringBuilder("MERGE INTO ").append(target)
                    .append(" AS t USING (SELECT ").append(columnList).append(" FROM ")
                    .append(stage).append(") AS s ON (").append(on).append(')');
            if (!updates.isEmpty()) {
                merge.append(" WHEN MATCHED");
                if (guardUnchanged) {
                    String guard = stagingChangeGuard(updatable, dialect, "t", "s");
                    if (guard != null) {
                        merge.append(" AND ").append(guard);
                    }
                }
                merge.append(" THEN UPDATE SET ").append(updates);
            }
            merge.append(" WHEN NOT MATCHED THEN INSERT (").append(columnList)
                    .append(") VALUES (").append(insertValues).append(");");
            return merge.toString();
        }
        if (dialect.family() == DatabaseType.DialectFamily.ORACLE
                || (dialect.family() == DatabaseType.DialectFamily.POSTGRES
                    && !dialect.supportsOnConflictUpsert())) {
            String on = pkColumns.stream()
                    .map(column -> "t." + dialect.quoteIdentifier(column) + " = s."
                            + dialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(" AND "));
            List<String> updatable = columns.stream()
                    .filter(column -> !keys.contains(column.toUpperCase(java.util.Locale.ROOT)))
                    .toList();
            String updates = updatable.stream()
                    .map(column -> "t." + dialect.quoteIdentifier(column) + " = s."
                            + dialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(", "));
            String insertValues = columns.stream()
                    .map(column -> "s." + dialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(", "));
            StringBuilder merge = new StringBuilder("MERGE INTO ").append(target)
                    .append(" t USING (SELECT ").append(columnList).append(" FROM ")
                    .append(stage).append(") s ON (").append(on).append(')');
            if (!updates.isEmpty()) {
                merge.append(" WHEN MATCHED THEN UPDATE SET ").append(updates);
                if (guardUnchanged) {
                    String guard = stagingChangeGuard(updatable, dialect, "t", "s");
                    if (guard != null) {
                        merge.append(" WHERE ").append(guard);
                    }
                }
            }
            merge.append(" WHEN NOT MATCHED THEN INSERT (").append(columnList)
                    .append(") VALUES (").append(insertValues).append(')');
            return merge.toString();
        }
        if (dialect.family() == DatabaseType.DialectFamily.MYSQL) {
            // MySQL has no ON CONFLICT: its duplicate-key clause fires on ANY unique key,
            // not just the primary key (docs note the difference from the PG form).
            String updates = columns.stream()
                    .filter(column -> !keys.contains(column.toUpperCase(java.util.Locale.ROOT)))
                    .map(column -> dialect.quoteIdentifier(column) + " = VALUES("
                            + dialect.quoteIdentifier(column) + ")")
                    .collect(java.util.stream.Collectors.joining(", "));
            String tail;
            if (updates.isEmpty()) {
                String firstKey = dialect.quoteIdentifier(pkColumns.get(0));
                tail = " ON DUPLICATE KEY UPDATE " + firstKey + " = " + firstKey;
            } else {
                tail = " ON DUPLICATE KEY UPDATE " + updates;
            }
            return "INSERT INTO " + target + " (" + columnList + ") SELECT " + columnList
                    + " FROM " + stage + tail;
        }
        List<String> updatable = columns.stream()
                .filter(column -> !keys.contains(column.toUpperCase(java.util.Locale.ROOT)))
                .toList();
        String updates = updatable.stream()
                .map(column -> dialect.quoteIdentifier(column) + " = EXCLUDED."
                        + dialect.quoteIdentifier(column))
                .collect(java.util.stream.Collectors.joining(", "));
        if (guardUnchanged && dialect.family() == DatabaseType.DialectFamily.POSTGRES
                && dialect.supportsUpsertGuard() && !updatable.isEmpty()) {
            String guard = updatable.stream()
                    .map(column -> "jync_t." + dialect.quoteIdentifier(column)
                            + " IS DISTINCT FROM EXCLUDED."
                            + dialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(" OR "));
            return "INSERT INTO " + target + " AS jync_t (" + columnList + ") SELECT "
                    + columnList + " FROM " + stage + " ON CONFLICT (" + conflict
                    + ") DO UPDATE SET " + updates + " WHERE (" + guard + ")";
        }
        return "INSERT INTO " + target + " (" + columnList + ") SELECT " + columnList
                + " FROM " + stage + " ON CONFLICT (" + conflict + ")"
                + (updates.isEmpty() ? " DO NOTHING" : " DO UPDATE SET " + updates);
    }

    /** Best-effort drop; a failed drop is retried by the next full load's cleanup. */
    /** Project id for cache keys; hand-built test contexts may have no project. */
    private static long cacheProjectId(SyncContext ctx) {
        return ctx.getProject() == null ? -1L : ctx.projectId();
    }

    /** Stable reuse key: one staging table per table load per worker thread. */
    private static String stagingReuseKey(SyncContext ctx, String targetTable) {
        return cacheProjectId(ctx) + "|" + targetTable.toUpperCase(java.util.Locale.ROOT)
                + "|" + Thread.currentThread().getId();
    }

    /**
     * Empties a reused staging table between chunks. TRUNCATE is DDL on some targets, so a
     * failure (dropped by an operator, an aborted transaction) returns false and the caller
     * recreates it.
     */
    private boolean truncateStagingTable(Connection targetConn, SyncContext ctx, String name) {
        try (Statement st = targetConn.createStatement()) {
            JdbcUtil.applyQueryTimeout(st, properties.getQueryTimeoutSeconds());
            st.execute("TRUNCATE TABLE "
                    + ctx.getTargetDialect().qualify(ctx.getTargetSchema(), name));
            return true;
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not reuse staging table {} ({}); recreating it", name,
                    e.getMessage());
            return false;
        }
    }

    /** Drops every reusable staging table this table load left for any worker thread. */
    private void dropReusableStaging(Connection targetConn, SyncContext ctx,
                                     String targetTable) {
        String prefix = cacheProjectId(ctx) + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT) + "|";
        for (Map.Entry<String, String> entry
                : new ArrayList<>(reusableStagingTables.entrySet())) {
            if (!entry.getKey().startsWith(prefix)) {
                continue;
            }
            reusableStagingTables.remove(entry.getKey());
            dropStagingTableQuietly(targetConn, ctx, entry.getValue());
        }
    }

    private void dropStagingTableQuietly(Connection targetConn, SyncContext ctx, String name) {
        DatabaseType stagingTarget = ctx.getTargetConfig() == null ? null
                : ctx.getTargetConfig().effectiveType();
        // YashanDB is Oracle-compatible: it has no DROP TABLE IF EXISTS and exposes the
        // Oracle dictionary, so it follows the same branch as Oracle/DM.
        boolean oracle = stagingTarget == DatabaseType.ORACLE
                || stagingTarget == DatabaseType.YASHANDB;
        boolean sqlserver = stagingTarget == DatabaseType.SQLSERVER;
        String qualified = ctx.getTargetDialect().qualify(ctx.getTargetSchema(), name);
        // Oracle has no DROP TABLE IF EXISTS (missing table = ORA-00942); older SQL Server
        // versions lack it too, so use OBJECT_ID there.
        String sql;
        if (oracle) {
            sql = "DROP TABLE " + qualified;
        } else if (sqlserver) {
            sql = "IF OBJECT_ID(N'" + qualified.replace("'", "''")
                    + "', N'U') IS NOT NULL DROP TABLE " + qualified;
        } else {
            sql = "DROP TABLE IF EXISTS " + qualified;
        }
        try (Statement st = targetConn.createStatement()) {
            st.execute(sql);
        } catch (SQLException e) {
            if (oracle && e.getErrorCode() == 942) {
                return;
            }
            log.debug("Could not drop staging table {} ({}); it will be cleaned on the next"
                    + " full load", name, e.getMessage());
        } catch (RuntimeException e) {
            log.debug("Could not drop staging table {} ({}); it will be cleaned on the next"
                    + " full load", name, e.getMessage());
        }
    }

    /**
     * Drops this table's leftover staging tables before a new full load starts. Runs before
     * any parallel worker exists, so it cannot remove a table another worker is using.
     */
    private void cleanupStagingTables(Connection targetConn, SyncContext ctx,
                                      String targetTable) {
        if (!bulkMergeEnabled(ctx) || ctx.getTargetConfig() == null
                || ctx.getTargetDialect() == null) {
            return;
        }
        boolean mysql = ctx.resolveTargetFamily() == DatabaseType.DialectFamily.MYSQL;
        DatabaseType targetType = ctx.getTargetConfig().effectiveType();
        boolean oracle = targetType == DatabaseType.ORACLE;
        boolean oracleCatalog = oracle || targetType == DatabaseType.DM
                || targetType == DatabaseType.YASHANDB;
        boolean sqlserver = targetType == DatabaseType.SQLSERVER;
        boolean pgFamily = targetType == DatabaseType.POSTGRESQL
                || targetType == DatabaseType.KINGBASE;
        if (!mysql && !oracleCatalog && !sqlserver && !pgFamily) {
            return;
        }
        String prefix = stagingPrefix(ctx, targetTable);
        if (ctx.getTargetDialect() != null) {
            // The staging table is created through quoteIdentifier, so its physical spelling
            // follows the project's target case policy (PostgreSQL catalogs are case-sensitive).
            prefix = ctx.getTargetDialect().resolveTargetIdentifier(prefix);
        }
        // ESCAPE '!': the prefix contains literal underscores, which LIKE would otherwise
        // treat as single-character wildcards and match another table's staging table.
        String pattern = prefix.replace("!", "!!").replace("%", "!%").replace("_", "!_")
                + "%";
        List<String> stale = new ArrayList<>();
        if (mysql) {
            String schema = ctx.getTargetSchema();
            String where = schema == null || schema.isBlank()
                    ? "table_schema = DATABASE()" : "table_schema = ?";
            try (PreparedStatement ps = targetConn.prepareStatement(
                    "SELECT table_name FROM information_schema.tables WHERE " + where
                            + " AND table_name LIKE ? ESCAPE '!'")) {
                int index = 1;
                if (schema != null && !schema.isBlank()) {
                    ps.setString(index++, schema);
                }
                ps.setString(index, pattern);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        stale.add(rs.getString(1));
                    }
                }
            } catch (SQLException e) {
                log.debug("Could not list stale staging tables for {}: {}",
                        targetTable, e.getMessage());
                return;
            }
        } else if (sqlserver) {
            String schema = ctx.getTargetSchema();
            String where = schema == null || schema.isBlank()
                    ? "TABLE_SCHEMA = SCHEMA_NAME()" : "TABLE_SCHEMA = ?";
            try (PreparedStatement ps = targetConn.prepareStatement(
                    "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES"
                            + " WHERE TABLE_TYPE = 'BASE TABLE' AND " + where
                            + " AND TABLE_NAME LIKE ? ESCAPE '!'")) {
                int index = 1;
                if (schema != null && !schema.isBlank()) {
                    ps.setString(index++, schema);
                }
                ps.setString(index, pattern);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        stale.add(rs.getString(1));
                    }
                }
            } catch (SQLException e) {
                log.debug("Could not list stale staging tables for {}: {}",
                        targetTable, e.getMessage());
                return;
            }
        } else if (oracleCatalog) {
            String schema = ctx.getTargetSchema();
            String upper = pattern.toUpperCase(java.util.Locale.ROOT);
            String sql = schema == null || schema.isBlank()
                    ? "SELECT table_name FROM user_tables WHERE UPPER(table_name) LIKE ? ESCAPE '!'"
                    : "SELECT table_name FROM all_tables WHERE UPPER(owner) = UPPER(?)"
                            + " AND UPPER(table_name) LIKE ? ESCAPE '!'";
            try (PreparedStatement ps = targetConn.prepareStatement(sql)) {
                int index = 1;
                if (schema != null && !schema.isBlank()) {
                    ps.setString(index++, schema);
                }
                ps.setString(index, upper);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        stale.add(rs.getString(1));
                    }
                }
            } catch (SQLException e) {
                log.debug("Could not list stale staging tables for {}: {}",
                        targetTable, e.getMessage());
                return;
            }
        } else {
            String schema = ctx.getTargetSchema();
            String where = schema == null || schema.isBlank()
                    ? "schemaname = current_schema()" : "schemaname = ?";
            try (PreparedStatement ps = targetConn.prepareStatement(
                    "SELECT tablename FROM pg_tables WHERE " + where
                            + " AND tablename LIKE ? ESCAPE '!'")) {
                int index = 1;
                if (schema != null && !schema.isBlank()) {
                    ps.setString(index++, schema);
                }
                ps.setString(index, pattern);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        stale.add(rs.getString(1));
                    }
                }
            } catch (SQLException e) {
                log.debug("Could not list stale staging tables for {}: {}",
                        targetTable, e.getMessage());
                return;
            }
        }
        for (String name : stale) {
            dropStagingTableQuietly(targetConn, ctx, name);
        }
    }

    /**
     * Project override when set, otherwise the deployment default. Native PostgreSQL and
     * KingbaseES default it on: staging reuse makes the set-based merge the faster path for
     * non-empty targets, and the writer falls back to batched upsert when the target refuses
     * CREATE/DROP. Other families stay opt-in pending real-world benchmarks.
     */
    private boolean bulkMergeEnabled(SyncContext ctx) {
        Boolean project = ctx.getConfig() == null
                ? null : ctx.getConfig().getBulkMergeBaseline();
        if (project != null) {
            return project;
        }
        if (properties.isBulkMergeBaseline()) {
            return true;
        }
        DatabaseType target = ctx.effectiveTargetType();
        return target == DatabaseType.POSTGRESQL || target == DatabaseType.KINGBASE;
    }

    private static String stagingPrefix(SyncContext ctx, String targetTable) {
        // Compact on purpose: Oracle 11g identifiers are limited to 30 bytes. Base-36
        // project/sequence plus a six-character table hash stays well inside that limit and
        // is still unique per project + table + pass.
        String project = Long.toString(ctx.projectId(), 36);
        String hash = Integer.toHexString(
                targetTable.toUpperCase(java.util.Locale.ROOT).hashCode());
        if (hash.length() > 6) {
            hash = hash.substring(0, 6);
        }
        return "jy_stg_" + project + "_" + hash + "_";
    }

    private static String stagingName(SyncContext ctx, String targetTable) {
        return stagingPrefix(ctx, targetTable)
                + Long.toString(STAGING_SEQ.incrementAndGet(), 36);
    }

    /**
     * Targets already proven non-empty. The probe behind {@link #useInsertFirst} is one
     * {@code SELECT ... LIMIT 1} per table per cycle; a target that once returned a row never
     * becomes empty by itself, so after the first probe the answer is final until a truncate
     * or a project reset evicts the entry. Keyed {@code projectId:TABLE}.
     */
    private final java.util.Set<String> knownNonEmptyTargets =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** Tables already logged once as using the PG/Kingbase COPY OUT -> COPY IN passthrough. */
    private final java.util.Set<String> pgCopyPassthroughNotices =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** Tables already logged once as falling back from the same-product COPY passthrough. */
    private final java.util.Set<String> pgCopyPassthroughFallbackNotices =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** Tables already logged once with their selected full-load path and fallback reason. */
    private final java.util.Set<String> fullLoadPathNotices =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** Tables already logged once as using the incremental staging bulk path. */
    private final java.util.Set<String> incrementalBulkNotices =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** Tables already logged once as using same-instance direct incremental DML. */
    private final java.util.Set<String> incrementalServerCopyNotices =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** Tables already logged once as using incremental COPY OUT -> COPY IN passthrough. */
    private final java.util.Set<String> incrementalPgCopyNotices =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** Tables temporarily blocked from incremental PG COPY passthrough after a precommit failure. */
    private final Map<String, Long> incrementalPgCopyBlocked =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** Per-table COPY passthrough plans (column mapping/type validation) cached across chunks. */
    private final Map<String, CachedSameProductCopyPlan> sameProductCopyPlans =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** Tables whose same-instance server-side SQL attempt failed; skip retrying per chunk. */
    private final Map<String, Long> sameInstanceServerCopyBlocked =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** Empty-target direct INSERT attempts that failed pre-commit; skip while staging runs. */
    private final Map<String, Long> sameInstanceDirectEmptyBlocked =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** Tables where a parallel incremental attempt failed recently; retry sequentially. */
    private final Map<String, Long> parallelIncrementalBlocked =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** Cached result of verifying source/target/staging text-PK collations match. */
    private final Map<String, CachedGuardVerdict> sameInstanceTextPkCollation =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** Server identity cached per live connection (weak keys: pool connections die with them). */
    private final Map<Connection, ServerDatabase> serverDatabaseCache =
            java.util.Collections.synchronizedMap(new java.util.WeakHashMap<>());

    private record SameProductCopyPlan(String projection, List<String> sourceNames,
                                       List<String> targetNames,
                                       List<String> pkTargetNames, List<Integer> pkTypes,
                                       List<String> pkTypeNames) {
    }

    private record CachedSameProductCopyPlan(SameProductCopyPlan plan, long at) {
    }

    /**
     * Drops everything cached for one project. Called from the engine's
     * evictProjectCaches on reset/delete; without it these maps lived for the whole process
     * and a schema/endpoint switch could reuse a spelling or size computed elsewhere.
     */
    public void evictProject(Long projectId) {
        if (projectId == null) {
            return;
        }
        String prefix = projectId + ":";
        guardedScanNotices.removeIf(key -> key.startsWith(prefix));
        cursorIndexChecked.removeIf(key -> key.startsWith(prefix));
        cursorIndexVerdicts.keySet().removeIf(key -> key.startsWith(prefix));
        nullCursorChecked.removeIf(key -> key.startsWith(prefix));
        knownNonEmptyTargets.removeIf(key -> key.startsWith(prefix));
        pgCopyPassthroughNotices.removeIf(key -> key.startsWith(prefix));
        pgCopyPassthroughFallbackNotices.removeIf(key -> key.startsWith(prefix));
        fullLoadPathNotices.removeIf(key -> key.startsWith(prefix));
        incrementalBulkNotices.removeIf(key -> key.startsWith(prefix));
        incrementalServerCopyNotices.removeIf(key -> key.startsWith(prefix));
        incrementalPgCopyNotices.removeIf(key -> key.startsWith(prefix));
        sameProductCopyPlans.keySet().removeIf(key -> key.startsWith(projectId + "|"));
        FullLoadPathStats.evictProject(projectId);
        IncrementalPathStats.evictProject(projectId);
        String pipePrefix = projectId + "|";
        sameInstanceServerCopyBlocked.keySet().removeIf(key -> key.startsWith(pipePrefix));
        sameInstanceDirectEmptyBlocked.keySet().removeIf(key -> key.startsWith(pipePrefix));
        parallelIncrementalBlocked.keySet().removeIf(key -> key.startsWith(projectId + "|"));
        windowFunctionNotices.remove(projectId);
        incrementalPgCopyBlocked.keySet().removeIf(key -> key.startsWith(pipePrefix));
        sameInstanceTextPkCollation.keySet().removeIf(key -> key.startsWith(pipePrefix));
        nullCursorOverCap.keySet().removeIf(key -> key.startsWith(pipePrefix));
        nullCursorStates.keySet().removeIf(key -> key.startsWith(pipePrefix));
        nullCursorPresence.keySet().removeIf(key -> key.startsWith(pipePrefix));
        targetColumnSpellings.keySet().removeIf(key -> key.startsWith(pipePrefix));
        tableStats.keySet().removeIf(key -> key.startsWith(pipePrefix));
        guardVerdicts.keySet().removeIf(key -> key.startsWith(pipePrefix));
        cursorScales.keySet().removeIf(key -> key.startsWith(pipePrefix));
        targetCursorIndexVerdicts.keySet().removeIf(key -> key.startsWith(prefix));
        targetColumnsByTable.keySet().removeIf(key -> key.startsWith(pipePrefix));
        identityCastsByTable.keySet().removeIf(key -> key.startsWith(pipePrefix));
        generatedColumnsByTable.keySet().removeIf(key -> key.startsWith(pipePrefix));
        copyLatches.keySet().removeIf(key -> key.startsWith(pipePrefix));
        stagingLatches.keySet().removeIf(key -> key.startsWith(pipePrefix));
        localInfileProbes.keySet().removeIf(key -> key.startsWith(pipePrefix));
        packetCappedBatch.keySet().removeIf(key -> key.startsWith(pipePrefix));
        reusableStagingTables.keySet().removeIf(key -> key.startsWith(pipePrefix));
        stagingUnavailableUntil.keySet().removeIf(key -> key.startsWith(pipePrefix));
        sentinelCursorNotices.removeIf(key -> key.startsWith(pipePrefix));
        generatedColumnNotices.removeIf(key -> key.startsWith(prefix));
    }

    /** Cached schema-wide table sizes, used only to size a full-load chunk. */
    private final Map<String, CachedTableStats> tableStats =
            new java.util.concurrent.ConcurrentHashMap<>();
    private static final long TABLE_STATS_TTL_MS = 5 * 60_000L;

    private record CachedTableStats(Map<String, MetadataReader.TableStat> stats, long at) {
    }

    public DataSyncService(SyncProperties properties) {
        this(properties, null, null);
    }

    public DataSyncService(SyncProperties properties, ChunkCheckpointRepository checkpoints) {
        this(properties, checkpoints, null);
    }

    @Autowired
    public DataSyncService(SyncProperties properties, ChunkCheckpointRepository checkpoints,
                           com.qqmu.jync.config.I18nConfig.MessageSourceAccessorHolder messages) {
        this.properties = properties;
        this.checkpoints = checkpoints;
        this.messages = messages;
    }

    /** Outcome of synchronizing one table. */
    @Getter
    public static class TableSyncResult {
        // Counters are long throughout: one cycle over a multi-billion-row table would wrap
        // ints negative.
        /**
         * Rows read from the source and handed to the target. For a full-compare table this is
         * the whole table on every cycle, so it measures work done, not change delivered.
         */
        private long rowsWritten;
        /**
         * Rows this full load copied into the target, including the prefix a resumed load
         * inherited from an earlier attempt. Only meaningful while {@link #initialLoad} is set;
         * a recurring full-compare cycle keeps counting its actual changes instead.
         */
        private long rowsCopied;
        /** Rows the target inserted, where the target reports that distinctly. */
        private long rowsInserted;
        /** Rows the target updated, where the target reports that distinctly. */
        private long rowsUpdated;
        /**
         * Rows the target changed without saying whether it inserted or updated them. Most
         * targets cannot tell the two apart in an upsert's update count; those rows land here
         * and get attributed by sync phase instead of by what actually happened.
         */
        private long rowsChangedUnclassified;
        private long rowsDeleted;
        private boolean skipped;
        private String skipReason;
        private String error;
        /** The cursor value to persist, or null to leave the cursor untouched. */
        private String newCursorValue;
        @lombok.Setter
        private boolean initialLoad;
        /** Statistics-only source estimate captured at the start of a full load. */
        private Long fullLoadTotalRows;
        /** True when the caller already resolved the stats estimate for this cycle. */
        private boolean fullLoadEstimateProvided;
        /**
         * Set with {@code skipped} when the skip only suppresses the row reload: the deletion
         * scan still applies this cycle. Used by the "cursor column has no value" idle state,
         * where deletes (key-matched, not cursor-matched) must keep propagating.
         */
        private boolean deletionSyncStillValid;
        /**
         * Whether this table's full load is checkpointed and therefore resumable: true when the
         * keyset-chunked path ran, or when a keyless table ran as OFFSET pages; false when a
         * PK-less table fell back to the single streamed read (task book A1: the UI must say
         * such tables cannot resume); null when the question was not decided this cycle
         * (incremental cycle, chunking switched off).
         */
        @lombok.Setter
        private Boolean resumableLoad;
        private String resumeUnsupportedReason;
        /** One-time advisory surfaced in the change log (e.g. an unusable cursor column). */
        @lombok.Setter
        private String notice;

        /**
         * Total rows the target actually inserted or updated. This is the number worth showing a
         * user: an upsert of a row that already holds identical values counts for nothing, so a
         * full-compare cycle that found nothing new lands at zero rather than at the table's
         * row count.
         */
        public long getRowsChanged() {
            return rowsInserted + rowsUpdated + rowsChangedUnclassified;
        }

        /**
         * Records the rows deletion detection removed from the target. Package-private: the
         * counts are filled by the engine as it copies, never by callers. It matters because
         * {@code SyncStateWriter.advanceCursor} counts a delete as a delivered change, so a
         * delete-only cycle still moves the table's 上次同步.
         */
        void countDeletes(long rows) {
            rowsDeleted += rows;
        }

        public boolean isSuccess() {
            return error == null;
        }
    }

    /**
     * Row counts for one copy pass.
     *
     * <p>{@code read} and the change counts diverge whenever a write is a no-op — the same row
     * upserted twice is read twice but changed once. Keeping them apart is what lets the audit
     * log report a real change count instead of the size of the window we scanned.
     */
    private static final class WriteStats {
        private long read;
        private long inserted;
        private long updated;
        private long unclassified;
        /**
         * One operator-facing line about the write path that was actually used, e.g. why a
         * COPY/bulk fast path did not engage. Surfaced through {@link TableSyncResult#notice}
         * and therefore the change log; null when there is nothing to say.
         */
        private String notice;

        /** Rows the target actually inserted or updated; zero for an unchanged full-compare pass. */
        long changedRows() {
            return inserted + updated + unclassified;
        }

        /**
         * Counts one row read and periodically publishes live progress for a streamed full
         * load. Updating every 64 rows keeps the status page responsive without a map lookup
         * per row on multi-million-row tables.
         */
        void rowRead() {
            read++;
            if ((read & 63L) == 64L - 1L) {
                com.qqmu.jync.service.sync.FullLoadActivity.recordStreamRows(read);
            }
        }
    }

    private static void applyStats(TableSyncResult result, WriteStats stats) {
        result.rowsInserted = stats.inserted;
        result.rowsUpdated = stats.updated;
        result.rowsChangedUnclassified = stats.unclassified;
        if (result.notice == null) {
            result.notice = stats.notice;
        }
    }

    /**
     * Synchronizes one table's rows.
     *
     * <p>The caller supplies both connections and is responsible for the target transaction
     * boundary; this method sets no autocommit mode of its own beyond the batch commits it
     * performs, and returns the cursor value the caller must persist together with the
     * committed data.
     */
    public TableSyncResult syncTable(Connection sourceConn, Connection targetConn,
                                     TableMeta table, CursorStrategy strategy,
                                     SyncProgress progress, SyncContext ctx) {
        TableSyncResult result = new TableSyncResult();
        String targetTable = ctx.getConfig().targetTableName(table.getName());
        if (progress != null && (progress.getInitialLoadDone() == null
                || !progress.getInitialLoadDone())) {
            // SyncEngine already resolved and persisted the statistics estimate before the
            // data phase; reuse it instead of paying a second catalog estimate query per table.
            result.fullLoadTotalRows = progress.getFullLoadTotalRows();
            result.fullLoadEstimateProvided = true;
        }

        if (strategy.getKind() == CursorStrategy.Kind.NONE) {
            boolean loaded = progress.getInitialLoadDone() != null && progress.getInitialLoadDone();
            if (loaded) {
                result.skipped = true;
                // Deletes are matched by primary key, not by the cursor column, so a table
                // that cannot be incrementally read must still propagate them when the
                // switch is on. Previously the flag stayed false and the setting silently
                // did nothing for every NONE-cursor table.
                result.deletionSyncStillValid = table.hasPrimaryKey();
                result.skipReason = strategy.getRationale();
                return result;
            }
            // Even without an incremental strategy the table deserves one full load, so the
            // target is at least seeded with current contents.
            log.info("Table {} has no incremental strategy; performing one-time full load",
                    table.getName());
        }

        try {
            // A full load that completed without a usable cursor (the cursor column held no
            // non-NULL value, or the table was empty) must not be mistaken for "never
            // loaded" on every later cycle: that re-upserts the whole table on every poll,
            // and on a keyless table is refused outright once the target holds rows — a
            // permanent error with no way out. While the watermark is still null there is
            // nothing an incremental window could match either, so the table idles; the
            // moment the column gains a value the stored null cursor triggers the normal
            // full reload above and the marker clears.
            boolean loadedWithoutCursor = progress.getLastSyncValue() == null
                    && Boolean.TRUE.equals(progress.getFullLoadWithoutCursor())
                    && strategy.isIncremental();
            if (loadedWithoutCursor) {
                boolean watermarkPresent = readHighWatermark(sourceConn, table, strategy, ctx)
                        != null;
                // A keyed table whose cursor column is still all-NULL has no watermark yet,
                // but it can still deliver NULL-cursor rows through the same bounded NULL
                // scan used once a watermark exists (pk-range between full rescans), instead
                // of idling forever and missing newly inserted NULL rows.
                if (table.hasPrimaryKey() && !watermarkPresent
                        && strategy.isIncremental() && cursorMayBeNull(table, strategy)) {
                    return incrementalNullCursorScan(sourceConn, targetConn, table, targetTable,
                            strategy, ctx, result);
                }
                // A keyed table idles while the cursor column still has no value; once one
                // appears the stored null cursor triggers the normal full reload and the
                // marker clears. A keyless table cannot be re-inserted over existing rows,
                // so it may perform that one-time load only when the target is confirmed
                // empty; otherwise the skip reason spells out the remedy.
                boolean keylessSeedable = !table.hasPrimaryKey()
                        && watermarkPresent
                        && Boolean.TRUE.equals(
                                probeTargetEmpty(targetConn, ctx, targetTable));
                boolean shouldSkip = table.hasPrimaryKey() ? !watermarkPresent
                        : !keylessSeedable;
                if (shouldSkip) {
                    result.skipped = true;
                    result.deletionSyncStillValid = true;
                    result.skipReason = table.hasPrimaryKey()
                            ? "Cursor column " + strategy.getColumn()
                                    + " has no non-NULL value yet; the one-time full load"
                                    + " seeded the target, and nothing can be delivered until"
                                    + " it does"
                            : "Table has no primary key and its cursor column holds no value,"
                                    + " or the target already holds rows; empty the target and"
                                    + " reset the cursor to reload it";
                    return result;
                }
            }
            // A stored cursor the current strategy cannot parse — e.g. a full-compare "fc:"
            // fingerprint left behind by a switch to identity — must not be fed to the window
            // query as null: "> NULL" matches no rows, yet the cycle would still advance the
            // cursor to the watermark and permanently skip the undelivered range. Treat it as
            // no cursor at all; the full load re-delivers everything and stores a value the
            // strategy can read.
            boolean cursorUnusable = progress.getLastSyncValue() != null
                    && strategy.isIncremental()
                    && parseCursor(progress.getLastSyncValue(), strategy) == null;
            if (cursorUnusable) {
                log.warn("Stored cursor '{}' for {} is unreadable under the {} strategy;"
                                + " falling back to a full reload",
                        progress.getLastSyncValue(), table.getName(), strategy.getKind());
            }

            boolean isInitialLoad = progress.getInitialLoadDone() == null
                    || !progress.getInitialLoadDone()
                    || progress.getLastSyncValue() == null
                    || cursorUnusable;

            if (isInitialLoad) {
                result.initialLoad = true;
                // A crash can leave an UNLOGGED staging table behind; drop this table's
                // leftovers before any worker starts. Best-effort and only when the opt-in
                // bulk merge is enabled for a PostgreSQL target.
                cleanupStagingTables(targetConn, ctx, targetTable);
                return fullLoad(sourceConn, targetConn, table, targetTable, strategy, ctx, result);
            }
            if (strategy.getKind() == CursorStrategy.Kind.FULL_COMPARE) {
                if (!table.hasPrimaryKey()) {
                    // The one-time seed above already copied current contents. Re-running the
                    // full load on every later cycle would plain-INSERT every row (no key means
                    // no idempotent upsert), so the target grows without bound — and without a
                    // key inserts cannot be told from updates anyway. Skip until a key exists.
                    result.skipped = true;
                    result.skipReason = "Recurring full load skipped for keyless table "
                            + table.getName() + ": add a primary key to keep it in sync";
                    log.warn("Table {} has no primary key under FULL_COMPARE: only the one-time"
                            + " seed is applied; later cycles skip it to avoid duplicating rows."
                            + " Add a primary key to keep the table in sync.", table.getName());
                    return result;
                }
                return fullLoad(sourceConn, targetConn, table, targetTable, strategy, ctx, result);
            }
            return incrementalLoad(sourceConn, targetConn, table, targetTable, strategy,
                    progress, ctx, result);
        } catch (SQLException e) {
            String message = explainFailure(e, ctx.effectiveTargetType());
            log.error("Data sync failed for table {}: {}", table.getName(), message);
            result.error = message;
            // Deliberately leaves newCursorValue null so the window is retried next cycle.
            return result;
        }
    }

    /**
     * The failure text the change log will show, with the remedy appended where the driver's
     * own wording does not imply one.
     *
     * <p>"Statement cancelled due to timeout or client request" and "Connection is closed" are
     * driver and pool internals. An operator reading them in the change log cannot tell
     * whether to raise a limit, add an index, or do nothing and wait for the next cycle, so
     * the two patterns get that answer appended. Anything else is returned verbatim: inventing
     * advice for an error we do not recognise would only mislead.
     */
    static String explainFailure(SQLException e, DatabaseType targetType) {
        String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
        if (ranOutOfTime(e)) {
            return message + com.qqmu.jync.util.ErrorAdviceSuffixes.TIMEOUT_SUFFIX;
        }
        if (connectionWasRetired(e, message)) {
            return message + com.qqmu.jync.util.ErrorAdviceSuffixes.CONNECTION_RETIRED_SUFFIX;
        }
        return message + com.qqmu.jync.util.JdbcErrorAdvice.hintFor(message, targetType);
    }

    private static boolean ranOutOfTime(Throwable error) {
        Throwable current = error;
        // Causes and getNextException() are two separate chains a driver may use; a depth cap
        // keeps a self-referencing chain from looping.
        for (int depth = 0; current != null && depth < 10; depth++) {
            if (current instanceof java.sql.SQLTimeoutException) {
                return true;
            }
            Throwable next = current.getCause();
            if (next == null && current instanceof SQLException) {
                next = ((SQLException) current).getNextException();
            }
            current = next;
        }
        return false;
    }

    private static boolean connectionWasRetired(SQLException e, String message) {
        String state = e.getSQLState();
        if (state != null && state.startsWith("08")) {
            return true;
        }
        String lower = message.toLowerCase(java.util.Locale.ROOT);
        return lower.contains("connection is closed") || lower.contains("connection is broken")
                || lower.contains("connection has been closed");
    }

    /**
     * Reads and upserts the entire table, in pages, then records the current high-watermark
     * so subsequent runs can go incremental.
     *
     * <p>Index handling around a first full load: with {@code sync.full-load-drop-indexes} on a
     * PostgreSQL/KingbaseES target, secondary (non-unique, non-primary, non-exclusion) indexes
     * are dropped before the load and recreated afterwards: over a large baseline the per-row
     * maintenance of those indexes is a significant part of the write cost. Unique indexes —
     * including the primary key the upsert matches on — always stay, so correctness does not
     * depend on the reload finishing.
     *
     * <p>Partitioned tables are left alone: dropping a partitioned index drops every
     * partition's index, and {@code pg_get_indexdef} only returns the parent definition, so
     * the children could not be rebuilt from it. A failure to drop or recreate never fails
     * the load; a recreation failure logs the original {@code CREATE INDEX} statement.
     */
    private TableSyncResult fullLoad(Connection sourceConn, Connection targetConn,
                                     TableMeta table, String targetTable,
                                     CursorStrategy strategy,
                                     SyncContext ctx, TableSyncResult result) throws SQLException {
        // IoTDB TAG columns are nullable but form the composite key. A keyset-sampled load can
        // skip a NULL key without reading it, so prove no such row exists before any page runs;
        // the per-row check in RowReadPlan covers incremental windows.
        ctx.getSourceDialect().validateSourceTableData(sourceConn, ctx.getSourceSchema(), table);
        if (result.initialLoad) {
            // An initial/reload full load must probe the target's emptiness afresh: the
            // operator may have dropped or truncated the target since the last load in this
            // same process. A stale "target has rows" cache entry would keep the load off
            // the empty-target INSERT / LOAD DATA / COPY / BulkCopy fast paths forever.
            forgetTargetEmptinessCache(ctx, targetTable);
        }
        List<DroppedIndex> dropped = List.of();
        Long activityProjectId = ctx.getProject() == null ? null : ctx.getProject().getId();
        FullLoadActivity.begin(activityProjectId, table.getName());
        try {
            if (result.initialLoad && properties.isFullLoadDropIndexes()
                    && supportsIndexRebuild(ctx)) {
                dropped = dropNonUniqueIndexes(targetConn, ctx, targetTable);
            }
            TableSyncResult loaded = doFullLoad(sourceConn, targetConn, table, targetTable,
                    strategy, ctx, result);
            // An initial load keeps its live row count through the post-load steps until
            // SyncEngine persists the progress row; recurring/replay full loads have no such
            // step, so clear the hint as soon as the load returns.
            if (loaded == null || !loaded.isSuccess() || loaded.isSkipped()
                    || !loaded.isInitialLoad()) {
                FullLoadActivity.removeLive(activityProjectId, table.getName());
            }
            return loaded;
        } catch (SQLException | RuntimeException | Error e) {
            FullLoadActivity.removeLive(activityProjectId, table.getName());
            throw e;
        } finally {
            FullLoadActivity.end(activityProjectId, table.getName());
            // The load (all chunks and worker ranges) is over: drop the staging tables it
            // reused. On failure the pass already dropped its own; this is the success path.
            dropReusableStaging(targetConn, ctx, targetTable);
            if (!dropped.isEmpty()) {
                recreateIndexes(targetConn, ctx, targetTable, dropped);
            }
        }
    }

    private TableSyncResult doFullLoad(Connection sourceConn, Connection targetConn,
                                       TableMeta table, String targetTable,
                                       CursorStrategy strategy,
                                       SyncContext ctx, TableSyncResult result) throws SQLException {
        // Statistics-only estimate, captured once at the start of the load and persisted by
        // the engine for the progress percentage. A missing statistics row leaves it null;
        // never fall back to COUNT(*) here, because that would put a full scan on the load's
        // critical path just to draw a progress bar.
        if (!result.fullLoadEstimateProvided) {
            result.fullLoadTotalRows = statisticsRowEstimate(table, sourceConn, ctx);
        }

        // Capture the watermark BEFORE reading, so rows committed during the load are not
        // silently covered by a watermark taken afterwards.
        String watermark = strategy.isIncremental()
                ? readHighWatermark(sourceConn, table, strategy, ctx)
                : null;

        Object upperBound = watermark == null ? null : parseCursor(watermark, strategy);
        if (watermark != null && upperBound == null) {
            // The source reported a high-watermark we cannot turn back into a bind value
            // (an exotic temporal type, a corrupted cursor, ...). Loading unbounded would
            // desync the stored cursor from the copied rows, and List.of(null) would NPE;
            // fail this cycle instead so the next one retries cleanly.
            log.warn("Cannot parse high-watermark '{}' for {} (column {}); skipping this cycle",
                    watermark, table.getName(), strategy.getColumn());
            result.error = "Unparseable high-watermark: " + watermark;
            return result;
        }

        // Initial loads of keyed tables run as a chain of short keyset chunks, each committed
        // and checkpointed on its own, so an interrupted load resumes mid-table instead of
        // re-reading everything. Chunk-size 0, a keyless table, or a missing checkpoint
        // repository keeps the classic single streamed read below.
        if (result.initialLoad
                && chunkedInitialLoad(sourceConn, targetConn, table, targetTable, strategy,
                        watermark, upperBound, ctx, result)) {
            return result;
        }

        if (result.initialLoad && table.getPrimaryKeys().isEmpty()
                && refuseKeylessLoadIntoNonEmptyTarget(targetConn, ctx, table, targetTable,
                        result)) {
            return result;
        }

        boolean insertFirst = useInsertFirst(targetConn, ctx, targetTable,
                table.getPrimaryKeys());

        // The classic single-stream path below writes no chunk checkpoints, so publish its
        // row count in memory for the status page while the table is loading.
        if (ctx.getProject() != null) {
            FullLoadActivity.enterStream(ctx.getProject().getId(), table.getName());
        }

        SqlDialect sourceDialect = ctx.getSourceDialect();
        String selectSql = "SELECT * FROM "
                + sourceDialect.qualify(ctx.getSourceSchema(), table.getName());
        // Bound the read by the same watermark, so the load and the cursor agree exactly.
        if (watermark != null) {
            String quotedCursor = KeysetChunker.sqlRef(sourceDialect, strategy);
            // Value-aware: a special literal bound (-infinity / zero date) needs its cast.
            String placeholder = sourceDialect.comparisonPlaceholder(
                    strategy.getJdbcType(), upperBound);
            if (strategy.isPseudoColumn()) {
                // ORA_ROWSCN is never NULL; quoting the pseudo-column would be a syntax error.
                selectSql += " WHERE " + quotedCursor + " <= " + placeholder;
            } else {
                // NULL cursor rows fall outside every window comparison. Pull them in with the
                // bounded rows so they are not silently lost: on a keyed table the incremental
                // path keeps re-delivering them (the upsert absorbs the replay), while here in
                // the seed they are delivered exactly once even for a keyless table.
                selectSql += " WHERE " + quotedCursor + " <= " + placeholder
                        + " OR " + quotedCursor + " IS NULL";
            }
        }

        // full-compare 表没有游标，每一轮都会走这条全量路径，逐轮 info 是纯粹的日志噪音；
        // 增量表只在首次加载走一次，那条 info 值得留下。
        if (strategy.getKind() == CursorStrategy.Kind.FULL_COMPARE) {
            log.debug("Full load of {} -> {}", table.getName(), targetTable);
        } else {
            log.info("Full load of {} -> {}", table.getName(), targetTable);
        }
        // One streamed SELECT (keyless tables, or chunking disabled) still gets the same
        // connection-loss retry as a chunked load when a provider can open fresh connections.
        // The retry rolls back the caller's target transaction first, so uncommitted rows from
        // the failed attempt cannot hold locks against the fresh connection. A hand-built
        // context without a provider keeps the old single attempt (and its original error).
        List<Object> loadParams = watermark != null ? List.of(upperBound) : List.of();
        WriteStats stats;
        if (ctx.getConnectionProvider() == null) {
            try {
                stats = copyRows(sourceConn, targetConn, selectSql, loadParams, table,
                        targetTable, ctx, null, null, fullLoadBatchSize(ctx, targetTable),
                        fullLoadFetchSize(ctx, table, sourceConn), insertFirst, false, true, true);
            } catch (StagingFallbackException e) {
                // A hand-built context has no chunk retry to fall back on; replay the table
                // through the established batched path instead.
                log.warn("Staging bulk merge unavailable for {} ({}); retrying the table"
                        + " through batched upsert", table.getName(), e.getMessage());
                rollbackQuietly(targetConn);
                stats = copyRows(sourceConn, targetConn, selectSql, loadParams, table,
                        targetTable, ctx, null, null, fullLoadBatchSize(ctx, targetTable),
                        fullLoadFetchSize(ctx, table, sourceConn), insertFirst, false, false, true);
            }
        } else {
            // Pass the table's real key: the classic single-stream load has no chunk
            // checkpoint, but a keyed table must still get the idempotent retry (insertFirst
            // only on the first attempt) instead of being mistaken for a keyless table.
            stats = copyFullLoadChunk(sourceConn, targetConn, selectSql, loadParams,
                    table, targetTable, ctx, table.getPrimaryKeys(), insertFirst, null,
                    new PageKeyScope(null, null)).stats();
        }

        result.rowsWritten = stats.read;
        // A full load counts every row it handed to the target as written, even when the
        // upsert changed nothing (a reload over an already-populated target). The user asked
        // for the load's work, and zero here made a completed 2.3M-row load read as 0.
        result.rowsCopied = stats.read;
        applyStats(result, stats);
        // Same rewind as the incremental path — but only on keyed tables: without a
        // primary key there is no upsert to absorb the replayed margin rows, so the lag
        // would duplicate them every cycle.
        result.newCursorValue = watermark == null ? null
                : applySafetyLagIfKeyed(table, watermark);

        // 非增量策略（full-compare）没有真正的游标，我们存一个"行数指纹"到 lastSyncValue，
        // 让下一轮知道初始加载已经做过了，否则 lastSyncValue == null 会让每一轮都当成首次加载。
        // 这一轮到底算不算"有变化"，由 rowsChanged 说话（驱动报回来的真实影响行数），
        // 而不是靠比对行数——行数不变但某个字段改了的情况，指纹是察觉不到的。
        if (strategy.getKind() == CursorStrategy.Kind.FULL_COMPARE) {
            result.newCursorValue = CursorStrategy.FULL_COMPARE_ROWCOUNT_PREFIX + stats.read;
        }
        if (result.initialLoad) {
            // Chunking may have been disabled or fallen back for this attempt. A checkpoint
            // left by an earlier interrupted attempt no longer describes this successful
            // classic load; keeping it makes the status panel say "in progress" forever.
            // Ask before deleting so an ordinary first load does not issue a no-op DELETE.
            if (checkpoints != null && !checkpoints
                    .findByProjectIdAndTableName(ctx.projectId(), table.getName()).isEmpty()) {
                checkpoints.deleteByProjectIdAndTableName(ctx.projectId(), table.getName());
            }
            // A classic streamed load has no resume point by definition. Keep the more
            // specific reason when the chunked decision already recorded one (keyless or
            // small-table fallback both end up here).
            result.resumableLoad = false;
            if (result.resumeUnsupportedReason == null) {
                result.resumeUnsupportedReason = "STREAMED";
            }
        }
        return result;
    }

    /** A secondary index removed for the duration of one full load. */
    private record DroppedIndex(String schema, String name, String definition) {
    }

    private static boolean supportsIndexRebuild(SyncContext ctx) {
        DatabaseType type = ctx.effectiveTargetType();
        return type == DatabaseType.POSTGRESQL || type == DatabaseType.KINGBASE;
    }

    /**
     * Drops every non-unique, non-primary, non-exclusion index of an ordinary table for this
     * load. Best-effort: a failed drop is logged and the load proceeds with whatever indexes
     * remain. The returned list is the set of drops that actually succeeded, so the finally
     * block only recreates those. Uses a fresh provider connection when one exists, so the
     * DDL cannot inherit an aborted transaction from the caller's target connection.
     */
    private List<DroppedIndex> dropNonUniqueIndexes(Connection targetConn, SyncContext ctx,
                                                    String targetTable) {
        List<DroppedIndex> dropped = new ArrayList<>();
        Connection conn = null;
        boolean borrowed = false;
        try {
            conn = openIndexDdlConnection(targetConn, ctx);
            borrowed = conn != targetConn;
            String schema = ctx.getTargetSchema();
            if (schema != null && !schema.isBlank()) {
                conn.setSchema(schema);
            }
            List<DroppedIndex> found = new ArrayList<>();
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT n.nspname, ic.relname, pg_get_indexdef(i.indexrelid)"
                            + " FROM pg_index i"
                            + " JOIN pg_class ic ON ic.oid = i.indexrelid"
                            + " JOIN pg_namespace n ON n.oid = ic.relnamespace"
                            + " JOIN pg_class tc ON tc.oid = i.indrelid"
                            + " WHERE i.indrelid = to_regclass(?)"
                            // relkind 'r' = ordinary table. A partitioned table's index cannot
                            // be rebuilt from the parent definition alone.
                            + " AND tc.relkind = 'r'"
                            + " AND NOT i.indisprimary"
                            + " AND NOT i.indisunique"
                            + " AND NOT i.indisexclusion")) {
                ps.setString(1, ctx.getTargetDialect().qualify(schema, targetTable));
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String definition = rs.getString(3);
                        if (definition != null) {
                            found.add(new DroppedIndex(rs.getString(1), rs.getString(2),
                                    definition));
                        }
                    }
                }
            }
            for (DroppedIndex index : found) {
                String dropSql = "DROP INDEX IF EXISTS "
                        + ctx.getTargetDialect().qualify(index.schema(), index.name());
                try (Statement st = conn.createStatement()) {
                    st.execute(dropSql);
                    dropped.add(index);
                } catch (SQLException e) {
                    log.warn("Could not drop index {} on {} before the full load: {}",
                            index.name(), targetTable, e.getMessage());
                }
            }
            if (!dropped.isEmpty()) {
                log.info("Dropped {} secondary index(es) on {} for this full load;"
                                + " recreating them afterwards", dropped.size(), targetTable);
            }
        } catch (SQLException e) {
            log.warn("Could not inspect indexes on {} ({}); the full load keeps them",
                    targetTable, e.getMessage());
        } finally {
            if (borrowed) {
                closeQuietly(conn);
            }
        }
        return dropped;
    }

    /**
     * Recreates the indexes dropped by {@link #dropNonUniqueIndexes}. Failures are logged at
     * error level with the original {@code CREATE INDEX} statement: the table stays usable
     * but without that index, and only an operator can rebuild it.
     */
    private void recreateIndexes(Connection targetConn, SyncContext ctx, String targetTable,
                                 List<DroppedIndex> indexes) {
        Connection conn = null;
        boolean borrowed = false;
        try {
            conn = openIndexDdlConnection(targetConn, ctx);
            borrowed = conn != targetConn;
            String schema = ctx.getTargetSchema();
            if (schema != null && !schema.isBlank()) {
                conn.setSchema(schema);
            }
            for (DroppedIndex index : indexes) {
                try (Statement st = conn.createStatement()) {
                    st.execute(index.definition());
                    log.info("Recreated index {} on {}", index.name(), targetTable);
                } catch (SQLException e) {
                    log.error("Could not recreate index {} on {}. Run manually: {} ({})",
                            index.name(), targetTable, index.definition(), e.getMessage());
                }
            }
        } catch (SQLException e) {
            log.error("Could not connect to recreate {} index(es) on {}. Run manually: {} ({})",
                    indexes.size(), targetTable,
                    indexes.stream().map(DroppedIndex::definition).toList(), e.getMessage());
        } catch (RuntimeException e) {
            // Never let a rebuild defect mask the load's own outcome; the definitions above
            // are enough for an operator to restore what was dropped.
            log.error("Unexpected failure recreating {} index(es) on {}. Run manually: {}",
                    indexes.size(), targetTable,
                    indexes.stream().map(DroppedIndex::definition).toList(), e);
        } finally {
            if (borrowed) {
                closeQuietly(conn);
            }
        }
    }

    /**
     * A fresh provider connection for index DDL; the caller's target connection is only a
     * fallback for hand-built contexts (unit tests, ad-hoc callers) that have no provider.
     */
    private static Connection openIndexDdlConnection(Connection fallback, SyncContext ctx)
            throws SQLException {
        ConnectionProvider provider = ctx.getConnectionProvider();
        if (provider != null && ctx.getTargetConfig() != null) {
            Connection conn = provider.openWaiting(ctx.getTargetConfig());
            if (conn != null) {
                return conn;
            }
        }
        return fallback;
    }

    /**
     * Whether this initial load may write plain {@code INSERT}s: a target of a dialect that has
     * the shortcut (Oracle, MySQL, PostgreSQL families) whose table is still empty.
     *
     * <p>On an empty table the upsert's match test can never fire, and the Oracle benchmark
     * measured the INSERT that remains at roughly 2.5x the MERGE throughput. Everything that
     * is not a <em>confirmed</em>-empty table keeps the idempotent upsert: an INSERT against
     * an existing key raises a unique violation, so "could not tell" must never mean "empty".
     */
    boolean useInsertFirst(Connection targetConn, SyncContext ctx, String targetTable,
                           List<String> pkColumns) {
        if (!properties.isInitialLoadInsertFirst() || pkColumns.isEmpty()
                || !ctx.getTargetDialect().supportsInsertFirstInitialLoad()) {
            return false;
        }
        // Unit-built contexts have no project: skip the cache, keep the probe.
        String nonEmptyKey = ctx.getProject() == null ? null
                : ctx.projectId() + ":" + targetTable.toUpperCase(java.util.Locale.ROOT);
        if (nonEmptyKey != null && knownNonEmptyTargets.contains(nonEmptyKey)) {
            return false;                      // proven non-empty earlier this process
        }
        Boolean emptyProbe = probeTargetEmpty(targetConn, ctx, targetTable);
        if (!Boolean.TRUE.equals(emptyProbe)) {
            if (Boolean.FALSE.equals(emptyProbe) && nonEmptyKey != null) {
                // Cache only an authoritative "a row exists". A failed probe (null) must
                // not disable the bulk paths for the rest of the process.
                knownNonEmptyTargets.add(nonEmptyKey);
            }
            return false;
        }
        // Only the MySQL family's upsert absorbs a collision on a unique index beyond the
        // primary key (ON DUPLICATE KEY UPDATE). Oracle MERGE and PostgreSQL
        // ON CONFLICT (pk) raise exactly where the plain INSERT would, so the shortcut
        // costs nothing there and stays.
        if (ctx.resolveTargetFamily() != DatabaseType.DialectFamily.MYSQL) {
            return true;
        }
        return !hasUniqueIndexBeyondPrimaryKey(targetConn, ctx.getTargetSchema(), targetTable,
                pkColumns);
    }

    /**
     * Drops the cached "target already has rows" verdict for one table before an initial or
     * full-reload pass, so {@link #useInsertFirst} probes the target again. The cache exists
     * to spare a probe on recurring full-compare cycles; an explicit reload must not inherit
     * a verdict from before the target table was dropped, recreated empty, or truncated.
     */
    void forgetTargetEmptinessCache(SyncContext ctx, String targetTable) {
        if (ctx == null || ctx.getProject() == null || targetTable == null) {
            return;
        }
        String tableKey = targetTable.toUpperCase(java.util.Locale.ROOT);
        knownNonEmptyTargets.remove(ctx.projectId() + ":" + tableKey);
        // Initial/reload also invalidates the COPY-passthrough plan: the target table may
        // have been dropped/recreated with a different column layout.
        String prefix = cacheProjectId(ctx) + "|";
        sameProductCopyPlans.keySet().removeIf(key -> key.startsWith(prefix)
                && key.contains("|" + tableKey + "|"));
    }

    /**
     * One operator-facing sentence explaining why a fresh, empty target did not take the
     * PostgreSQL COPY fast path. Silence is correct when COPY is not applicable to this
     * target at all (another product family): a MySQL or Oracle load is not "missing" it.
     * The notice reaches the change log through {@link TableSyncResult#notice}, so an
     * operator can act on the reason (enable the config, add a key, drop a target-side
     * binary-LOB binding) instead of guessing why the baseline is slow.
     */
    private String pgCopySkipNotice(boolean emulated, boolean hasPk, Set<String> blobColumns,
                                    List<Integer> jdbcTypes, Connection targetConn,
                                    String copyStatement, SyncContext ctx) {
        if (ctx.getTargetConfig() == null
                || !PgCopyBridge.familySupported(ctx.getTargetConfig().getType())) {
            return null;
        }
        String reason;
        if (!properties.isPgCopyBaseline()) {
            reason = "sync.pg-copy-baseline is disabled";
        } else if (emulated) {
            reason = "the target requires the emulated upsert path";
        } else if (!hasPk) {
            reason = "the table has no primary key";
        } else if (!blobColumns.isEmpty()) {
            reason = "target binary LOB column(s) " + blobColumns + " are bound directly";
        } else if (ctx.getTargetConfig().effectiveType() != DatabaseType.POSTGRESQL
                && PgCopyBridge.hasBinaryType(jdbcTypes)) {
            reason = "the non-native PostgreSQL target has binary columns";
        } else if (!PgCopyBridge.available(targetConn, ctx.getTargetConfig().getType())) {
            reason = "the target driver does not expose the COPY API";
        } else if (copyStatement == null) {
            reason = "the target dialect cannot build a COPY statement";
        } else {
            return null;
        }
        return "Full load uses batched upsert instead of COPY: " + reason;
    }

    /**
     * The SQL Server counterpart of {@link #pgCopySkipNotice}: explains, once per fresh
     * table, why SQLServerBulkCopy did not engage. Silence for non-SQL-Server targets.
     */
    private String mssqlBulkSkipNotice(boolean emulated, boolean hasPk, Connection targetConn,
                                       SyncContext ctx) {
        if (ctx.getTargetConfig() == null
                || ctx.getTargetConfig().effectiveType() != DatabaseType.SQLSERVER) {
            return null;
        }
        String reason;
        if (!properties.isMssqlBulkBaseline()) {
            reason = "sync.mssql-bulk-baseline is disabled";
        } else if (emulated) {
            reason = "the target requires the emulated upsert path";
        } else if (!hasPk) {
            reason = "the table has no primary key";
        } else if (!SqlServerBulkCopyBridge.available(targetConn)) {
            reason = "the target driver does not expose the SQLServerBulkCopy API";
        } else {
            return null;
        }
        return "Full load uses batched upsert instead of SQL Server bulk copy: " + reason;
    }

    /**
     * Whether the target carries a unique index the primary key does not imply — e.g. a
     * business key such as {@code uk_order_statistics(shopOrderId, orderType)}.
     *
     * <p>A plain INSERT only knows the primary key: a source row that repeats a business key
     * under a different primary key aborts the whole batch (MySQL 1062), even though the
     * upsert would absorb the collision exactly as it does on a non-empty target. Such
     * tables therefore keep the upsert. A unique index containing every primary-key column
     * can only be violated along with the primary key, so it does not change the answer.
     *
     * <p>Unreadable metadata counts as "may have one": guessing wrong here fails the load,
     * while guessing the other way only costs the INSERT speedup.
     */
    private boolean hasUniqueIndexBeyondPrimaryKey(Connection targetConn, String schema,
                                                   String targetTable, List<String> pkColumns) {
        try {
            DatabaseMetaData md = targetConn.getMetaData();
            // MySQL keeps the database in the JDBC catalog and reports no schema, so the two
            // arguments swap (the same convention CursorIndexProbe uses). Without a configured
            // schema the connection's own catalog is the only correct scope.
            String catalog = schema != null && !schema.isBlank()
                    ? schema : targetConn.getCatalog();
            Map<String, List<String>> columnsByIndex = new HashMap<>();
            Set<String> uniqueIndexes = new HashSet<>();
            try (ResultSet rs = md.getIndexInfo(catalog, null, targetTable, false, true)) {
                while (rs.next()) {
                    if (rs.getShort("TYPE") == DatabaseMetaData.tableIndexStatistic) {
                        continue;
                    }
                    String indexName = rs.getString("INDEX_NAME");
                    if (indexName == null) {
                        continue;
                    }
                    String indexedTable = rs.getString("TABLE_NAME");
                    // The table-name argument is a LIKE pattern: asking for T_1 also returns
                    // TA1, whose indexes must not answer for T_1.
                    if (indexedTable != null && !indexedTable.equalsIgnoreCase(targetTable)) {
                        continue;
                    }
                    if (!rs.getBoolean("NON_UNIQUE")) {
                        uniqueIndexes.add(indexName);
                    }
                    String column = rs.getString("COLUMN_NAME");
                    // Null for a table-statistics row or a functional key part. Keep the
                    // index itself: an expression we cannot read is not a primary key.
                    if (column != null) {
                        columnsByIndex.computeIfAbsent(indexName, k -> new ArrayList<>())
                                .add(column);
                    }
                }
            }
            Set<String> upperPk = new HashSet<>();
            for (String pk : pkColumns) {
                upperPk.add(pk.toUpperCase(java.util.Locale.ROOT));
            }
            for (String indexName : uniqueIndexes) {
                List<String> indexColumns = columnsByIndex.get(indexName);
                Set<String> upperIndexColumns = new HashSet<>();
                if (indexColumns != null) {
                    for (String column : indexColumns) {
                        upperIndexColumns.add(column.toUpperCase(java.util.Locale.ROOT));
                    }
                }
                if (!upperIndexColumns.containsAll(upperPk)) {
                    log.info("Initial load of {} keeps the upsert: the target has unique index"
                            + " {} beyond the primary key", targetTable, indexName);
                    return true;
                }
            }
            return false;
        } catch (SQLException | RuntimeException e) {
            log.debug("Cannot read the unique indexes of {} ({}); keeping the upsert",
                    targetTable, e.toString());
            return true;
        }
    }

    /**
     * Asks the target whether a table holds any row: {@code TRUE} / {@code FALSE} when the
     * probe ran, {@code null} when it failed. Null must never be read as "empty" — an INSERT
     * into a table that already holds a key raises a unique violation, so an unknown answer
     * keeps the idempotent upsert.
     */
    private Boolean probeTargetEmpty(Connection targetConn, SyncContext ctx,
                                     String targetTable) {
        String probe = ctx.getTargetDialect()
                .emptyTargetProbeSql(ctx.getTargetSchema(), targetTable);
        try (Statement st = targetConn.createStatement();
             ResultSet rs = st.executeQuery(probe)) {
            boolean empty = !rs.next();
            if (empty) {
                log.info("Initial load of {} writes INSERT: the target table is empty",
                        targetTable);
            } else {
                log.debug("Initial load of {} keeps the upsert: the target table already has rows",
                        targetTable);
            }
            return empty;
        } catch (SQLException e) {
            log.debug("Could not probe {} for the initial-load INSERT path ({}); keeping the"
                    + " upsert", targetTable, e.getMessage());
            return null;
        }
    }

    /**
     * Refuses a keyless table's initial load when the target is not confirmed empty.
     *
     * <p>Without a primary key the write path has no upsert: every loaded row is a plain
     * INSERT. On a target that already holds rows — a user reset, a pre-populated table, or a
     * resumed load whose marker was lost — that would insert the whole source again on top of
     * what is there, and nothing can absorb the duplicates. A reset used to do exactly that
     * silently. The load is refused with an actionable error instead; the remedies are
     * emptying the target or turning on "Empty target table before the first load", which
     * leaves the table empty by the time this point is reached.
     *
     * <p>"Could not tell" is refused too: the probe failing is not evidence of emptiness, and
     * the closest idempotent fallback a keyed table has does not exist here.
     *
     * @return true when the load was refused and {@code result.error} explains why
     */
    private boolean refuseKeylessLoadIntoNonEmptyTarget(Connection targetConn, SyncContext ctx,
                                                        TableMeta table, String targetTable,
                                                        TableSyncResult result) {
        Boolean empty = probeTargetEmpty(targetConn, ctx, targetTable);
        if (Boolean.TRUE.equals(empty)) {
            return false;
        }
        String state = empty == null ? "could not be checked for emptiness"
                : "already holds rows";
        if (ctx.isCdcBaselineRun()) {
            // A keyless table cannot be tracked by CDC at all: it is seeded once and then
            // only live polling/structure work can touch it. Failing the whole baseline
            // because its target already holds rows makes every reconnect retry the same
            // full load forever, while keyed tables never start streaming. Skip this table
            // and let the baseline complete; the CDC card still lists it as unsupported.
            result.skipped = true;
            result.deletionSyncStillValid = false;
            result.skipReason = "CDC baseline skipped keyless table " + table.getName()
                    + ": the target table " + targetTable + " " + state
                    + " and CDC cannot address rows without a primary key. Empty the target"
                    + " or add a primary key to seed it.";
            log.warn("{}", result.skipReason);
            return true;
        }
        result.error = "Full load of keyless table " + table.getName() + " was skipped: the"
                + " target table " + targetTable + " " + state + ", and without a primary key"
                + " a full load would insert every source row again as a duplicate. Empty the"
                + " target table first, or enable \"Empty target table before the first load\""
                + " for this project.";
        log.warn("{}", result.error);
        return true;
    }

    /** One window's exact COUNT(*) result, shared by all incremental path decisions. */
    private static final class IncrementalWindowCount {
        private boolean attempted;
        private Long rows;
    }

    /**
     * Exact row count of one incremental window, evaluated at most once per polling cycle.
     * Path decisions (PG COPY, staging bulk, parallel incremental) share this probe so a
     * window that misses the first threshold does not pay another full count scan.
     */
    private Long incrementalWindowCount(Connection sourceConn, TableMeta table,
                                        CursorStrategy strategy, SyncContext ctx,
                                        String windowSql, List<Object> params,
                                        IncrementalWindowCount probe) {
        if (probe == null) {
            return null;
        }
        if (probe.attempted) {
            return probe.rows;
        }
        probe.attempted = true;
        if (sourceConn == null || table == null || strategy == null || ctx == null
                || windowSql == null || !windowSql.startsWith("SELECT * ") || params == null) {
            return null;
        }
        if (bookkeepingCountWouldScan(sourceConn, table, strategy, ctx,
                "incremental window count")) {
            return null;
        }
        String countSql = "SELECT COUNT(*) " + windowSql.substring(8);
        try (PreparedStatement ps = sourceConn.prepareStatement(countSql)) {
            JdbcUtil.applyQueryTimeout(ps, properties.getQueryTimeoutSeconds());
            for (int i = 0; i < params.size(); i++) {
                JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), ctx.getSourceDialect());
            }
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    probe.rows = rs.getLong(1);
                }
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not count incremental window of {}: {}",
                    table.getName(), e.toString());
        }
        return probe.rows;
    }

    /**
     * Decides whether an incremental window is large enough for the staging + native bulk
     * target writer path. Only PostgreSQL/Kingbase and MySQL-family targets are eligible;
     * the count probe is skipped when metadata says the table is smaller than the threshold,
     * the cursor column is known unindexed, or a COUNT would be a large full scan.
     */
    private boolean shouldUseIncrementalBulkStaging(Connection sourceConn, TableMeta table,
                                                    CursorStrategy strategy, SyncContext ctx,
                                                    String windowSql, List<Object> params,
                                                    int threshold,
                                                    IncrementalWindowCount windowCount) {
        if (threshold <= 0 || sourceConn == null || table == null || strategy == null
                || ctx == null || windowSql == null || !table.hasPrimaryKey()
                || strategy.isPseudoColumn() || strategy.getColumn() == null
                || !bulkMergeEnabled(ctx) || !windowSql.startsWith("SELECT * ")) {
            return false;
        }
        DatabaseType targetType = ctx.effectiveTargetType();
        boolean pgTarget = targetType == DatabaseType.POSTGRESQL
                || targetType == DatabaseType.KINGBASE;
        boolean mysqlTarget = ctx.resolveTargetFamily() == DatabaseType.DialectFamily.MYSQL;
        boolean sqlServerTarget = targetType == DatabaseType.SQLSERVER;
        boolean oracleFamilyTarget = targetType == DatabaseType.ORACLE
                || targetType == DatabaseType.DM || targetType == DatabaseType.YASHANDB;
        if (!pgTarget && !mysqlTarget && !sqlServerTarget && !oracleFamilyTarget) {
            return false;
        }
        Long approximate = table.getApproximateRowCount();
        if (approximate != null && approximate < threshold) {
            return false;
        }
        Boolean indexed = cursorColumnIsIndexed(sourceConn, table, strategy.getColumn(), ctx);
        // YashanDB's JDBC driver reports no index entries through DatabaseMetaData, so do not
        // trust a FALSE there; the bookkeeping-scan guard below still protects large tables.
        boolean indexMetadataUnreliable = ctx.effectiveSourceType() == DatabaseType.YASHANDB;
        if (Boolean.FALSE.equals(indexed) && !indexMetadataUnreliable) {
            return false;
        }
        // When metadata has no table estimate, only run the bounded COUNT probe if the
        // cursor column is confirmed indexed; otherwise an unknown table could pay a full scan.
        if (approximate == null && !Boolean.TRUE.equals(indexed) && !indexMetadataUnreliable) {
            return false;
        }
        Long windowRows = incrementalWindowCount(sourceConn, table, strategy, ctx, windowSql,
                params, windowCount);
        if (windowRows != null && windowRows >= threshold) {
            log.debug("Incremental window of {} has {} row(s) >= threshold {};"
                    + " staging bulk load eligible", table.getName(), windowRows, threshold);
            return true;
        }
        return false;
    }

    private boolean parallelIncrementalBlocked(SyncContext ctx, TableMeta table) {
        if (ctx == null || table == null) {
            return false;
        }
        String key = cacheProjectId(ctx) + "|"
                + table.getName().toUpperCase(java.util.Locale.ROOT);
        Long until = parallelIncrementalBlocked.get(key);
        if (until == null) {
            return false;
        }
        if (System.currentTimeMillis() >= until) {
            parallelIncrementalBlocked.remove(key, until);
            return false;
        }
        return true;
    }

    private void blockParallelIncremental(SyncContext ctx, TableMeta table) {
        if (ctx == null || table == null) {
            return;
        }
        parallelIncrementalBlocked.put(cacheProjectId(ctx) + "|"
                        + table.getName().toUpperCase(java.util.Locale.ROOT),
                System.currentTimeMillis() + GUARD_VERDICT_TTL_MS);
    }

    private int incrementalParallelWorkers(Connection sourceConn, TableMeta table,
                                            CursorStrategy strategy, SyncContext ctx,
                                            String windowSql, List<Object> params,
                                            boolean nullCursorBranch, PendingNullScan pending,
                                            IncrementalWindowCount windowCount) {
        Integer projectThreshold = ctx == null || ctx.getConfig() == null
                ? null : ctx.getConfig().getIncrementalParallelMinRows();
        int threshold = projectThreshold != null
                ? Math.max(0, projectThreshold)
                : properties.incrementalParallelMinRowsFor(ctx == null ? null
                        : ctx.effectiveTargetType());
        if (threshold <= 0 || sourceConn == null || table == null || strategy == null
                || ctx == null || ctx.getConnectionProvider() == null || params == null
                || !table.hasPrimaryKey()
                || strategy.isPseudoColumn() || strategy.getColumn() == null
                || nullCursorBranch || pending != null || params.size() != 2
                || windowSql == null || !windowSql.startsWith("SELECT * ")) {
            return 0;
        }
        int configured = ctx.getFullLoadParallelism() > 0
                ? ctx.getFullLoadParallelism() : properties.getFullLoadParallelism();
        int workers = Math.min(8, Math.max(1, configured));
        if (workers <= 1) {
            return 0;
        }
        if (parallelIncrementalBlocked(ctx, table)) {
            IncrementalPathStats.recordParallelBlocked();
            return 0;
        }
        Long approximate = table.getApproximateRowCount();
        if (approximate != null && approximate < threshold) {
            return 0;
        }
        Boolean indexed = cursorColumnIsIndexed(sourceConn, table, strategy.getColumn(), ctx);
        boolean indexUnreliable = ctx.effectiveSourceType() == DatabaseType.YASHANDB;
        if (Boolean.FALSE.equals(indexed) && !indexUnreliable) {
            return 0;
        }
        if (approximate == null && !Boolean.TRUE.equals(indexed) && !indexUnreliable) {
            return 0;
        }
        Long windowRows = incrementalWindowCount(sourceConn, table, strategy, ctx, windowSql,
                params, windowCount);
        if (windowRows == null || windowRows < threshold) {
            return 0;
        }
        long useful = (windowRows + MIN_PARALLEL_INCREMENTAL_ROWS_PER_WORKER - 1)
                / MIN_PARALLEL_INCREMENTAL_ROWS_PER_WORKER;
        return Math.min(workers, (int) Math.max(2L, useful));
    }

    private record IncrementalRangeSql(String sql, List<Object> params) {
    }

    /**
     * Splits an incremental window into disjoint PK ranges and builds each range's query and
     * bind list. Arithmetic split for a single integral leading key; sampled NTILE boundaries
     * for text/UUID/composite keys. Returns null when the window cannot be split safely.
     */
    private List<IncrementalRangeSql> incrementalParallelRanges(Connection sourceConn,
                                                                TableMeta table,
                                                                String windowSql,
                                                                List<Object> params,
                                                                CursorStrategy strategy,
                                                                Object upperBound, SyncContext ctx,
                                                                int workers) {
        List<String> pkColumns = table.getPrimaryKeys();
        List<String> pkTypeNames = pkTypeNames(table, pkColumns);
        List<KeyRange> ranges = null;
        if (hasIntegralLeadingKey(table)) {
            String pk = pkColumns.get(0);
            PkSpan span;
            try {
                span = readIncrementalPkSpan(sourceConn, table, pk, windowSql, params, ctx);
            } catch (SQLException e) {
                log.debug("Could not read incremental key span for {} ({}); trying sampled"
                        + " split", table.getName(), e.toString());
                span = null;
            }
            if (span != null) {
                if (span.empty()) {
                    return null;
                }
                List<long[]> split = splitRanges(span.min(), span.max(), workers);
                if (split == null || split.size() <= 1) {
                    return null;
                }
                ranges = new ArrayList<>(split.size());
                for (long[] r : split) {
                    ranges.add(KeyRange.numeric(r[0], r[1]));
                }
            }
        }
        if (ranges == null) {
            List<List<Object>> boundaries;
            try {
                boundaries = sampleIncrementalKeyBoundaries(sourceConn, table, ctx, windowSql,
                        params, workers);
            } catch (SQLException e) {
                log.debug("Could not sample incremental key boundaries for {} ({}); using"
                        + " sequential copy", table.getName(), e.toString());
                return null;
            }
            if (boundaries == null || boundaries.isEmpty()) {
                return null;
            }
            ranges = sampledRanges(boundaries);
            if (ranges.size() <= 1) {
                return null;
            }
        }
        SqlDialect sourceDialect = ctx.getSourceDialect();
        List<IncrementalRangeSql> out = new ArrayList<>(ranges.size());
        for (KeyRange range : ranges) {
            List<Object> rangeParams = new ArrayList<>(params);
            String predicate = KeysetChunker.rangePredicate(sourceDialect, pkColumns,
                    range.lower, range.upper, rangeParams, pkTypeNames);
            // Ranges are disjoint PK slices applied as idempotent upserts/COPY staging;
            // the per-range ORDER BY cursor added a sort on every worker without changing
            // the result, and often fought the PK-range index scan during catch-up.
            String rangeSql = windowSql + (predicate.isEmpty() ? "" : " AND (" + predicate
                    + ")");
            out.add(new IncrementalRangeSql(rangeSql, rangeParams));
        }
        return out;
    }

    private WriteStats parallelIncrementalCopy(Connection sourceConn, Connection targetConn,
                                               String windowSql, List<Object> params,
                                               TableMeta table, String targetTable,
                                               CursorStrategy strategy, Object upperBound,
                                               SyncContext ctx, int workers) throws SQLException {
        List<IncrementalRangeSql> ranges = incrementalParallelRanges(sourceConn, table, windowSql,
                params, strategy, upperBound, ctx, workers);
        if (ranges == null || ranges.size() <= 1) {
            return null;
        }
        return runParallelIncrementalRanges(table, targetTable, ctx, ranges,
                "jync-inc-parallel-", (src, tgt, range) -> copyRows(src, tgt, range.sql(),
                        range.params(), table, targetTable, ctx, null, null, ctx.getBatchSize(),
                        adaptiveFetchSize(properties.getFetchSize(), table, src, ctx), false,
                        true));
    }

    private WriteStats parallelIncrementalPgCopy(Connection sourceConn, Connection targetConn,
                                                 String windowSql, List<Object> params,
                                                 TableMeta table, String targetTable,
                                                 CursorStrategy strategy, Object upperBound,
                                                 SyncContext ctx, int workers)
            throws SQLException {
        List<IncrementalRangeSql> ranges = incrementalParallelRanges(sourceConn, table, windowSql,
                params, strategy, upperBound, ctx, workers);
        if (ranges == null || ranges.size() <= 1) {
            return null;
        }
        DatabaseType sourceType = ctx.effectiveSourceType();
        DatabaseType targetType = ctx.effectiveTargetType();
        if (!properties.isPgCopyBaseline() || !pgCopyProduct(sourceType)
                || !pgCopyProduct(targetType)
                || !ColumnCleanser.forTable(ctx.getConfig(), table.getName()).isNoOp()
                || sourceAndTargetSameTable(ctx, table, targetTable)
                || (!PgCopyBridge.availableForCopyOut(sourceConn, sourceType)
                    && !(sourceType == targetType
                        && PgCopyBridge.availableForBinaryCopy(sourceConn, sourceType)))) {
            return null;
        }
        Connection admin = null;
        String stagingTable = null;
        long setupStart = System.nanoTime();
        try {
            admin = ctx.getConnectionProvider().openWaiting(ctx.getTargetConfig());
            boolean binary = pgBinaryCopyPair(sourceConn, admin, sourceType, targetType);
            if (!binary && !PgCopyBridge.available(admin, targetType)) {
                return null;
            }
            SameProductCopyPlan plan = cachedServerCopyPlan(admin, table, targetTable, ctx,
                    table.getPrimaryKeys(), sourceType, targetType, false);
            if (plan == null) {
                return null;
            }
            admin.setAutoCommit(true);
            stagingTable = createStagingTable(admin, ctx, targetTable, plan.targetNames());
            if (stagingTable == null) {
                return null;
            }
            String targetCopySql = PgCopyBridge.copyInSqlWithFormat(
                    ctx.getTargetDialect().getCopyInSql(ctx.getTargetSchema(), stagingTable,
                            plan.targetNames()), binary);
            if (targetCopySql == null) {
                return null;
            }
            long setupNanos = System.nanoTime() - setupStart;
            long copyStart = System.nanoTime();
            final String stage = stagingTable;
            final SameProductCopyPlan copyPlan = plan;
            final boolean binaryCopy = binary;
            WriteStats total = runParallelIncrementalRanges(table, targetTable, ctx, ranges,
                    "jync-inc-pgcopy-", (src, tgt, range) -> {
                        long copied = copyIncrementalRangeToPgStaging(src, tgt, range, copyPlan,
                                stage, targetCopySql, binaryCopy, ctx);
                        WriteStats part = new WriteStats();
                        part.read = copied;
                        return part;
                    });
            long copyNanos = System.nanoTime() - copyStart;
            long mergeStart = System.nanoTime();
            boolean guard = canGuardUnchangedRows(admin, ctx, targetTable, plan.targetNames(),
                    plan.pkTargetNames());
            admin.setAutoCommit(false);
            int merged;
            try {
                merged = mergeStagingTable(admin, ctx, targetTable, stagingTable,
                        plan.targetNames(), plan.pkTargetNames(), guard);
                admin.commit();
            } catch (Exception e) {
                rollbackQuietly(admin);
                if (e instanceof SQLException sql) {
                    throw sql;
                }
                if (e instanceof RuntimeException runtime) {
                    throw runtime;
                }
                throw new SQLException("parallel incremental COPY merge failed: " + e, e);
            }
            total.unclassified = Math.min(total.read, Math.max(0L, merged));
            long mergeNanos = System.nanoTime() - mergeStart;
            IncrementalPathStats.recordCopyPhase("setup", setupNanos);
            IncrementalPathStats.recordCopyPhase("copy", copyNanos);
            IncrementalPathStats.recordCopyPhase("merge", mergeNanos);
            String noticeKey = projectScope(ctx) + ":incpgpar:" + table.getName();
            if (incrementalPgCopyNotices.add(noticeKey)) {
                log.info("Incremental window of {} uses parallel COPY OUT -> COPY IN passthrough"
                        + " directly ({} -> {}, {} worker(s), {} row(s); setup {} ms, copy {} ms,"
                        + " merge {} ms)", table.getName(), sourceType, targetType,
                        ranges.size(), total.read, setupNanos / 1_000_000L,
                        copyNanos / 1_000_000L, mergeNanos / 1_000_000L);
            }
            return total;
        } finally {
            if (admin != null) {
                try {
                    admin.setAutoCommit(true);
                } catch (SQLException | RuntimeException ignored) {
                    // Closing the borrowed connection below returns it to the pool.
                }
                if (stagingTable != null) {
                    dropStagingTableQuietly(admin, ctx, stagingTable);
                }
                closeQuietly(admin);
            }
        }
    }

    /**
     * One worker's range: stream source COPY OUT bytes into the shared staging table. The
     * worker commits its COPY-IN transaction so the final single merge on the admin
     * connection can see every range's rows.
     */
    private long copyIncrementalRangeToPgStaging(Connection sourceConn, Connection targetConn,
                                                 IncrementalRangeSql range,
                                                 SameProductCopyPlan plan, String stagingTable,
                                                 String targetCopySql, boolean binary,
                                                 SyncContext ctx)
            throws SQLException {
        String projected = projectSelectStar(range.sql(), plan.projection());
        if (projected == null) {
            throw new SQLException("incremental COPY projection could not be built");
        }
        String sourceSelect = inlinePgCopyParams(projected, range.params());
        if (sourceSelect == null) {
            throw new SQLException("incremental COPY parameters cannot be inlined");
        }
        String sourceCopySql = "COPY (" + sourceSelect + ") TO STDOUT "
                + (binary ? "BINARY" : "CSV");
        boolean originalAutoCommit = targetConn.getAutoCommit();
        PgCopyBridge.CopyOutStream sourceCopy = null;
        PgCopyBridge.CopyStream targetCopy = null;
        try {
            targetConn.setAutoCommit(false);
            sourceCopy = PgCopyBridge.copyOutCsv(sourceConn, sourceCopySql);
            targetCopy = PgCopyBridge.openCsv(targetConn, targetCopySql);
            byte[] chunk;
            while ((chunk = sourceCopy.read()) != null) {
                if (chunk.length == 0) {
                    continue;
                }
                targetCopy.write(chunk, 0, chunk.length);
                ctx.requireLease();
            }
            long copied = targetCopy.end();
            closeQuietly(targetCopy);
            targetCopy = null;
            closeQuietly(sourceCopy);
            sourceCopy = null;
            targetConn.commit();
            return copied;
        } catch (Exception e) {
            closeQuietly(targetCopy);
            closeQuietly(sourceCopy);
            rollbackQuietly(targetConn);
            if (e instanceof SQLException sql) {
                throw sql;
            }
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new SQLException("parallel incremental COPY range failed: " + e, e);
        } finally {
            restoreTargetAutoCommit(targetConn, originalAutoCommit);
        }
    }

    @FunctionalInterface
    private interface IncrementalRangeWorker {
        WriteStats copy(Connection src, Connection tgt, IncrementalRangeSql range)
                throws SQLException;
    }

    private WriteStats runParallelIncrementalRanges(TableMeta table, String targetTable,
                                                    SyncContext ctx,
                                                    List<IncrementalRangeSql> ranges,
                                                    String threadPrefix,
                                                    IncrementalRangeWorker worker)
            throws SQLException {
        ExecutorService pool = Executors.newFixedThreadPool(ranges.size(), r -> {
            Thread thread = new Thread(r, threadPrefix + table.getName());
            thread.setDaemon(true);
            return thread;
        });
        try {
            List<Future<WriteStats>> futures = new ArrayList<>(ranges.size());
            for (IncrementalRangeSql range : ranges) {
                futures.add(pool.submit(() -> {
                    Connection src = null;
                    Connection tgt = null;
                    boolean constraintsToggled = false;
                    try {
                        src = ctx.getConnectionProvider().openWaiting(ctx.getSourceConfig());
                        tgt = ctx.getConnectionProvider().openWaiting(ctx.getTargetConfig());
                        constraintsToggled = disableWorkerConstraints(tgt, ctx, targetTable);
                        return worker.copy(src, tgt, range);
                    } finally {
                        if (constraintsToggled) {
                            restoreWorkerConstraints(tgt, ctx, targetTable);
                        }
                        closeQuietly(src);
                        closeQuietly(tgt);
                    }
                }));
            }
            WriteStats total = new WriteStats();
            boolean failed = false;
            try {
                for (Future<WriteStats> future : futures) {
                    WriteStats part = future.get();
                    total.read += part.read;
                    total.inserted += part.inserted;
                    total.updated += part.updated;
                    total.unclassified += part.unclassified;
                }
            } catch (InterruptedException e) {
                failed = true;
                Thread.currentThread().interrupt();
                throw new StopRequestedException("Parallel incremental window of "
                        + table.getName() + " interrupted: " + e.getMessage());
            } catch (ExecutionException e) {
                failed = true;
                Throwable cause = e.getCause() == null ? e : e.getCause();
                if (cause instanceof SQLException sql) {
                    throw sql;
                }
                if (cause instanceof RuntimeException runtime) {
                    throw runtime;
                }
                throw new SQLException("Parallel incremental window of " + table.getName()
                        + " failed: " + cause, cause);
            } finally {
                if (failed) {
                    for (Future<WriteStats> future : futures) {
                        future.cancel(true);
                    }
                }
            }
            return total;
        } finally {
            pool.shutdownNow();
            boolean interrupted = Thread.interrupted();
            boolean terminated = false;
            try {
                terminated = pool.awaitTermination(30, TimeUnit.SECONDS);
                if (!terminated) {
                    log.warn("Parallel incremental workers for {} did not stop within 30s;"
                            + " refusing a concurrent sequential fallback", table.getName());
                }
            } catch (InterruptedException e) {
                interrupted = true;
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            if (!terminated) {
                // The caller catches SQLException and would replay the whole window
                // sequentially while a blocked worker is still writing the same rows.
                // Surface as an unchecked failure so no concurrent fallback can start.
                throw new IllegalStateException("Parallel incremental workers for "
                        + table.getName() + " did not stop within 30s; the window will be"
                        + " retried on the next cycle");
            }
        }
    }

    /**
     * Samples the first key of each NTILE bucket inside one incremental window, so text/UUID
     * and composite primary keys can be split into disjoint parallel ranges. The window's own
     * filters and bind parameters are carried unchanged into the derived table.
     */
    private List<List<Object>> sampleIncrementalKeyBoundaries(Connection sourceConn,
                                                              TableMeta table,
                                                              SyncContext ctx,
                                                              String windowSql,
                                                              List<Object> params,
                                                              int buckets) throws SQLException {
        List<String> pkColumns = table.getPrimaryKeys();
        String sql = KeysetChunker.sampledBoundarySqlForQuery(ctx.getSourceDialect(), pkColumns,
                windowSql, buckets);
        List<List<Object>> boundaries = new ArrayList<>();
        try (PreparedStatement st = sourceConn.prepareStatement(sql)) {
            JdbcUtil.applyQueryTimeout(st, sampledSplitTimeoutSeconds());
            for (int i = 0; i < params.size(); i++) {
                JdbcRowMapper.bindParameter(st, i + 1, params.get(i), ctx.getSourceDialect());
            }
            try (ResultSet rs = st.executeQuery()) {
                ResultSetMetaData md = rs.getMetaData();
                while (rs.next()) {
                    List<Object> key = new ArrayList<>(pkColumns.size());
                    for (int i = 1; i <= pkColumns.size(); i++) {
                        key.add(JdbcRowMapper.readValue(rs, i, md.getColumnType(i),
                                md.getColumnTypeName(i), ctx.effectiveSourceType()));
                    }
                    boundaries.add(key);
                }
            }
        }
        return boundaries;
    }

    /** Best-effort explanation for falling back to the standard incremental batch writer. */
    private IncrementalPathStats.Reason directIncrementalReason(TableMeta table,
                                                                 CursorStrategy strategy,
                                                                 SyncContext ctx) {
        DatabaseType sourceType = ctx.effectiveSourceType();
        DatabaseType targetType = ctx.effectiveTargetType();
        if (sourceType != targetType || !sameInstanceFamilySupported(targetType)) {
            return IncrementalPathStats.Reason.UNSUPPORTED_DATABASE;
        }
        if (!table.hasPrimaryKey()) {
            return IncrementalPathStats.Reason.NO_PRIMARY_KEY;
        }
        if (!properties.isSameInstanceServerBaseline()) {
            return IncrementalPathStats.Reason.SAME_INSTANCE_DISABLED;
        }
        if (sameInstanceEndpointSkipReason(ctx) != null) {
            return IncrementalPathStats.Reason.CROSS_INSTANCE;
        }
        if (properties.incrementalBulkMinRowsFor(targetType) <= 0) {
            return IncrementalPathStats.Reason.TARGET_NOT_ENABLED;
        }
        return IncrementalPathStats.Reason.BELOW_THRESHOLD;
    }

    /**
     * Delivers rows whose cursor column is NULL when the table's cursor column has no
     * non-NULL value at all (MAX(cursor) IS NULL). Uses the same bounded NULL scan as the
     * normal incremental window: a full NULL rescan at most once per refresh interval, and
     * between rescans only NULL rows with a primary key above the last covered key. The
     * stored cursor stays null (there is no watermark to advance to); the NULL-scan state
     * bounds later cycles, and once a non-NULL value appears the normal full reload runs.
     */
    private TableSyncResult incrementalNullCursorScan(Connection sourceConn,
                                                      Connection targetConn, TableMeta table,
                                                      String targetTable,
                                                      CursorStrategy strategy, SyncContext ctx,
                                                      TableSyncResult result)
            throws SQLException {
        SqlDialect dialect = ctx.getSourceDialect();
        String cursorCol = KeysetChunker.sqlRef(dialect, strategy);
        NullCursorPlan plan = planNullCursor(sourceConn, table, strategy, ctx, cursorCol);
        if (plan == null || plan.clause() == null || plan.clause().isEmpty()) {
            result.skipped = true;
            result.deletionSyncStillValid = true;
            result.skipReason = "Cursor column " + strategy.getColumn()
                    + " has no non-NULL value yet; the one-time full load seeded the target,"
                    + " and nothing can be delivered until it does";
            return result;
        }
        String qualified = dialect.qualify(ctx.getSourceSchema(), table.getName());
        String selectSql = "SELECT * FROM " + qualified + " WHERE 1=0" + plan.clause();
        List<Object> params = new ArrayList<>();
        if (plan.params() != null) {
            params.addAll(plan.params());
        }
        WriteStats stats = copyRows(sourceConn, targetConn, selectSql, params, table,
                targetTable, ctx, null, null, ctx.getBatchSize(),
                adaptiveFetchSize(properties.getFetchSize(), table, sourceConn, ctx),
                false, true, false, false);
        if (plan.pending() != null) {
            recordNullScan(plan.pending());
        }
        result.rowsWritten = stats.read;
        applyStats(result, stats);
        result.newCursorValue = null;
        return result;
    }

    /** Reads and upserts only rows inside {@code (lastCursor, watermark]}. */
    private TableSyncResult incrementalLoad(Connection sourceConn, Connection targetConn,
                                            TableMeta table, String targetTable,
                                            CursorStrategy strategy, SyncProgress progress,
                                            SyncContext ctx, TableSyncResult result)
            throws SQLException {
        adviseCursorIndexOnce(sourceConn, table, strategy, ctx);
        String watermark = readHighWatermark(sourceConn, table, strategy, ctx);
        if (watermark == null) {
            // An empty source table: nothing to do, and nothing to advance.
            return result;
        }

        Object lastCursor = parseCursor(progress.getLastSyncValue(), strategy);
        Object upperBound = parseCursor(watermark, strategy);
        if (upperBound != null && isMinimumSentinel(upperBound)) {
            // Every row currently carries the smallest possible value: MAX cannot move, so
            // this column can never expose the rows inserted after the baseline. The table
            // would look "idle" forever. Say so once, where the operator can act.
            String key = cacheProjectId(ctx) + "|"
                    + table.getName().toUpperCase(java.util.Locale.ROOT) + "|"
                    + strategy.getColumn();
            if (sentinelCursorNotices.add(key)) {
                result.notice = "Cursor column " + strategy.getColumn() + " on "
                        + table.getName() + " only ever holds the minimum value (-infinity or a"
                        + " zero date), so incremental sync cannot detect new or changed rows."
                        + " Choose a different cursor column (for example the integer primary"
                        + " key) or switch this table to FULL_COMPARE.";
                log.warn("{}", result.notice);
            }
        }
        if (upperBound == null) {
            // Same reasoning as fullLoad: a watermark we cannot re-parse must not be
            // bound as a window edge (null would silently match no rows and still
            // advance the cursor past them). Fail the cycle and retry next round.
            log.warn("Cannot parse high-watermark '{}' for {} (column {}); skipping this cycle",
                    watermark, table.getName(), strategy.getColumn());
            result.error = "Unparseable high-watermark: " + watermark;
            return result;
        }
        boolean nullCursorTargetable = table.hasPrimaryKey()
                && !strategy.isPseudoColumn() && cursorMayBeNull(table, strategy);
        boolean rangeIsEmpty = lastCursor != null && !isAfter(upperBound, lastCursor);
        if (rangeIsEmpty && !nullCursorTargetable) {
            // Without a NULL-cursor branch there is nothing an empty range can deliver.
            return result;
        }

        SqlDialect sourceDialect = ctx.getSourceDialect();
        String cursorCol = KeysetChunker.sqlRef(sourceDialect, strategy);
        java.util.List<Object> nullCursorParams = java.util.List.of();
        PendingNullScan pendingNullScan = null;
        boolean nullCursorBranch = false;
        // Value-aware: a special literal bound (-infinity / zero date) needs its cast.
        String lowerPlaceholder = sourceDialect.comparisonPlaceholder(
                strategy.getJdbcType(), lastCursor);
        String upperPlaceholder = sourceDialect.comparisonPlaceholder(
                strategy.getJdbcType(), upperBound);
        // Half-open lower bound, closed upper bound: each row is delivered exactly once per
        // window, and the closed upper bound is what makes the window immune to concurrent
        // writes arriving mid-read.
        String selectSql = "SELECT * FROM "
                + sourceDialect.qualify(ctx.getSourceSchema(), table.getName())
                + " WHERE (" + cursorCol + " > " + lowerPlaceholder
                + " AND " + cursorCol + " <= " + upperPlaceholder + ")";
        if (strategy.isPseudoColumn()) {
            // ORA_ROWSCN is never NULL: no margin rows to re-deliver and no keyless-table
            // warning to raise.
        } else if (table.hasPrimaryKey() && cursorMayBeNull(table, strategy)) {
            // NULL cursor rows cannot belong to any window. With a primary key the upsert
            // makes a replay a no-op. A declared NOT NULL cursor column skips the OR
            // entirely — on MySQL/SQL Server the mixed range/IS NULL predicate can
            // prevent a plain index range scan. A one-time probe still caps the case.
            if (nullCursorWithinCap(sourceConn, table, strategy, ctx)) {
                NullCursorPlan plan = planNullCursor(sourceConn, table, strategy, ctx,
                        cursorCol);
                if (plan != null) {
                    selectSql += plan.clause();
                    nullCursorParams = plan.params();
                    pendingNullScan = plan.pending();
                    nullCursorBranch = plan.clause() != null && !plan.clause().isEmpty();
                }
            }
        } else {
            // A keyless replay would duplicate those rows, so they are left to the
            // one-time seed; surface the limitation instead of dropping it silently.
            warnNullCursorRows(sourceConn, table, strategy, ctx);
        }
        if (rangeIsEmpty && !nullCursorBranch) {
            // The value window is empty and the NULL-cursor plan produced no clause (no NULL
            // rows, or outside the refresh interval). Skip the window SELECT/upsert entirely
            // — the previous code still ran the full window machinery on every idle poll for
            // nullable cursor columns.
            result.newCursorValue = null;
            return result;
        }
        String windowSql = selectSql;
        selectSql += " ORDER BY " + cursorCol;

        List<Object> params = new ArrayList<>();
        params.add(lastCursor);
        params.add(upperBound);
        if (!nullCursorParams.isEmpty()) {
            params.addAll(nullCursorParams);
        }

        // Same-instance incremental windows can execute source SELECT + target upsert as one
        // server-side statement, avoiding the JVM row loop and network transfer entirely.
        long incrementalStart = System.nanoTime();
        IncrementalWindowCount windowCount = new IncrementalWindowCount();
        IncrementalPathStats.Path incrementalPath =
                IncrementalPathStats.Path.SAME_INSTANCE_SERVER;
        IncrementalPathStats.Reason incrementalReason = null;
        WriteStats stats = trySameInstanceIncrementalServerCopy(sourceConn, targetConn, windowSql,
                params, table, targetTable, strategy, ctx);
        if (stats == null && shouldUseIncrementalPgCopyPassthrough(sourceConn, targetConn, table,
                strategy, ctx, windowSql, params, windowCount)) {
            int copyWorkers = incrementalParallelWorkers(sourceConn, table, strategy, ctx,
                    windowSql, params, nullCursorBranch, pendingNullScan, windowCount);
            if (copyWorkers > 1) {
                WriteStats parallelCopy = null;
                try {
                    parallelCopy = parallelIncrementalPgCopy(sourceConn, targetConn, windowSql,
                            params, table, targetTable, strategy, upperBound, ctx, copyWorkers);
                } catch (SQLException e) {
                    blockParallelIncremental(ctx, table);
                    IncrementalPathStats.recordParallelFallback();
                    log.warn("Parallel incremental COPY for {} failed ({}); retrying with one"
                            + " COPY stream", table.getName(), e.getMessage());
                }
                if (parallelCopy != null) {
                    stats = parallelCopy;
                    incrementalPath = IncrementalPathStats.Path.PARALLEL_COPY;
                }
            }
            if (stats == null) {
                stats = tryIncrementalPgCopyPassthrough(sourceConn, targetConn, windowSql,
                        params, table, targetTable, ctx);
                if (stats != null) {
                    incrementalPath = IncrementalPathStats.Path.COPY_PASSTHROUGH;
                }
            }
        }
        if (stats == null) {
            // Large polling windows can use the target's native bulk writer into a private
            // staging table and one set-based merge. Small windows keep the established
            // batched upsert so the staging DDL/merge overhead never slows a 2-second poll.
            int incrementalBulkThreshold =
                    properties.incrementalBulkMinRowsFor(ctx.effectiveTargetType());
            boolean incrementalBulk = shouldUseIncrementalBulkStaging(sourceConn, table, strategy,
                    ctx, windowSql, params, incrementalBulkThreshold, windowCount);
            if (incrementalBulk) {
                incrementalPath = IncrementalPathStats.Path.STAGING_BULK;
                String noticeKey = projectScope(ctx) + ":incbulk:" + table.getName();
                if (incrementalBulkNotices.add(noticeKey)) {
                    log.info("Incremental window of {} uses staging bulk load (threshold {} row(s))",
                            table.getName(), incrementalBulkThreshold);
                }
                try {
                    stats = copyRows(sourceConn, targetConn, selectSql, params, table, targetTable,
                            ctx, null, null, ctx.getBatchSize(),
                            adaptiveFetchSize(properties.getFetchSize(), table, sourceConn, ctx),
                            false, true, true, false);
                } catch (StagingFallbackException e) {
                    log.warn("Incremental staging bulk load for {} unavailable ({}); retrying the"
                            + " window through batched upsert", table.getName(), e.getMessage());
                    rollbackQuietly(targetConn);
                    incrementalPath = IncrementalPathStats.Path.DIRECT_BATCH;
                    incrementalReason = IncrementalPathStats.Reason.STAGING_FALLBACK;
                    stats = copyRows(sourceConn, targetConn, selectSql, params, table, targetTable,
                            ctx, null, null, ctx.getBatchSize(),
                            adaptiveFetchSize(properties.getFetchSize(), table, sourceConn, ctx),
                            false, true, false, false);
                }
            } else {
                incrementalPath = IncrementalPathStats.Path.DIRECT_BATCH;
                incrementalReason = directIncrementalReason(table, strategy, ctx);
                int parallelWorkers = incrementalParallelWorkers(sourceConn, table, strategy, ctx,
                        windowSql, params, nullCursorBranch, pendingNullScan, windowCount);
                if (parallelWorkers > 1) {
                    WriteStats parallel = null;
                    try {
                        parallel = parallelIncrementalCopy(sourceConn, targetConn,
                                windowSql, params, table, targetTable, strategy, upperBound, ctx,
                                parallelWorkers);
                    } catch (SQLException e) {
                        // Workers commit idempotent upserts independently; replaying the whole
                        // window sequentially is safe and avoids failing the cycle on a
                        // transient range failure.
                        blockParallelIncremental(ctx, table);
                        IncrementalPathStats.recordParallelFallback();
                        log.warn("Parallel incremental window of {} failed ({}); retrying"
                                + " sequentially", table.getName(), e.getMessage());
                    }
                    if (parallel != null) {
                        stats = parallel;
                        incrementalPath = IncrementalPathStats.Path.PARALLEL_BATCH;
                        incrementalReason = null;
                    }
                }
                if (stats == null) {
                    // This window IS replayed: the safety margin rewinds the stored watermark, so the
                    // newest rows come back every cycle. On an emulated-upsert target the writer must
                    // therefore skip rows that already hold these values, or each idle cycle files the
                    // same edit in the change log again.
                    stats = copyRows(sourceConn, targetConn, selectSql, params, table, targetTable,
                            ctx, null, null, ctx.getBatchSize(),
                            adaptiveFetchSize(properties.getFetchSize(), table, sourceConn, ctx),
                            false, true);
                }
            }
        }
        long incrementalNanos = Math.max(0L, System.nanoTime() - incrementalStart);
        IncrementalPathStats.record(cacheProjectId(ctx), table.getName(), incrementalPath,
                incrementalReason, stats == null ? 0L : stats.read,
                stats == null ? 0L : stats.changedRows(), incrementalNanos);
        if (pendingNullScan != null) {
            recordNullScan(pendingNullScan);
        }
        result.rowsWritten = stats.read;
        applyStats(result, stats);

        if (stats.read > 0) {
            // 只有目标真的动了才值得在 INFO 上说话。安全余量每轮都会把边界那一秒的行重发
            // 一遍（见上面 applySafetyLagIfKeyed 的说明），空闲项目上那是"每表每秒一行
            // Synced N row(s) (0 changed)"——用户看到只会以为数据一直在变。SyncTaskRunner
            // 那句 "Sync of 'X' finished" 用的就是同一条约定：没有改动就留在 DEBUG。
            if (result.getRowsChanged() > 0) {
                log.info("Synced {} row(s) ({} changed) for {} in window ({} .. {}]",
                        stats.read, result.getRowsChanged(), table.getName(),
                        progress.getLastSyncValue(), watermark);
            } else {
                log.debug("Re-read {} row(s) and wrote nothing for {} in window ({} .. {}]"
                        + " (safety-margin replay)",
                        stats.read, table.getName(), progress.getLastSyncValue(), watermark);
            }
        }

        if (rangeIsEmpty) {
            // The range window matched nothing; only the NULL-cursor branch could have
            // produced rows. Never move the stored cursor backwards to this watermark.
            result.newCursorValue = null;
            return result;
        }

        // Rewind the persisted watermark slightly, so a source transaction that committed
        // out of clock order is re-read next cycle instead of being skipped forever.
        // Decided by the watermark's VALUE, not the strategy kind: a temporal column
        // resolved as IDENTITY (e.g. a create-time column) still parses as an instant and
        // gets the lag; a numeric identity watermark does not parse and passes through.
        // The lag itself is keyed-table only: replaying margin rows into a keyless target
        // duplicates them, which is the bug this used to cause every cycle.
        long lagCap = properties.getSafetyLagMaxRows();
        if (table.hasPrimaryKey() && lagCap > 0 && stats.read > lagCap) {
            // A dense boundary second (or a large catch-up window) would otherwise be
            // re-read every poll forever. Persist the watermark and let the audit cover
            // late commits in this window.
            log.warn("Incremental window of {} read {} row(s) (cap {}); not rewinding the"
                    + " cursor for the safety margin this cycle", table.getName(), stats.read,
                    lagCap);
            result.newCursorValue = watermark;
        } else {
            result.newCursorValue = applySafetyLagIfKeyed(table, watermark);
        }
        return result;
    }

    /**
     * Rewinds a timestamp watermark for a <em>keyed</em> table only.
     *
     * <p>On a keyless table the safety lag is deliberately skipped: its margin rows would
     * be plain INSERTs (the emulated upsert cannot match them), so every cycle would add
     * duplicates. Keeping the exact watermark loses the late-commit protection instead —
     * the lesser evil, since duplicates are silently wrong while the uncovered window is
     * bounded by the lag and rows only miss when they commit after the read snapshot.
     */
    private String applySafetyLagIfKeyed(TableMeta table, String watermark) {
        if (!table.hasPrimaryKey()) {
            return watermark;
        }
        return applySafetyLag(watermark);
    }

    /**
     * Subtracts the configured safety margin from a timestamp watermark.
     *
     * <p>The cost is that rows in the margin are re-delivered on the next cycle; the upsert
     * absorbs them. The benefit is that late-committing transactions are never lost.
     */
    private String applySafetyLag(String watermark) {
        long lag = properties.getSafetyLagMs();
        if (lag <= 0) {
            return watermark;
        }
        return subtractSafetyLag(watermark, lag);
    }

    /**
     * Rewinds a stored watermark by {@code lagMs}, in whichever form it was stored.
     *
     * <p>Zone-less timestamps are stored as wall-clock text (see
     * {@link JdbcRowMapper#cursorToString}); an ISO instant comes from a zone-aware cursor
     * or from an older version. Wall text must be rewound on the wall clock — parsing it
     * through {@code Instant} would either fail (and silently disable the margin) or
     * reinterpret it in the default zone and shift a pre-1949 gap time.
     */
    static String subtractSafetyLag(String watermark, long lagMs) {
        // The next window uses a STRICT lower bound (col > cursor). Rewinding by exactly
        // lagMs therefore excluded a row whose cursor value equals watermark - lagMs — the
        // left edge of the very margin meant to re-read late commits. One extra second
        // makes that edge strict-safe for every temporal precision (a second-precision
        // DATETIME is the case where the excluded edge is a whole second wide).
        long rewindMs = lagMs + 1_000L;
        try {
            Instant instant = Instant.parse(watermark);
            return instant.minusMillis(rewindMs).toString();
        } catch (Exception e) {
            String text = watermark.trim();
            try {
                LocalDateTime wall = LocalDateTime.parse(text.replace(' ', 'T'));
                return JdbcRowMapper.wallClockToString(wall.minusNanos(rewindMs * 1_000_000L));
            } catch (Exception notDateTime) {
                // A DATE/TIME cursor was stored as "yyyy-MM-dd"/"HH:mm:ss". Neither form
                // parsed above, so the safety margin silently disappeared and rows stamped
                // with the same day/time-of-day were never picked up again.
                try {
                    // A DATE cursor cannot express a sub-day margin. Keeping the day meant
                    // the strict lower bound (col > cursor) excluded every row inserted
                    // later the SAME day, and the equal-watermark early return skipped the
                    // window entirely. Rewind by one day: the current day is re-read each
                    // poll (bounded by one day's rows), which is the only correct choice.
                    // Late rows for the PREVIOUS day still rely on the row-count audit.
                    java.time.LocalDate day = java.time.LocalDate.parse(text);
                    return day.minusDays(1).toString();
                } catch (Exception notDate) {
                    try {
                        java.time.LocalTime original = java.time.LocalTime.parse(text);
                        java.time.LocalTime rewound = original.minusSeconds(
                                Math.max(1L, lagMs / 1_000L) + 1L);
                        // Midnight wrap (00:00:05 - 60s) would jump to 23:59:05 and then
                        // advance past rows in the last minute of the day. Do not rewind.
                        return rewound.compareTo(original) > 0 ? watermark : rewound.toString();
                    } catch (Exception notTime) {
                        // Not a temporal value at all; leave it alone rather than corrupt it.
                        return watermark;
                    }
                }
            }
        }
    }

    /**
     * Reads the dialect's upper-bound aggregate over the cursor column — {@code MAX} for
     * most products and cursor types, {@code LAST} where a TIMESTAMP has no {@code MAX}
     * (TDengine, and only there: on a numeric cursor {@code LAST} is not a maximum). It is
     * the upper bound of this cycle's window, captured before any data is read.
     */
    private String readHighWatermark(Connection sourceConn, TableMeta table,
                                     CursorStrategy strategy, SyncContext ctx) throws SQLException {
        if (!strategy.isIncremental()) {
            return null;
        }
        SqlDialect dialect = ctx.getSourceDialect();
        String sql = "SELECT " + dialect.highWatermarkMaxExpression(
                        KeysetChunker.sqlRef(dialect, strategy), strategy.getJdbcType())
                + " FROM "
                + dialect.qualify(ctx.getSourceSchema(), table.getName());
        try (Statement st = sourceConn.createStatement()) {
            // A MAX over an unindexed cursor column is a full scan: it belongs to the copy's
            // budget, not to the short-statement one (see sync.copy-timeout-seconds).
            JdbcUtil.applyQueryTimeout(st, properties.getCopyTimeoutSeconds());
            try (ResultSet rs = st.executeQuery(sql)) {
                if (rs.next()) {
                    Object value = readWatermarkValue(rs, strategy,
                            table.column(strategy.getColumn())
                                    .map(ColumnMeta::getTypeName).orElse(null),
                            ctx.effectiveSourceType());
                    if (!rs.wasNull() && value != null) {
                        return JdbcRowMapper.cursorToString(value);
                    }
                }
            }
        }
        return null;
    }

    /**
     * Reads the aggregate value using the accessor matching the cursor column's type.
     *
     * <p>The strategy {@link CursorStrategy.Kind Kind} says how window semantics work; it
     * must not decide the JDBC read. In particular a TIME (or DATE) column the user picked
     * explicitly is still Kind TIMESTAMP, and reading it with {@code getTimestamp} produced
     * an instant the TIME parser could not round-trip ("Unparseable high-watermark" every
     * cycle), while a temporal creation column with Kind IDENTITY went through
     * {@code getObject} and came back as a driver-specific {@code LocalDateTime} whose
     * UTC-instant encoding shifted the window by the server timezone.
     */
    static Object readWatermarkValue(ResultSet rs, CursorStrategy strategy, String typeName,
                                     DatabaseType sourceType) throws SQLException {
        switch (strategy.getJdbcType()) {
            case java.sql.Types.TIME:
            case java.sql.Types.TIME_WITH_TIMEZONE:
                // Ruling R5: the literal, not rs.getTime — TIME watermarks legally exceed
                // 24h or go negative, which getTime rejects or wraps; cursorToString stores
                // the literal text and cursorFromString binds it back exactly.
                return rs.getString(1);
            case java.sql.Types.DATE: {
                // The temporal getter turns special values into sentinels or throws:
                // PostgreSQL '-infinity' comes back through getDate as a bogus 9055-12-03
                // (a cursor from which every real date reads as "already delivered"), and
                // MySQL's legacy zero date throws outright. Read the literal for those two
                // families; finite values keep the Date binding every other source expects.
                String literal = rs.getString(1);
                if (JdbcRowMapper.isPostgresFamily(sourceType)
                        && JdbcRowMapper.isPostgresInfinity(literal)) {
                    return literal.trim();
                }
                if (JdbcRowMapper.isMysqlSource(sourceType)
                        && JdbcRowMapper.isZeroDateLiteral(literal)) {
                    return literal.trim();
                }
                return rs.getDate(1);
            }
            case java.sql.Types.TIMESTAMP:
            case java.sql.Types.TIMESTAMP_WITH_TIMEZONE:
                // Same zone semantics as the row read: a zone-less TIMESTAMP is a wall
                // clock, and getTimestamp would move a pre-1949 Shanghai gap time forward
                // by an hour — which then persisted as the next cycle's window edge.
                return JdbcRowMapper.readTemporal(rs, 1, strategy.getJdbcType(), typeName,
                        sourceType);
            default:
                // Kind IDENTITY with a numeric column.
                return rs.getObject(1);
        }
    }

    /**
     * Counts rows whose cursor column is NULL, so a keyless incremental table's uncovered
     * rows produce a visible warning instead of vanishing silently. Cheap (one indexed
     * NULL-range lookup) and only run on the keyless path.
     */
    private void warnNullCursorRows(Connection sourceConn, TableMeta table,
                                    CursorStrategy strategy, SyncContext ctx) {
        if (strategy.isPseudoColumn()) {
            // ORA_ROWSCN is never NULL; counting NULLs would be a pointless full scan.
            return;
        }
        // Report once per table/column per process: the COUNT(*) is a full scan on a keyless
        // table and a clean/dirty verdict does not change cycle to cycle.
        if (!nullCursorChecked.add(projectScope(ctx) + ':' + table.getName() + ':'
                + strategy.getColumn())) {
            return;
        }
        if (bookkeepingCountWouldScan(sourceConn, table, strategy, ctx, "NULL-cursor probe")) {
            return;
        }
        SqlDialect dialect = ctx.getSourceDialect();
        String sql = "SELECT COUNT(*) FROM "
                + dialect.qualify(ctx.getSourceSchema(), table.getName())
                + " WHERE " + dialect.quoteIdentifier(strategy.getColumn()) + " IS NULL";
        try (Statement st = sourceConn.createStatement()) {
            JdbcUtil.applyQueryTimeout(st, properties.getQueryTimeoutSeconds());
            try (ResultSet rs = st.executeQuery(sql)) {
                if (rs.next() && rs.getLong(1) > 0) {
                    log.warn("Table {} has {} row(s) with a NULL cursor column {} and no primary"
                                    + " key: the seed delivers them once but later cycles cannot"
                                    + " re-deliver them without duplicating. Fill the column or add"
                                    + " a primary key.",
                            table.getName(), rs.getLong(1), strategy.getColumn());
                }
            }
        } catch (SQLException e) {
            log.debug("Could not count NULL-cursor rows for {}: {}",
                    table.getName(), e.getMessage());
        }
    }

    private Object parseCursor(String stored, CursorStrategy strategy) {
        if (stored == null) {
            return null;
        }
        return JdbcRowMapper.cursorFromString(stored, strategy.getJdbcType());
    }

    /**
     * Verdict of one row-count audit: how many rows each side holds at or below the cursor.
     *
     * <p>Both counts share the same bound, so they are directly comparable regardless of what
     * the source has written since.
     */
    @Getter
    public static final class RowCountAudit {
        private final long sourceRows;
        private final long targetRows;

        // Package-private so the engine's tests can hand one back from a mocked audit.
        RowCountAudit(long sourceRows, long targetRows) {
            this.sourceRows = sourceRows;
            this.targetRows = targetRows;
        }

        /** True when the target is missing rows the cursor claims were already delivered. */
        public boolean isTargetShort() {
            return targetRows < sourceRows;
        }

    }

    /**
     * Column rules that transform the cursor column or a primary key make the source's raw
     * values incomparable with what the target stores. The content audit already skips such
     * tables; the row-count audit and targeted key repair must do the same instead of
     * reporting a deficit every interval or comparing raw keys against cleansed ones.
     */
    private static boolean cleansesColumn(SyncContext ctx, TableMeta table, String column) {
        if (ctx == null || table == null || column == null) {
            return false;
        }
        ColumnCleanser cleanser = ColumnCleanser.forTable(ctx.getConfig(), table.getName());
        if (cleanser.isNoOp()) {
            return false;
        }
        for (String transformed : cleanser.columns()) {
            if (column.equalsIgnoreCase(transformed)) {
                return true;
            }
        }
        return false;
    }

    private static boolean cleansesAnyColumn(SyncContext ctx, TableMeta table,
                                             List<String> columns) {
        if (columns == null) {
            return false;
        }
        for (String column : columns) {
            if (cleansesColumn(ctx, table, column)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Counts rows on both sides at or below the persisted cursor, to check that everything the
     * cursor claims to have delivered is really in the target.
     *
     * <p>The bound is what makes this trustworthy. Comparing whole tables would flag every
     * source row written since the last poll, which has legitimately not been synced yet; both
     * counts are therefore restricted to {@code cursorColumn <= lastSyncValue}, the exact range
     * the cursor asserts is complete.
     *
     * <p>The test is deliberately one-sided. A target holding extra rows is fine — rows deleted
     * at the source survive there when {@code syncDeletes} is off — so only a target that is
     * short is treated as broken. That also means the audit can miss a deficit that surplus rows
     * happen to mask, which is the right way to be wrong: acting on this triggers a full reload,
     * and a reload provoked by a miscount would be worse than a gap left for the next audit.
     *
     * @return null when there is nothing meaningful to compare — a non-incremental strategy, or
     *         a table whose cursor has not been established yet
     */
    public RowCountAudit auditSyncedRowCounts(Connection sourceConn, Connection targetConn,
                                              TableMeta table, CursorStrategy strategy,
                                              SyncProgress progress, SyncContext ctx)
            throws SQLException {
        // A pseudo-column cursor (ORA_ROWSCN) exists only on the source; the target has no
        // column to bound the comparison with, so the bounded audit cannot run for it.
        if (!strategy.isIncremental() || strategy.getColumn() == null
                || strategy.isPseudoColumn()) {
            return null;
        }
        if (cleansesColumn(ctx, table, strategy.getColumn())
                || cleansesAnyColumn(ctx, table, table.getPrimaryKeys())) {
            return null;
        }
        Object cursor = parseCursor(progress.getLastSyncValue(), strategy);
        if (cursor == null) {
            // Nothing claimed as delivered yet; the next cycle's initial load covers it.
            return null;
        }
        if (bookkeepingCountWouldScan(sourceConn, table, strategy, ctx, "row-count audit")) {
            // The audit exists to catch a short target; a COUNT(*) over a large unindexed
            // table is the one statement guaranteed to hit the timeout instead, and its
            // expiry retires the pooled connection for the rest of the cycle.
            return null;
        }

        SqlDialect targetDialect = ctx.getTargetDialect();
        String targetTable = ctx.getConfig().targetTableName(table.getName());
        if (targetCountWouldScan(targetConn, ctx, table, strategy, targetTable)) {
            return null;
        }

        Object bound = auditedBound(targetConn, ctx, table, strategy, cursor);

        SqlDialect sourceDialect = ctx.getSourceDialect();
        long sourceRows = countAtOrBelow(sourceConn, sourceDialect,
                sourceDialect.qualify(ctx.getSourceSchema(), table.getName()),
                sourceDialect.quoteIdentifier(strategy.getColumn()), bound,
                strategy.getJdbcType());

        String targetCursorColumn = targetColumn(targetConn, ctx, targetTable,
                strategy.getColumn());
        long targetRows = countAtOrBelow(targetConn, targetDialect,
                targetDialect.qualify(ctx.getTargetSchema(), targetTable),
                targetDialect.quoteIdentifier(targetCursorColumn), bound,
                strategy.getJdbcType());

        return new RowCountAudit(sourceRows, targetRows);
    }

    /**
     * The cursor value the audit AND its targeted repair are both bounded by.
     *
     * <p>The target cursor column can be coarser than the source's — a legacy table created as
     * DATETIME(0) before the MySQL dialect emitted DATETIME(6). Drivers ROUND fractional
     * seconds on insert, so a row exactly at the bound can be stored up to half a unit ABOVE
     * it; comparing the raw bound on both sides then reports the target as permanently short
     * and fires corrective reload after reload. Truncate the bound to the target column's own
     * scale and use it everywhere: every row the truncated bound counts at the source was
     * synced, and its rounded stored value still satisfies the truncated bound — no false
     * deficit. Rows whose stored value rounds past it simply drop out of both counts, and an
     * unsynced row just above the bound can only inflate the TARGET side, which the one-sided
     * test ignores by design.
     */
    Object auditedBound(Connection targetConn, SyncContext ctx, TableMeta table,
                                CursorStrategy strategy, Object cursor) {
        Object bound = cursor;
        if (cursor instanceof Timestamp) {
            int scale = targetCursorScale(targetConn, ctx.projectId(), ctx.getTargetSchema(),
                    ctx.getConfig().targetTableName(table.getName()),
                    ctx.getConfig().targetColumnName(strategy.getColumn()),
                    mysqlFamily(ctx), targetDbId(ctx));
            bound = truncateToScale((Timestamp) cursor, scale);
        } else if (cursor instanceof LocalDateTime) {
            int scale = targetCursorScale(targetConn, ctx.projectId(), ctx.getTargetSchema(),
                    ctx.getConfig().targetTableName(table.getName()),
                    ctx.getConfig().targetColumnName(strategy.getColumn()),
                    mysqlFamily(ctx), targetDbId(ctx));
            bound = truncateToScale((LocalDateTime) cursor, scale);
        }
        return bound;
    }

    /**
     * Verdict of a targeted drift repair.
     *
     * <p>{@code handled} means the missing rows were found by key and upserted; an unhandled
     * repair changes nothing and leaves the caller its existing fallback (clear the cursor,
     * reload the whole table).
     */
    @Getter
    public static final class RowDriftRepair {
        private final boolean handled;
        private final long repairedRows;
        private final String reason;

        private RowDriftRepair(boolean handled, long repairedRows, String reason) {
            this.handled = handled;
            this.repairedRows = repairedRows;
            this.reason = reason;
        }

        public static RowDriftRepair repaired(long rows) {
            return new RowDriftRepair(true, rows, null);
        }

        public static RowDriftRepair unhandled(String reason) {
            return new RowDriftRepair(false, 0L, reason);
        }
    }

    /**
     * Repairs a short target without reloading it: walk the audited key range in index-only
     * key pages, compare the keys each side holds, and upsert only the rows that are missing.
     *
     * <p>This is the answer to the backfilled-row case the audit exists for. Clearing the
     * cursor and reloading is correct — a row written with a cursor value at or below the
     * watermark is invisible to the incremental window forever, and the reload is what makes
     * it visible — but it pays a full read and a full rewrite of the table to recover a
     * handful of rows. The same job is done here for a fraction of that: the source's keys
     * are compared against the target's inside the very range the audit counted, and only the
     * differing rows are copied.
     *
     * <p>The walk is deliberately cheap: the audited range is first split on sampled key
     * boundaries and only the ranges whose counts disagree are walked page by page, so a
     * mostly-clean table transfers almost no keys. Where the ranges cannot be sampled (no
     * window functions) the whole range is walked once, which is still index-only.
     *
     * <p>The cursor is untouched. Declining — no primary key, no readable cursor column, a
     * gap above {@code sync.row-count-repair-max-rows}, or a walk that finds nothing — is not
     * a failure: the caller falls back to the full reload, exactly as before this existed.
     *
     * @return the outcome; never null
     * @throws SQLException when a statement fails; the caller must treat that as "declined"
     *                      and fall back, never as a reason to fail the table
     */
    public RowDriftRepair repairMissingRows(Connection sourceConn, Connection targetConn,
                                            TableMeta table, CursorStrategy strategy,
                                            SyncProgress progress, RowCountAudit audit,
                                            SyncContext ctx) throws SQLException {
        if (audit == null || !audit.isTargetShort()) {
            return RowDriftRepair.unhandled("the target already holds every claimed row");
        }
        if (!strategy.isIncremental() || strategy.getColumn() == null
                || strategy.isPseudoColumn()) {
            return RowDriftRepair.unhandled(
                    "the cursor column cannot be compared on the target");
        }
        List<String> pkColumns = table.getPrimaryKeys();
        if (pkColumns == null || pkColumns.isEmpty()) {
            return RowDriftRepair.unhandled(
                    "the table has no primary key, so the missing rows cannot be named");
        }
        if (cleansesAnyColumn(ctx, table, pkColumns)) {
            return RowDriftRepair.unhandled("a column rule transforms a primary key column, so"
                    + " source and target keys cannot be compared");
        }
        if (cleansesColumn(ctx, table, strategy.getColumn())) {
            return RowDriftRepair.unhandled("a column rule transforms the cursor column, so"
                    + " the audited range cannot be compared");
        }
        long missing = audit.getSourceRows() - audit.getTargetRows();
        int ceiling = properties.getRowCountRepairMaxRows();
        if (ceiling <= 0 || missing > ceiling) {
            return RowDriftRepair.unhandled(missing + " row(s) missing is above the"
                    + " targeted-repair ceiling of " + ceiling);
        }
        Object cursor = parseCursor(progress.getLastSyncValue(), strategy);
        if (cursor == null) {
            return RowDriftRepair.unhandled("the stored cursor cannot be parsed");
        }
        SqlDialect sourceDialect = ctx.getSourceDialect();
        SqlDialect targetDialect = ctx.getTargetDialect();
        Object bound = auditedBound(targetConn, ctx, table, strategy, cursor);
        int pageSize = Math.max(1, properties.getChunkSize());

        String targetTableName = ctx.getConfig().targetTableName(table.getName());
        List<String> targetPkColumns = targetSpellings(targetConn, ctx, targetTableName,
                pkColumns);
        CursorStrategy targetStrategy = strategy.withColumn(
                targetColumn(targetConn, ctx, targetTableName, strategy.getColumn()));
        List<String> pkTypeNames = pkTypeNames(table, pkColumns);
        List<List<Object>> missingKeys = new ArrayList<>();
        for (KeyRange range : repairCandidateRanges(sourceConn, table, strategy, bound, ctx,
                audit.getSourceRows(), pageSize)) {
            if (Thread.currentThread().isInterrupted()) {
                return RowDriftRepair.unhandled("stop requested mid-walk");
            }
            long sourceRows = countKeyRange(sourceConn, sourceDialect, ctx.getSourceSchema(),
                    table.getName(), pkColumns, pkTypeNames, range, strategy, bound);
            if (sourceRows == 0) {
                continue;
            }
            long targetRows = countKeyRange(targetConn, targetDialect, ctx.getTargetSchema(),
                    targetTableName, targetPkColumns, pkTypeNames, range, targetStrategy, bound);
            if (sourceRows <= targetRows) {
                // Surplus rows on the target are expected (deletes not synced); only a range
                // that is short can hold a missing key.
                continue;
            }
            collectMissingKeys(sourceConn, targetConn, sourceDialect, targetDialect,
                    ctx.getSourceSchema(), table.getName(), ctx.getTargetSchema(),
                    targetTableName, pkColumns, targetPkColumns, pkTypeNames,
                    strategy, targetStrategy, bound, range, pageSize, missingKeys,
                    ctx.effectiveSourceType(), ctx.effectiveTargetType());
            if (missingKeys.size() > ceiling) {
                return RowDriftRepair.unhandled(missingKeys.size() + " missing row(s) found"
                        + " is above the targeted-repair ceiling of " + ceiling);
            }
        }
        if (missingKeys.isEmpty()) {
            return RowDriftRepair.unhandled("the key walk found no missing row"
                    + " (a duplicate on the target may be masking the deficit)");
        }

        long repaired = 0L;
        // Batched so a single statement stays short: Oracle rejects an IN list longer than
        // 1000 expressions, and 200 keys is a comfortable size everywhere.
        int keyBatch = 200;
        for (int from = 0; from < missingKeys.size(); from += keyBatch) {
            List<List<Object>> slice = missingKeys.subList(from,
                    Math.min(from + keyBatch, missingKeys.size()));
            List<Object> params = new ArrayList<>();
            String sql = KeysetChunker.keysSelectSql(sourceDialect, ctx.getSourceSchema(),
                    table.getName(), pkColumns, null, slice, strategy, bound, params,
                    pkTypeNames);
            repaired += copyRows(sourceConn, targetConn, sql, params, table,
                    ctx.getConfig().targetTableName(table.getName()), ctx).read;
        }
        if (repaired == 0) {
            // Keys were found but none of their rows could be read back inside the watermark.
            // That is not a repair; let the caller do what always worked.
            return RowDriftRepair.unhandled(
                    "the missing keys no longer resolve to rows inside the audited range");
        }
        return RowDriftRepair.repaired(repaired);
    }

    /**
     * The key ranges worth counting: the audited span split on sampled boundaries, or the
     * single whole span when the source cannot sample (no window functions).
     */
    private List<KeyRange> repairCandidateRanges(Connection sourceConn, TableMeta table,
                                                 CursorStrategy strategy, Object bound,
                                                 SyncContext ctx, long sourceRows, int pageSize)
            throws SQLException {
        // Enough ranges that a walk of one costs about a page, but capped so a huge table
        // does not spend its savings on sampling and counting. Two is the minimum: one range
        // is the unsampled walk.
        long wanted = (sourceRows + pageSize - 1) / pageSize;
        int buckets = (int) Math.max(2, Math.min(16, wanted));
        List<List<Object>> boundaries = sampleKeyBoundaries(sourceConn, table, strategy, bound,
                ctx, buckets);
        if (boundaries != null) {
            List<KeyRange> ranges = sampledRanges(boundaries);
            if (!ranges.isEmpty()) {
                return ranges;
            }
        }
        return List.of(KeyRange.sampled(null, null));
    }

    /** {@code COUNT(*)} of one key range at or below the watermark, on either side. */
    private long countKeyRange(Connection conn, SqlDialect dialect, String schema, String table,
                               List<String> pkColumns, List<String> pkTypeNames, KeyRange range,
                               CursorStrategy strategy, Object bound) throws SQLException {
        List<Object> params = new ArrayList<>();
        String sql = KeysetChunker.rangeCountSql(dialect, schema, table, pkColumns, range.lower,
                range.upper, strategy, bound, params, pkTypeNames);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            JdbcUtil.applyQueryTimeout(ps, properties.getQueryTimeoutSeconds());
            for (int i = 0; i < params.size(); i++) {
                JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), dialect);
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    /**
     * Walks one key range page by page and records every source key the target lacks.
     *
     * <p>Only keys cross the wire — never row bodies. The target is read page by page over
     * the source page's key window until the window is exhausted (or every source key is
     * found), so target-only surplus keys cannot hide a source key on a later page.
     */
    private void collectMissingKeys(Connection sourceConn, Connection targetConn,
                                    SqlDialect sourceDialect, SqlDialect targetDialect,
                                    String sourceSchema, String sourceTable, String targetSchema,
                                    String targetTable, List<String> pkColumns,
                                    List<String> targetPkColumns, List<String> pkTypeNames,
                                    CursorStrategy strategy, CursorStrategy targetStrategy,
                                    Object bound, KeyRange range,
                                    int pageSize, List<List<Object>> missingKeys,
                                    DatabaseType sourceType, DatabaseType targetType)
            throws SQLException {
        // The lower edge moves page by page; the range's own upper edge always bounds it.
        List<Object> lastPk = range.lower;
        while (true) {
            List<Object> params = new ArrayList<>();
            String sql = KeysetChunker.keyPageSql(sourceDialect, sourceSchema, sourceTable,
                    pkColumns, lastPk, range.upper, strategy, bound, pageSize, params,
                    pkTypeNames);
            List<List<Object>> sourceKeys = readKeys(sourceConn, sourceDialect, sql, params,
                    pkColumns.size(), sourceType);
            if (sourceKeys.isEmpty()) {
                return;
            }
            List<Object> pageEnd = sourceKeys.get(sourceKeys.size() - 1);
            Set<String> sourcePageKeys = new HashSet<>();
            for (List<Object> key : sourceKeys) {
                sourcePageKeys.add(normalizedKey(key));
            }
            Set<String> present = new HashSet<>();
            // The target window can hold more keys than the source window (rows deleted at
            // the source, or target-only extras). Page through the whole target window
            // instead of reading only its first page, or source keys past that page would
            // be reported missing and needlessly repaired.
            List<Object> targetLastPk = lastPk;
            int found = 0;
            while (true) {
                List<Object> targetParams = new ArrayList<>();
                String targetSql = KeysetChunker.keyPageSql(targetDialect, targetSchema,
                        targetTable, targetPkColumns, targetLastPk, pageEnd, targetStrategy,
                        bound, pageSize, targetParams, pkTypeNames);
                List<List<Object>> targetKeys = readKeys(targetConn, targetDialect, targetSql,
                        targetParams, pkColumns.size(), targetType);
                if (targetKeys.isEmpty()) {
                    break;
                }
                for (List<Object> key : targetKeys) {
                    String normalized = normalizedKey(key);
                    if (present.add(normalized) && sourcePageKeys.contains(normalized)) {
                        found++;
                    }
                }
                if (found >= sourcePageKeys.size() || targetKeys.size() < pageSize) {
                    break;
                }
                targetLastPk = targetKeys.get(targetKeys.size() - 1);
            }
            for (List<Object> key : sourceKeys) {
                if (!present.contains(normalizedKey(key))) {
                    missingKeys.add(key);
                }
            }
            if (sourceKeys.size() < pageSize) {
                return;
            }
            lastPk = pageEnd;
        }
    }

    /** Reads a key projection, one {@code List} per row, in result-column order. */
    private List<List<Object>> readKeys(Connection conn, SqlDialect dialect, String sql,
                                        List<Object> params, int arity, DatabaseType type)
            throws SQLException {
        List<List<Object>> keys = new ArrayList<>();
        if (type == DatabaseType.IOTDB) {
            try (IotdbReadQuery query = IotdbReadQuery.execute(conn, sql, params,
                    properties.getQueryTimeoutSeconds());
                 ResultSet rs = query.resultSet()) {
                KeyColumnTypes meta = keyColumnTypes(rs, arity);
                while (rs.next()) {
                    List<Object> key = new ArrayList<>(arity);
                    for (int i = 1; i <= arity; i++) {
                        key.add(keyColumn(rs, i, meta, type));
                    }
                    keys.add(key);
                }
            }
            return keys;
        }
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            JdbcUtil.applyQueryTimeout(ps, properties.getQueryTimeoutSeconds());
            for (int i = 0; i < params.size(); i++) {
                JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), dialect);
            }
            try (ResultSet rs = ps.executeQuery()) {
                KeyColumnTypes meta = keyColumnTypes(rs, arity);
                while (rs.next()) {
                    List<Object> key = new ArrayList<>(arity);
                    for (int i = 1; i <= arity; i++) {
                        key.add(keyColumn(rs, i, meta, type));
                    }
                    keys.add(key);
                }
            }
        }
        return keys;
    }

    /**
     * One key tuple as a comparable string, so the source's and the target's copies of the
     * same key compare equal even when the two drivers hand back different Java classes for
     * it (an {@code Integer} 5 and a {@code Long} 5, a {@code BigDecimal} 5 and 5.00).
     *
     * <p>Both sides read the SAME catalog values through their own drivers, so only the
     * representation differs — never the value. Comparing the canonical form keeps a type
     * mismatch from turning every shared key into a false "missing" row.
     */
    static String normalizedKey(List<Object> key) {
        StringBuilder sb = new StringBuilder();
        for (Object value : key) {
            if (value == null) {
                sb.append("\u0000null");
            } else if (value instanceof Double d && !Double.isFinite(d)) {
                // NaN/Infinity are legal float/double values (and can be keys); BigDecimal
                // would throw NumberFormatException and turn a targeted repair into a
                // full-table reload every cycle.
                sb.append(d);
            } else if (value instanceof Float f && !Float.isFinite(f)) {
                sb.append(f);
            } else if (value instanceof Number) {
                sb.append(new BigDecimal(value.toString()).stripTrailingZeros().toPlainString());
            } else if (value instanceof Timestamp) {
                // Nanos matter: two keys can share a millisecond.
                Timestamp stamp = (Timestamp) value;
                sb.append(instantKey(stamp.toInstant(), stamp.getNanos()));
            } else if (value instanceof java.time.LocalDateTime) {
                // The same wall clock a Timestamp carries, so a LocalDateTime key from one
                // driver matches the Timestamp key from the other.
                Timestamp stamp = Timestamp.valueOf((java.time.LocalDateTime) value);
                sb.append(instantKey(stamp.toInstant(), stamp.getNanos()));
            } else if (value instanceof java.time.LocalDate) {
                Timestamp stamp = Timestamp.valueOf(
                        ((java.time.LocalDate) value).atStartOfDay());
                sb.append(instantKey(stamp.toInstant(), stamp.getNanos()));
            } else if (value instanceof java.time.LocalTime) {
                // java.sql.Time carries a wall clock the same way: as 1970-01-01 in the default
                // zone, which is what the java.util.Date branch below renders for it. Without
                // this branch LocalTime fell through to its toString and the two spellings of
                // one TIME key never matched.
                java.time.LocalTime time = (java.time.LocalTime) value;
                Instant instant = time.atDate(java.time.LocalDate.of(1970, 1, 1))
                        .atZone(java.time.ZoneId.systemDefault()).toInstant();
                sb.append(instantKey(instant, time.getNano()));
            } else if (value instanceof java.util.Date) {
                // java.sql.Date / java.sql.Time land here: they carry no sub-millisecond part.
                long millis = ((java.util.Date) value).getTime();
                sb.append(instantKey(Instant.ofEpochMilli(millis),
                        (int) Math.floorMod(millis, 1000L) * 1_000_000));
            } else if (value instanceof java.time.OffsetDateTime) {
                java.time.OffsetDateTime offset = (java.time.OffsetDateTime) value;
                sb.append(instantKey(offset.toInstant(), offset.getNano()));
            } else if (value instanceof java.time.ZonedDateTime) {
                java.time.ZonedDateTime zoned = (java.time.ZonedDateTime) value;
                sb.append(instantKey(zoned.toInstant(), zoned.getNano()));
            } else if (value instanceof java.time.Instant) {
                Instant instant = (Instant) value;
                sb.append(instantKey(instant, instant.getNano()));
            } else if (value instanceof byte[]) {
                sb.append(java.util.Arrays.toString((byte[]) value));
            } else if (value instanceof CharSequence) {
                // Same rule as keyPartOf: a fixed-width CHAR comes back blank-padded from
                // Oracle, DB2, SQL Server and H2 but trimmed from MySQL-family drivers, and
                // the same logical column may be CHAR on one side and VARCHAR on the other.
                // SQL treats CHAR trailing blanks as insignificant, so leaving the padding in
                // makes every row of such a column look missing or drifted across families.
                // The cost is that a VARCHAR value genuinely ending in spaces loses them
                // here too, which can only hide a target-side edit of that whitespace.
                String text = trimTrailingSpaces(value.toString());
                java.time.LocalDateTime wall = wallClockOf(text);
                if (wall != null) {
                    sb.append(instantKey(wall.atZone(java.time.ZoneId.systemDefault())
                            .toInstant(), wall.getNano()));
                } else {
                    sb.append(text);
                }
            } else {
                sb.append(value);
            }
            sb.append('\u0001');
        }
        return sb.toString();
    }

    /**
     * One instant as {@code epochSecond:nanosOfSecond}.
     *
     * <p>Every temporal branch of {@link #normalizedKey(List)} funnels through this, so two
     * drivers returning the same value as different {@code java.time} / {@code java.sql}
     * types still produce the same key. Nanos are kept separate from the millisecond part
     * because a {@link Timestamp} carries both and two keys can share a millisecond.
     */
    private static String instantKey(Instant instant, int nanos) {
        return instant.getEpochSecond() + ":" + nanos;
    }

    /**
     * DECIMAL_DIGITS of the target cursor column, or -1 when the driver will not say.
     *
     * <p>MySQL 家族把库名放在 JDBC 的 catalog 里、schema 恒为 null(与
     * TargetTableVerifier.readTargetColumns、MySQLMetadataReader.catalogFor 同一套对调)。
     * 把库名当 schema 传时 Connector/J 忽略它,catalog 为 null 又会跨库返回所有同名表的
     * 行——docker 实测 8.0.33:同时返回别的库里同名列的精度。用别的库的精度截断游标上下界,
     * 要么把真实缺口藏起来(截多了),要么让刚同步的行永远"缺失"(截少了),后者会每个审计
     * 周期清游标整表重载。先按目标族选对槽位,再退到另一种布局兜底。
     */
    private int targetCursorScale(Connection targetConn, Long projectId, String schema,
                                  String table, String column, boolean mysqlFamily,
                                  Long targetDbId) {
        // The connection id is part of the identity: repointing the project at another
        // instance changes the column scale, and a 10-minute stale answer would truncate
        // cursors at the wrong precision until the TTL expires.
        String key = projectId + "|" + (schema == null ? "" : schema) + "|"
                + table.toUpperCase(java.util.Locale.ROOT) + "|"
                + column.toUpperCase(java.util.Locale.ROOT) + "|" + targetDbId;
        long now = System.currentTimeMillis();
        CachedScale cached = cursorScales.get(key);
        if (cached != null && now - cached.at()
                < (cached.scale() >= 0 ? CURSOR_SCALE_TTL_MS : CURSOR_SCALE_FAILED_TTL_MS)) {
            return cached.scale();
        }
        int scale;
        try {
            DatabaseMetaData md = targetConn.getMetaData();
            scale = mysqlFamily
                    ? columnScale(md, schema, null, table, column)
                    : columnScale(md, null, schema, table, column);
            if (scale < 0) {
                scale = mysqlFamily
                        ? columnScale(md, null, schema, table, column)
                        : columnScale(md, schema, null, table, column);
            }
        } catch (SQLException e) {
            log.debug("Cannot read cursor column scale for {}.{}: {}", table, column, e.getMessage());
            scale = -1;
        }
        cursorScales.put(key, new CachedScale(scale, now));
        return scale;
    }

    private static Long targetDbId(SyncContext ctx) {
        return ctx.getProject() == null ? null : ctx.getProject().getTargetDbId();
    }

    private int columnScale(DatabaseMetaData md, String catalog, String schema,
                            String table, String column) throws SQLException {
        try (ResultSet rs = md.getColumns(catalog, schema, table, column)) {
            int scale = scaleOfRequestedColumn(rs, table, column);
            if (scale >= 0) {
                return scale;
            }
        }
        // Oracle and DB2 fold identifiers to upper case in their dictionaries.
        try (ResultSet rs = md.getColumns(
                catalog == null ? null : catalog.toUpperCase(java.util.Locale.ROOT),
                schema == null ? null : schema.toUpperCase(java.util.Locale.ROOT),
                table.toUpperCase(java.util.Locale.ROOT),
                column.toUpperCase(java.util.Locale.ROOT))) {
            return scaleOfRequestedColumn(rs, table, column);
        }
    }

    /**
     * DECIMAL_DIGITS of the first row for the column actually asked about, or -1 when the
     * answer set holds none.
     *
     * <p>Both name arguments are LIKE patterns in JDBC ({@code _} matches any character), so
     * asking for {@code T_1} also returns a sibling {@code TA1}'s columns — and the first row
     * is not guaranteed to be the requested table (H2 2.2.224 returns the sibling first).
     * Taking its precision for the bound would truncate a fractional cursor to the wrong
     * scale: too coarse hides a real deficit, too fine keeps the false one this truncation
     * exists to prevent. Only positively matching rows count.
     */
    private int scaleOfRequestedColumn(ResultSet rs, String table, String column)
            throws SQLException {
        while (rs.next()) {
            String reportedTable = rs.getString("TABLE_NAME");
            String reportedColumn = rs.getString("COLUMN_NAME");
            if (reportedTable == null || reportedColumn == null
                    || !reportedTable.equalsIgnoreCase(table)
                    || !reportedColumn.equalsIgnoreCase(column)) {
                continue;
            }
            return rs.getInt("DECIMAL_DIGITS");
        }
        return -1;
    }

    /** Drops precision below the given scale, so the bound compares like a stored value. */
    private Timestamp truncateToScale(Timestamp ts, int scale) {
        if (scale < 0 || scale >= 9) {
            return ts;
        }
        long remainder = Math.floorMod(ts.toInstant().getNano(), scaleUnit(scale));
        return remainder == 0 ? ts : Timestamp.from(ts.toInstant().minusNanos(remainder));
    }

    /** The wall-clock twin of {@link #truncateToScale(Timestamp, int)}. */
    private LocalDateTime truncateToScale(LocalDateTime wall, int scale) {
        if (scale < 0 || scale >= 9) {
            return wall;
        }
        long remainder = Math.floorMod(wall.getNano(), scaleUnit(scale));
        return remainder == 0 ? wall : wall.minusNanos(remainder);
    }

    private static long scaleUnit(int scale) {
        long unit = 1L;
        for (int i = 0; i < 9 - scale; i++) {
            unit *= 10L;
        }
        return unit;
    }

    private long countAtOrBelow(Connection conn, SqlDialect dialect, String qualifiedTable,
                                String quotedColumn, Object cursor, int jdbcType)
            throws SQLException {
        String sql = "SELECT COUNT(*) FROM " + qualifiedTable + " WHERE " + quotedColumn
                + " <= " + dialect.comparisonPlaceholder(jdbcType, cursor);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            JdbcUtil.applyQueryTimeout(ps, properties.getQueryTimeoutSeconds());
            JdbcRowMapper.bindParameter(ps, 1, cursor, dialect);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    /** Unit-test contexts carry no project; the table alone scopes the warning caches. */
    private static String projectScope(SyncContext ctx) {
        return ctx.getProject() == null ? "-" : String.valueOf(ctx.projectId());
    }

    /**
     * Tells the operator once per table when the cursor column has no leading index.
     *
     * <p>The cursor column is the one column every incremental read touches: the window
     * {@code SELECT}, the {@code MAX} watermark and the audit {@code COUNT(*)} all bound
     * themselves by it. With an index each is a key-range lookup; without one each is a full
     * scan, so the statement budget eventually runs out — which on MySQL also retires the
     * pooled connection. Saying so while the table is still small is the point: the warning
     * arrives before the first timeout, not after.
     *
     * <p>Each table is looked at once per run ({@code sync.max-unindexed-scan-rows} decides
     * what "large" means; 0 turns the advice off with the guard). Indexes created later are
     * not re-checked — the advice has already been given.
     */
    private void adviseCursorIndexOnce(Connection conn, TableMeta table,
                                       CursorStrategy strategy, SyncContext ctx) {
        String column = strategy.getColumn();
        long ceiling = properties.getMaxUnindexedScanRows();
        if (column == null || strategy.isPseudoColumn() || ceiling <= 0) {
            return;
        }
        // Hand-built contexts (unit tests) carry no project; the table alone scopes the check.
        String owner = ctx.getProject() == null ? "-" : String.valueOf(ctx.projectId());
        if (!cursorIndexChecked.add(owner + ":" + table.getName() + ":" + column)) {
            return;
        }
        Long rows = rowEstimate(conn, table, ctx);
        if (rows != null && rows <= ceiling) {
            return;
        }
        if (!Boolean.FALSE.equals(cursorColumnIsIndexed(conn, table, column, ctx))) {
            return;
        }
        log.warn("Table {} reads by cursor column {}, which has no index at the source: every"
                        + " incremental read scans the whole table (about {} row(s)) instead of a"
                        + " key range, and a large enough read reaches the statement timeout."
                        + " Add an index on {} at the source, or use a column that leads the"
                        + " primary key.",
                table.getName(), column, rows == null ? "an unknown number of" : rows, column);
    }

    /**
     * Whether a bookkeeping {@code COUNT(*)} should be left out this cycle.
     *
     * <p>Both such statements (the NULL-cursor probe and the row-count audit) are only cheap
     * when an index leads with the cursor column. Over a large unindexed table each is a full
     * scan, every cycle, to produce a warning or a number nobody can act on sooner — and on
     * MySQL Connector/J its timeout also makes HikariCP retire the connection the rest of the
     * cycle then fails on. The answer is therefore "skip" only when the column is known to be
     * unindexed <em>and</em> the table is known to be above {@code
     * sync.max-unindexed-scan-rows}: an unknown answer on either dimension keeps the old
     * behavior, because a skipped audit on a table that needed one loses drift detection.
     */
    boolean bookkeepingCountWouldScan(Connection conn, TableMeta table,
                                              CursorStrategy strategy, SyncContext ctx,
                                              String what) {
        long ceiling = properties.getMaxUnindexedScanRows();
        if (ceiling <= 0 || strategy.getColumn() == null) {
            return false;
        }
        // Size first: the ordinary small table answers from metadata the engine already holds
        // and never pays for the index dictionary round trip.
        Long rows = rowEstimate(conn, table, ctx);
        if (rows == null || rows <= ceiling) {
            return false;
        }
        if (!Boolean.FALSE.equals(cursorColumnIsIndexed(conn, table, strategy.getColumn(), ctx))) {
            return false;
        }
        String key = projectScope(ctx) + ':' + what + ':' + table.getName();
        if (guardedScanNotices.add(key)) {
            log.info("Skipping the {} for {}: cursor column {} has no leading index and the table"
                            + " holds about {} row(s), above sync.max-unindexed-scan-rows ({})."
                            + " The COUNT(*) would scan the whole table; the data sync is"
                            + " unaffected.",
                    what, table.getName(), strategy.getColumn(), rows, ceiling);
        } else {
            log.debug("Still skipping the {} for {} (unindexed cursor column, ~{} rows)",
                    what, table.getName(), rows);
        }
        return true;
    }

    /**
     * Whether the cursor column leads any index of the source table; {@code null} when the
     * dictionary could not answer (which the caller must not read as "unindexed").
     */
    private Boolean cursorColumnIsIndexed(Connection conn, TableMeta table, String column,
                                          SyncContext ctx) {
        String key = projectScope(ctx) + ':' + table.getName() + ':' + column;
        long now = System.currentTimeMillis();
        CursorIndexVerdict cached = cursorIndexVerdicts.get(key);
        if (cached != null && now - cached.checkedAt() < CURSOR_INDEX_VERDICT_TTL_MS) {
            return cached.indexed();
        }
        Boolean verdict = com.qqmu.jync.service.metadata.CursorIndexProbe.columnLeadsIndex(conn,
                ctx.resolveSourceFamily(), ctx.getSourceSchema(), table.getName(), column);
        if (verdict != null) {
            cursorIndexVerdicts.put(key, new CursorIndexVerdict(verdict, now));
        }
        return verdict;
    }

    /**
     * Target-side counterpart of {@link #bookkeepingCountWouldScan}: the target cursor column
     * may lack a leading index even when the source one has it, and the audit's second
     * COUNT(*) would otherwise full-scan the target table on every audit interval.
     */
    private boolean targetCountWouldScan(Connection targetConn, SyncContext ctx,
                                         TableMeta table, CursorStrategy strategy,
                                         String targetTable) {
        long ceiling = properties.getMaxUnindexedScanRows();
        if (ceiling <= 0 || strategy.getColumn() == null || table == null
                || targetTable == null) {
            return false;
        }
        Long rows = table.getApproximateRowCount();
        if (rows == null || rows <= ceiling) {
            return false;
        }
        String targetColumn = ctx.getConfig() == null
                ? strategy.getColumn()
                : ctx.getConfig().targetColumnName(strategy.getColumn());
        if (!Boolean.FALSE.equals(targetCursorColumnIsIndexed(targetConn, ctx, targetTable,
                targetColumn))) {
            return false;
        }
        String key = projectScope(ctx) + ":target-row-count-audit:" + targetTable;
        if (guardedScanNotices.add(key)) {
            log.info("Skipping the row-count audit for {}: target cursor column {} has no"
                            + " leading index and the table holds about {} row(s), above"
                            + " sync.max-unindexed-scan-rows ({}). The data sync is unaffected.",
                    table.getName(), targetColumn, rows, ceiling);
        }
        return true;
    }

    private Boolean targetCursorColumnIsIndexed(Connection targetConn, SyncContext ctx,
                                                String targetTable, String targetColumn) {
        String key = projectScope(ctx) + ":target:" + ctx.getTargetSchema() + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT) + "|" + targetColumn;
        long now = System.currentTimeMillis();
        CursorIndexVerdict cached = targetCursorIndexVerdicts.get(key);
        if (cached != null && now - cached.checkedAt() < CURSOR_INDEX_VERDICT_TTL_MS) {
            return cached.indexed();
        }
        Boolean verdict = com.qqmu.jync.service.metadata.CursorIndexProbe.columnLeadsIndex(
                targetConn, ctx.resolveTargetFamily(), ctx.getTargetSchema(), targetTable,
                targetColumn);
        if (verdict != null) {
            targetCursorIndexVerdicts.put(key, new CursorIndexVerdict(verdict, now));
        }
        return verdict;
    }

    /** The table's row estimate, fetching one only when the metadata does not carry it. */
    Long rowEstimate(Connection conn, TableMeta table, SyncContext ctx) {
        if (table.getApproximateRowCount() != null) {
            return table.getApproximateRowCount();
        }
        com.qqmu.jync.service.metadata.MetadataReader reader = ctx.getSourceReader();
        if (reader == null) {
            return null;
        }
        try {
            return reader.estimateRowCount(conn, ctx.getSourceSchema(), table.getName());
        } catch (SQLException | RuntimeException e) {
            log.debug("Cannot estimate the row count of {}: {}", table.getName(), e.getMessage());
            return null;
        }
    }

    static boolean isAfter(Object candidate, Object reference) {
        if (candidate == null) {
            return false;
        }
        if (reference == null) {
            return true;
        }
        // The temporal sentinels (-infinity, MySQL's zero date) are stored as their literal
        // text, which the typed comparisons below cannot order. They are the smallest
        // possible value: a candidate sentinel is never "after" anything, and every finite
        // value is after a sentinel reference. Without this, MAX regressing to a sentinel
        // (the maximum row deleted or set to -infinity) looked "after" the finite watermark
        // and the cursor was moved backwards, re-delivering the table.
        boolean candidateSentinel = isMinimumSentinel(candidate);
        boolean referenceSentinel = isMinimumSentinel(reference);
        if (candidateSentinel || referenceSentinel) {
            return !candidateSentinel && referenceSentinel;
        }
        if (candidate instanceof Timestamp && reference instanceof Timestamp) {
            return ((Timestamp) candidate).after((Timestamp) reference);
        }
        // A wall clock (new cursors on zone-less columns) against another wall clock, or
        // against an instant stored by an older version: compare on the same timeline the
        // zone rules would put them on, which is what Timestamp.valueOf does.
        if (candidate instanceof LocalDateTime wall) {
            LocalDateTime other = reference instanceof LocalDateTime otherWall
                    ? otherWall
                    : null;
            if (other != null) {
                return wall.isAfter(other);
            }
            if (reference instanceof Timestamp) {
                return Timestamp.valueOf(wall).after((Timestamp) reference);
            }
        }
        if (candidate instanceof Timestamp && reference instanceof LocalDateTime wall) {
            return ((Timestamp) candidate).after(Timestamp.valueOf(wall));
        }
        if (candidate instanceof java.sql.Date && reference instanceof java.sql.Date) {
            return ((java.sql.Date) candidate).toLocalDate()
                    .isAfter(((java.sql.Date) reference).toLocalDate());
        }
        if (candidate instanceof java.sql.Time && reference instanceof java.sql.Time) {
            return ((java.sql.Time) candidate).after((java.sql.Time) reference);
        }
        if (candidate instanceof Number && reference instanceof Number) {
            return new BigDecimal(candidate.toString())
                    .compareTo(new BigDecimal(reference.toString())) > 0;
        }
        // SQL Server rowversion/timestamp cursors are byte[]. Arrays.equals on two
        // references is identity, so the old fallback reported every poll as "moved" and a
        // regressed MAX as "after" — rewinding the cursor and re-delivering rows.
        if (candidate instanceof byte[] a && reference instanceof byte[] b) {
            return java.util.Arrays.compareUnsigned(a, b) > 0;
        }
        return !candidate.equals(reference);
    }

    /** A temporal cursor literal that sorts below every finite value of its column. */
    private static boolean cursorMayBeNull(TableMeta table, CursorStrategy strategy) {
        if (strategy == null || strategy.getColumn() == null) {
            return true;
        }
        return table.column(strategy.getColumn())
                .map(ColumnMeta::isNullable)
                // Unknown/nullability is absent: stay conservative and keep the OR.
                .orElse(true);
    }

    private static boolean isMinimumSentinel(Object value) {
        if (!(value instanceof String literal)) {
            return false;
        }
        String trimmed = literal.trim();
        return "-infinity".equalsIgnoreCase(trimmed)
                || JdbcRowMapper.isZeroDateLiteral(trimmed);
    }

    /** Result of one retryable full-load chunk: rows plus the last key it consumed. */
    private record ChunkCopy(WriteStats stats, PkCursor sink) {
    }

    /**
     * Copies one initial-load chunk, retrying only connection-level failures on fresh
     * connections. A timeout or a mapping/dialect error is not retried: the former would
     * reproduce the same oversized chunk, the latter is deterministic. The checkpoint is
     * written by the caller only after this returns, so a retried chunk cannot skip rows.
     */
    /** Source PK scope of the current full-load page, mapped to target PK columns for a
     * direct empty-target boundary lookup. Lower is exclusive, upper inclusive. */
    private record PageKeyScope(List<Object> lowerExclusive, List<Object> upperInclusive) {
    }

    private ChunkCopy copyFullLoadChunk(Connection sourceConn, Connection targetConn,
                                        String sql, List<Object> params, TableMeta table,
                                        String targetTable, SyncContext ctx, List<String> pkColumns,
                                        boolean insertFirst) throws SQLException {
        return copyFullLoadChunk(sourceConn, targetConn, sql, params, table, targetTable, ctx,
                pkColumns, insertFirst, null, null);
    }

    private ChunkCopy copyFullLoadChunk(Connection sourceConn, Connection targetConn,
                                        String sql, List<Object> params, TableMeta table,
                                        String targetTable, SyncContext ctx, List<String> pkColumns,
                                        boolean insertFirst, String sourceSnapshotId)
            throws SQLException {
        return copyFullLoadChunk(sourceConn, targetConn, sql, params, table, targetTable, ctx,
                pkColumns, insertFirst, sourceSnapshotId, null);
    }

    private ChunkCopy copyFullLoadChunk(Connection sourceConn, Connection targetConn,
                                        String sql, List<Object> params, TableMeta table,
                                        String targetTable, SyncContext ctx, List<String> pkColumns,
                                        boolean insertFirst, String sourceSnapshotId,
                                        PageKeyScope pageScope)
            throws SQLException {
        boolean keyless = pkColumns == null || pkColumns.isEmpty();
        // A keyless single-statement load has no checkpoint: one retry is worth a transient
        // source/proxy reset, but three full scans of a huge table are not.
        int maxAttempts = keyless ? 2 : 3;
        Throwable previousFailure = null;
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            PkCursor sink = keyless ? null : new PkCursor();
            Connection src = sourceConn;
            Connection tgt = targetConn;
            boolean borrowed = false;
            boolean constraintsToggled = false;
            try {
                if (attempt > 0) {
                    // The failed attempt may have left an open transaction on the caller's
                    // target connection. Roll it back before a fresh connection tries to
                    // insert the same key range; otherwise it waits on the old locks.
                    rollbackQuietly(sourceConn);
                    rollbackQuietly(targetConn);
                }
                if (attempt > 0 || src == null || tgt == null) {
                    if (ctx.getConnectionProvider() == null) {
                        throw new SQLException("no connection provider available for a retry");
                    }
                    src = ctx.getConnectionProvider().openWaiting(ctx.getSourceConfig());
                    borrowed = true;
                    tgt = ctx.getConnectionProvider().openWaiting(ctx.getTargetConfig());
                }
                if (attempt > 0 && keyless && targetHasRows(tgt, ctx, targetTable)) {
                    // A keyless load has no key for an upsert. If the failed attempt (or the
                    // driver's close/commit path) already committed rows, replaying the whole
                    // SELECT as plain INSERTs would duplicate the table. Refuse the retry and
                    // surface the original failure instead.
                    throw new SQLException("Keyless full-load retry refused: target "
                            + targetTable + " already contains rows after a failed attempt;"
                            + " reset the target before retrying", previousFailure);
                }
                if (sourceSnapshotId != null) {
                    importSourceSnapshot(src, sourceSnapshotId);
                }
                // Session-scoped FK toggle for a parallel worker's own connection. The
                // cycle-wide connection is toggled by SyncEngine, but a worker borrows a
                // different one, where that SET never applied. Restored in finally so the
                // connection does not return to the pool with checks off.
                if (borrowed) {
                    constraintsToggled = disableWorkerConstraints(tgt, ctx, targetTable);
                }
                // A failed attempt may have committed some batches. The retry must therefore
                // be idempotent even when the first attempt used INSERT-only on an empty
                // table; only the first attempt keeps that shortcut.
                WriteStats stats = copyRows(src, tgt, sql, params, table, targetTable, ctx,
                        pkColumns, sink, fullLoadBatchSize(ctx, targetTable),
                        fullLoadFetchSize(ctx, table, src),
                        insertFirst && attempt == 0, false, true, true, pageScope);
                return new ChunkCopy(stats, sink);
            } catch (SQLException e) {
                quarantineIfUnusable(borrowed ? null : src);
                halveBatchOnPacketTooLarge(table, targetTable, ctx, e);
                if (attempt + 1 >= maxAttempts || !isRetryableCopyFailure(e)) {
                    throw e;
                }
                previousFailure = e;
                log.warn("Full-load chunk of {} failed on attempt {} ({}); retrying on fresh"
                                + " connections", table.getName(), attempt + 1, e.getMessage());
            } catch (RuntimeException e) {
                quarantineIfUnusable(borrowed ? null : src);
                halveBatchOnPacketTooLarge(table, targetTable, ctx, e);
                if (attempt + 1 >= maxAttempts || !isRetryableCopyFailure(e)) {
                    throw e;
                }
                previousFailure = e;
                log.warn("Full-load chunk of {} failed on attempt {} ({}); retrying on fresh"
                                + " connections", table.getName(), attempt + 1, e.getMessage());
            } finally {
                if (constraintsToggled) {
                    restoreWorkerConstraints(tgt, ctx, targetTable);
                }
                if (borrowed) {
                    closeQuietly(src);
                    closeQuietly(tgt);
                }
            }
        }
        throw new SQLException("Full-load chunk failed after " + maxAttempts + " attempts");
    }

    /**
     * A repeatable-read snapshot exported by the coordinator and imported by every
     * physical-range worker. One snapshot means an UPDATE that relocates a row from an
     * unscanned block into a block another worker already passed cannot disappear between
     * the workers' separate statements: every worker sees the same pre-update version in its
     * original block (and the final state belongs to the next incremental window / CDC
     * replay). Closing always ends the coordinator's read transaction.
     */
    private record SourceSnapshot(Connection coordinator, boolean opened, String id)
            implements AutoCloseable {
        @Override
        public void close() {
            try {
                if (opened) {
                    coordinator.rollback();
                }
            } catch (SQLException | RuntimeException e) {
                log.debug("Could not roll back the parallel full-load source snapshot: {}",
                        e.toString());
            }
            if (opened) {
                try {
                    coordinator.setAutoCommit(true);
                } catch (SQLException | RuntimeException e) {
                    log.debug("Could not restore source autocommit after the parallel"
                            + " snapshot: {}", e.toString());
                }
            }
        }
    }

    /**
     * Exports the coordinator's snapshot. Returns null when the connection is already inside
     * a caller-owned transaction or the server cannot export one; the caller then falls back
     * to the single sequential scan instead of running unsynchronised physical workers.
     */
    private SourceSnapshot beginSourceSnapshot(Connection sourceConn, SyncContext ctx) {
        if (sourceConn == null || ctx == null || !pgFamilySource(ctx)) {
            return null;
        }
        boolean opened = false;
        try {
            if (!sourceConn.getAutoCommit()) {
                return null;                // caller-owned transaction; do not alter it
            }
            sourceConn.setAutoCommit(false);
            opened = true;
            String snapshotId = null;
            try (Statement st = sourceConn.createStatement()) {
                st.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY");
                try (ResultSet rs = st.executeQuery("SELECT pg_export_snapshot()")) {
                    if (rs.next()) {
                        snapshotId = rs.getString(1);
                    }
                }
            }
            if (snapshotId == null || snapshotId.isBlank()) {
                rollbackQuietly(sourceConn);
                try {
                    sourceConn.setAutoCommit(true);
                } catch (SQLException ignored) {
                    // Best effort; the connection will be discarded by the cycle.
                }
                return null;
            }
            return new SourceSnapshot(sourceConn, true, snapshotId);
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not export a repeatable-read source snapshot for parallel physical"
                    + " load; falling back to one sequential scan: {}", e.toString());
            if (opened) {
                rollbackQuietly(sourceConn);
                try {
                    sourceConn.setAutoCommit(true);
                } catch (SQLException ignored) {
                    // Best effort.
                }
            }
            return null;
        }
    }

    private void importSourceSnapshot(Connection sourceConn, String snapshotId)
            throws SQLException {
        if (sourceConn.getAutoCommit()) {
            sourceConn.setAutoCommit(false);
        }
        try (Statement st = sourceConn.createStatement()) {
            st.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY");
            st.execute("SET TRANSACTION SNAPSHOT '"
                    + snapshotId.replace("'", "''") + "'");
        } catch (SQLException e) {
            throw new SQLException("Could not import the parallel full-load source snapshot: "
                    + e.getMessage(), e);
        }
    }

    /**
     * Disables FK checks on a borrowed parallel-worker connection. Only MySQL's toggle is
     * session-scoped and cheap; SQL Server's is persistent DDL and stays on the cycle
     * connection path only.
     */
    static boolean disableWorkerConstraints(Connection target, SyncContext ctx,
                                             String targetTable) {
        if (ctx.getConfig() == null || !ctx.getConfig().isDisableTargetConstraints()
                || ctx.resolveTargetFamily() != DatabaseType.DialectFamily.MYSQL
                || !ctx.getTargetDialect().supportsConstraintToggle()) {
            return false;
        }
        try (java.sql.Statement st = target.createStatement()) {
            st.execute(ctx.getTargetDialect().getDisableConstraintsSql(
                    ctx.getTargetSchema(), List.of(targetTable)));
            return true;
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not disable target constraints for the full-load worker of {}:"
                    + " {}", targetTable, e.getMessage());
            return false;
        }
    }

    /** Best-effort restore before the worker connection returns to the pool. */
    static void restoreWorkerConstraints(Connection target, SyncContext ctx,
                                          String targetTable) {
        try {
            if (target.isClosed()) {
                // The pool already evicted this handle during the failure; it cannot be
                // recycled with FOREIGN_KEY_CHECKS=0, and logging an abort here only buries
                // the real connection-loss error above.
                log.debug("Worker connection for {} is already closed; constraints need no"
                        + " restore", targetTable);
                return;
            }
        } catch (SQLException | RuntimeException ignored) {
            // Fall through to the restore attempt and its error handling.
        }
        try (java.sql.Statement st = target.createStatement()) {
            st.execute(ctx.getTargetDialect().getEnableConstraintsSql(
                    ctx.getTargetSchema(), List.of(targetTable)));
        } catch (SQLException | RuntimeException e) {
            if (isConnectionLoss(e)) {
                log.debug("Could not restore target constraints on the closed worker"
                        + " connection for {}: {}", targetTable, e.getMessage());
                return;
            }
            // Returning this connection to the pool with FOREIGN_KEY_CHECKS=0 would disable
            // checks for an unrelated later borrower. Abort the physical connection so the
            // pool discards it instead.
            log.warn("Could not restore target constraints on the full-load worker connection"
                    + " for {}; aborting it: {}", targetTable, e.getMessage());
            try {
                target.abort(Runnable::run);
            } catch (SQLException | RuntimeException abort) {
                log.debug("Aborting the worker connection failed: {}", abort.toString());
            }
        }
    }

    /**
     * Whether a keyless target already holds rows. A keyless load cannot upsert, so a retry
     * is only safe when the failed attempt left the target empty. An unreadable target is
     * treated as non-empty: refusing the retry is safer than silently duplicating data.
     */
    private boolean targetHasRows(Connection target, SyncContext ctx, String targetTable) {
        String sql = "SELECT 1 FROM "
                + ctx.getTargetDialect().qualify(ctx.getTargetSchema(), targetTable);
        try (Statement st = target.createStatement()) {
            st.setMaxRows(1);
            try (ResultSet rows = st.executeQuery(sql)) {
                return rows.next();
            }
        } catch (SQLException | RuntimeException e) {
            log.warn("Cannot prove that keyless target {} is empty before a full-load retry;"
                    + " refusing the retry: {}", targetTable, e.getMessage());
            return true;
        }
    }

    /**
     * A broken/retired pooled connection is transient; a timeout or a deterministic SQL
     * error is not. The MySQL driver can also surface the post-cancel state as the unchecked
     * {@code NativeSession.getCancelTimer()} NPE instead of a SQLException.
     */
    /**
     * A streaming read that died mid-row can leave the driver's session state stuck on the
     * shared cycle connection: the next table's first statement then fails with "Streaming
     * result set ... still active" and one dead socket poisons every remaining table of the
     * cycle. Probe the connection after such a failure; an unusable one is closed so the
     * cycle converges to a clean retry instead of cascading.
     */
    static void quarantineIfUnusable(Connection conn) {
        if (conn == null) {
            return;
        }
        try {
            if (!conn.isClosed() && conn.isValid(2)) {
                // IoTDB's Connection.isValid only reads the client-side closed flag and
                // reports a dead server as healthy. Run the real round-trip probe the
                // connection tests use, so a poisoned IoTDB connection is still closed.
                DatabaseMetaData meta = conn.getMetaData();
                String url = meta == null ? null : meta.getURL();
                if (url != null && url.regionMatches(true, 0, "jdbc:iotdb:", 0, 11)) {
                    IotdbJdbcSupport.validateConnection(conn, 2);
                }
                return;
            }
        } catch (SQLException | RuntimeException probeFailed) {
            // The probe itself failing (streaming still active, socket half-dead) is the
            // verdict: this connection must not serve the next table.
        }
        try {
            conn.close();
        } catch (SQLException closeFailed) {
            // Already gone; nothing else to do.
        }
    }

    /**
     * MySQL error 1153 ({@code max_allowed_packet}) arrives with SQLState 08S01, so the
     * transport retry would replay the same oversized batch three times. Halve this table's
     * full-load batch first; the retry then fits, and the reduction is cached for the table.
     */
    private void halveBatchOnPacketTooLarge(TableMeta table, String targetTable,
                                            SyncContext ctx, Throwable failure) {
        if (!isPacketTooLarge(failure)) {
            return;
        }
        int current = fullLoadBatchSize(ctx, targetTable);
        int reduced = Math.max(1, current / 2);
        if (reduced < current) {
            packetCappedBatch.put(packetKey(ctx, targetTable), reduced);
            log.warn("Full-load batch for {} hit MySQL max_allowed_packet; reducing it from"
                    + " {} to {} row(s) for the retry", table.getName(), current, reduced);
        }
    }

    public static boolean isPacketTooLarge(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof SQLException sql) {
                for (SQLException link = sql; link != null;
                     link = link.getNextException() == link ? null : link.getNextException()) {
                    if (link.getErrorCode() == 1153) {
                        return true;
                    }
                    String linkMessage = link.getMessage();
                    if (linkMessage != null) {
                        String lowerLink = linkMessage.toLowerCase(java.util.Locale.ROOT);
                        if (lowerLink.contains("packet bigger than")
                                || lowerLink.contains("max_allowed_packet")
                                || lowerLink.contains("packet for query is too large")) {
                            return true;
                        }
                    }
                }
            }
            String message = t.getMessage();
            if (message != null) {
                String lower = message.toLowerCase(java.util.Locale.ROOT);
                if (lower.contains("packet bigger than")
                        || lower.contains("max_allowed_packet")
                        || lower.contains("packet for query is too large")) {
                    return true;
                }
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return false;
    }

    static boolean isRetryableCopyFailure(Throwable failure) {
        if (failure instanceof StagingFallbackException) {
            // The chunk retry re-reads the page; the broken table latch makes it take the
            // batched path, which is the whole point of the fallback.
            return true;
        }
        if (failure instanceof StopRequestedException
                || failure instanceof LockLostException
                || failure instanceof PoolContentionException) {
            return false;
        }
        Throwable current = failure;
        for (int depth = 0; current != null && depth < 8; depth++) {
            String wording = current.getMessage() == null
                    ? "" : current.getMessage().toLowerCase(java.util.Locale.ROOT);
            if (wording.contains("streaming result set")) {
                // The poisoned connection is quarantined or closed by the chunk retry; a
                // fresh pair streams cleanly, so this is a retryable transport wound.
                return true;
            }
            if (current instanceof SQLException sql) {
                String state = sql.getSQLState();
                if (state != null && (state.startsWith("08")
                        || "40001".equals(state)      // serialization failure / deadlock
                        || "40P01".equals(state))) {  // PostgreSQL deadlock_detected
                    return true;
                }
                // Vendor deadlock / lock-wait-timeout codes (MySQL 1213/1205,
                // SQL Server 1205, Oracle ORA-00060/00054).
                int code = sql.getErrorCode();
                if (code == 1213 || code == 1205 || code == 60 || code == 54) {
                    return true;
                }
            }
            String message = current.getMessage();
            if (message != null) {
                String lower = message.toLowerCase(java.util.Locale.ROOT);
                if (lower.contains("connection is closed")
                        || lower.contains("connection is broken")
                        || lower.contains("connection has been closed")
                        || lower.contains("can not read response from server")
                        || lower.contains("before connection was unexpectedly lost")
                        || lower.contains("error retrieving record")
                        || lower.contains("getcanceltimer")
                        || lower.contains("this.session\" is null")) {
                    return true;
                }
            }
            current = current.getCause();
        }
        return false;
    }

    /** Transport/closed-handle failure (as opposed to a deterministic SQL refusal). */
    private static boolean isConnectionLoss(Throwable failure) {
        Throwable current = failure;
        for (int depth = 0; current != null && depth < 8; depth++) {
            if (current instanceof SQLException sql) {
                String state = sql.getSQLState();
                if (state != null && state.startsWith("08")) {
                    return true;
                }
            }
            String message = current.getMessage();
            if (message != null) {
                String lower = message.toLowerCase(java.util.Locale.ROOT);
                if (com.qqmu.jync.util.DatabaseConnectionErrors.matches(message)
                        || lower.contains("connection is broken")
                        || lower.contains("connection has been closed")
                        || lower.contains("can not read response from server")
                        || lower.contains("before connection was unexpectedly lost")
                        || lower.contains("getcanceltimer")
                        || lower.contains("this.session\" is null")) {
                    return true;
                }
            }
            current = current.getCause();
        }
        return false;
    }

    private static void rollbackQuietly(Connection connection) {
        if (connection == null) {
            return;
        }
        try {
            if (!connection.getAutoCommit()) {
                connection.rollback();
            }
        } catch (SQLException | RuntimeException ignored) {
            // The connection is already broken; the retry borrows a fresh one.
        }
    }

    private static void closeQuietly(Connection connection) {
        if (connection == null) {
            return;
        }
        try {
            connection.close();
        } catch (SQLException | RuntimeException ignored) {
            // The pool may already have evicted it after the failure.
        }
    }

    /**
     * Streams rows from the source query and upserts them into the target in batches.
     *
     * <p>Each batch is committed separately so a large table does not hold one enormous
     * transaction open, and so progress survives a mid-table failure. Partial progress is
     * safe precisely because the writes are idempotent and the cursor is not advanced until
     * the whole window succeeds.
     */
    private WriteStats copyRows(Connection sourceConn, Connection targetConn, String selectSql,
                                List<Object> params, TableMeta table, String targetTable,
                                SyncContext ctx) throws SQLException {
        return copyRows(sourceConn, targetConn, selectSql, params, table, targetTable, ctx,
                null, null);
    }

    /**
     * @param pkTrack primary-key column names to observe per row, or null to not track
     * @param sink    receives the key values of the last row read; the chunked full load
     *                persists them as its resume boundary
     */
    private WriteStats copyRows(Connection sourceConn, Connection targetConn, String selectSql,
                                List<Object> params, TableMeta table, String targetTable,
                                SyncContext ctx, List<String> pkTrack, PkCursor sink)
            throws SQLException {
        // Incremental windows and CDC replay keep the shared, conservative budget.
        return copyRows(sourceConn, targetConn, selectSql, params, table, targetTable, ctx,
                pkTrack, sink, ctx.getBatchSize(), properties.getFetchSize());
    }

    /** Rows per batch the full load should commit with; hand-built contexts fall back. */
    private int fullLoadBatchSize(SyncContext ctx) {
        return ctx.getFullLoadBatchSize() > 0 ? ctx.getFullLoadBatchSize() : ctx.getBatchSize();
    }

    /** Batch size for a table load, honoring a packet-too-large reduction for that table. */
    private int fullLoadBatchSize(SyncContext ctx, String targetTable) {
        int configured = fullLoadBatchSize(ctx);
        Integer cap = packetCappedBatch.get(packetKey(ctx, targetTable));
        return cap == null ? configured : Math.min(configured, Math.max(1, cap));
    }

    private static String packetKey(SyncContext ctx, String targetTable) {
        return cacheProjectId(ctx) + "|" + targetTable.toUpperCase(java.util.Locale.ROOT);
    }

    /** Fetch size the full-load cursor should use; hand-built contexts fall back. */
    private int fullLoadFetchSize(SyncContext ctx) {
        return ctx.getFullLoadFetchSize() > 0
                ? ctx.getFullLoadFetchSize() : properties.getFetchSize();
    }

    /**
     * Adaptive full-load fetch size: a column with wide LOB/text values must not multiply by
     * the default 2,000-row fetch into a multi-hundred-megabyte driver buffer. Narrow rows
     * keep the configured value unchanged.
     */
    int fullLoadFetchSize(SyncContext ctx, TableMeta table, Connection sourceConn) {
        return adaptiveFetchSize(fullLoadFetchSize(ctx), table, sourceConn, ctx);
    }

    /**
     * Caps a configured fetch size by the estimated row width so a wide row / LOB does not
     * turn a streamed read into a multi-hundred-megabyte driver buffer. Shared by full-load
     * and incremental windows; an ordinary narrow table keeps the configured value.
     */
    int adaptiveFetchSize(int configured, TableMeta table, Connection sourceConn,
                          SyncContext ctx) {
        if (table == null || configured <= 1) {
            return configured;
        }
        long rowBytes = sourceConn == null ? -1L : actualRowBytes(table, sourceConn, ctx);
        if (rowBytes <= 0) {
            rowBytes = estimatedRowBytes(table);
        }
        if (rowBytes <= 0) {
            return configured;
        }
        long byBytes = FETCH_BUFFER_TARGET_BYTES / rowBytes;
        if (byBytes >= configured) {
            return configured;
        }
        return (int) Math.max(1L, byBytes);
    }

    /**
     * Rows per chunk for this table. The configured value is a ceiling; a table whose
     * declared row width is large (many VARCHARs, LOBs) is reduced so one upstream stream
     * does not run for tens of minutes. This is deliberately a catalog/type-based estimate:
     * asking every product for actual table bytes would add one metadata query per table to
     * the very first load, while column widths are already in the metadata snapshot.
     */
    int chunkSizeFor(TableMeta table) {
        return chunkSizeFor(estimatedRowBytes(table));
    }

    /**
     * Uses the source's schema-wide table statistics when available: actual bytes / rows is
     * far more reliable than declared column widths for deciding whether 100k rows is a
     * 10MB chunk or a 10GB one. One statistics query is cached per project/schema for five
     * minutes, so a 700-table first load does not run 700 catalog queries.
     */
    private int chunkSizeFor(TableMeta table, Connection sourceConn, SyncContext ctx) {
        if (!properties.isAdaptiveChunkSize() || properties.getChunkSize() <= 0) {
            return properties.getChunkSize();
        }
        long rowBytes = actualRowBytes(table, sourceConn, ctx);
        return chunkSizeFor(rowBytes > 0 ? rowBytes : estimatedRowBytes(table));
    }

    private int chunkSizeFor(long rowBytes) {
        int configured = properties.getChunkSize();
        if (configured <= 0 || !properties.isAdaptiveChunkSize() || rowBytes <= 0) {
            return configured;
        }
        long target = properties.getChunkTargetBytes();
        if (target <= 0) {
            return configured;
        }
        long bySize = target / rowBytes;
        if (bySize >= configured) {
            return configured;
        }
        int floor = Math.min(configured, Math.max(1, properties.getMinAdaptiveChunkSize()));
        return (int) Math.max(floor, bySize);
    }

    /**
     * Same-instance server-side pages are single SQL statements that hold target locks and
     * cannot observe cancellation/lease checks until they return. Cap their row and estimated
     * byte size separately from the general adaptive floor, which is allowed to go down to 1.
     */
    int serverSideChunkSize(int chunkSize, long rowBytes) {
        if (chunkSize <= 0) {
            return chunkSize;
        }
        int capped = chunkSize;
        int maxRows = properties.getSameInstanceChunkMaxRows();
        if (maxRows > 0) {
            capped = Math.min(capped, maxRows);
        }
        long targetBytes = properties.getSameInstanceChunkTargetBytes();
        if (targetBytes > 0 && rowBytes > 0) {
            long byBytes = Math.max(1L, targetBytes / rowBytes);
            capped = (int) Math.min(capped, Math.min(Integer.MAX_VALUE, byBytes));
        }
        return Math.max(1, capped);
    }

    private boolean sameInstancePageCapApplies(TableMeta table, String targetTable,
                                               SyncContext ctx) {
        return ctx != null && table != null
                && ctx.getConfig() != null
                && ctx.effectiveSourceType() == ctx.effectiveTargetType()
                && sameInstanceFamilySupported(ctx.effectiveSourceType())
                && properties.isSameInstanceServerBaseline()
                && sameInstanceCandidate(ctx)
                && !sourceAndTargetSameTable(ctx, table, targetTable)
                && ColumnCleanser.forTable(ctx.getConfig(), table.getName()).isNoOp();
    }

    private static boolean sameInstanceFamilySupported(DatabaseType type) {
        if (type == null) {
            return false;
        }
        return switch (type.getFamily()) {
            case POSTGRES, MYSQL, ORACLE, SQLSERVER -> true;
            default -> false;
        };
    }

    private static final java.util.regex.Pattern SELECT_STAR = java.util.regex.Pattern.compile(
            "(?is)\\A\\s*SELECT\\s+(?:TOP\\s*\\(\\s*\\d+\\s*\\)\\s+)?\\*");

    /** Replaces the SELECT's {@code *} with an explicit projection (TOP/Oracle wrappers kept). */
    static String projectSelectStar(String selectSql, String projection) {
        if (selectSql == null || projection == null) {
            return null;
        }
        java.util.regex.Matcher matcher = SELECT_STAR.matcher(selectSql);
        if (!matcher.find()) {
            return null;
        }
        int star = selectSql.indexOf('*', matcher.start());
        if (star < 0) {
            return null;
        }
        return selectSql.substring(0, star) + projection + selectSql.substring(star + 1);
    }

    private long actualRowBytes(TableMeta table, Connection sourceConn, SyncContext ctx) {
        MetadataReader.TableStat stat = tableStat(table, sourceConn, ctx);
        if (stat == null || stat.rows() == null || stat.bytes() == null
                || stat.rows() <= 0 || stat.bytes() <= 0) {
            return -1;
        }
        return Math.max(1L, stat.bytes() / stat.rows());
    }

    /**
     * Statistics-only row estimate for the progress bar. This path never falls back to
     * COUNT(*); a product with no usable statistics yields null and the UI simply omits the
     * percentage.
     */
    Long statisticsRowEstimate(TableMeta table, Connection sourceConn, SyncContext ctx) {
        MetadataReader.TableStat stat = tableStat(table, sourceConn, ctx);
        return stat == null || stat.rows() == null || stat.rows() <= 0 ? null : stat.rows();
    }

    /**
     * Schema-wide statistics keyed by UPPER-CASE table name. Both the polling engine's
     * small-table ordering and this service's chunk sizing read the same catalog snapshot;
     * keeping the cache here avoids a second query and a second TTL with the same key.
     */
    Map<String, MetadataReader.TableStat> schemaTableStats(Connection sourceConn,
                                                            SyncContext ctx) {
        MetadataReader reader = ctx.getSourceReader();
        if (reader == null || sourceConn == null || !reader.reportsTableStats()) {
            return Map.of();
        }
        String key = cacheProjectId(ctx) + "|" + ctx.getSourceSchema();
        long now = System.currentTimeMillis();
        CachedTableStats cached = tableStats.get(key);
        if (cached == null || now - cached.at > TABLE_STATS_TTL_MS) {
            Map<String, MetadataReader.TableStat> stats =
                    reader.estimateTableStats(sourceConn, ctx.getSourceSchema());
            Map<String, MetadataReader.TableStat> byUpperName = new java.util.HashMap<>();
            if (stats != null) {
                stats.forEach((name, stat) -> {
                    if (name != null) {
                        byUpperName.put(name.toUpperCase(java.util.Locale.ROOT), stat);
                    }
                });
            }
            cached = new CachedTableStats(byUpperName, now);
            tableStats.put(key, cached);
        }
        return cached.stats;
    }

    private MetadataReader.TableStat tableStat(TableMeta table, Connection sourceConn,
                                               SyncContext ctx) {
        // The index is built once per schema; a 700-table load otherwise walked every
        // statistics entry with equalsIgnoreCase for every table.
        return schemaTableStats(sourceConn, ctx)
                .get(table.getName().toUpperCase(java.util.Locale.ROOT));
    }

    /** Conservative width estimate used only to size an initial-load chunk. */
    static long estimatedRowBytes(TableMeta table) {
        long bytes = 32; // row header / protocol overhead
        for (ColumnMeta column : table.getColumns()) {
            int type = column.getJdbcType();
            switch (type) {
                case Types.CLOB, Types.BLOB, Types.LONGVARCHAR, Types.LONGVARBINARY,
                        Types.SQLXML -> bytes += 64L * 1024;
                case Types.CHAR, Types.VARCHAR, Types.NCHAR, Types.NVARCHAR,
                        Types.BINARY, Types.VARBINARY -> bytes += column.getSize() != null
                                && column.getSize() > 0
                                ? Math.min(column.getSize(), 64 * 1024) + 4L : 259L;
                case Types.TINYINT, Types.BOOLEAN, Types.BIT -> bytes += 1;
                case Types.SMALLINT -> bytes += 2;
                case Types.INTEGER, Types.REAL, Types.FLOAT -> bytes += 4;
                case Types.BIGINT, Types.DOUBLE -> bytes += 8;
                case Types.NUMERIC, Types.DECIMAL -> bytes += 16;
                case Types.DATE -> bytes += 6;
                case Types.TIME -> bytes += 12;
                case Types.TIMESTAMP -> bytes += 16;
                case Types.TIME_WITH_TIMEZONE, Types.TIMESTAMP_WITH_TIMEZONE -> bytes += 20;
                default -> bytes += 32;
            }
        }
        return bytes;
    }

    /**
     * One copy pass with an explicit batch/fetch budget, so the full load can commit at a
     * cadence the incremental and CDC paths must not inherit.
     */
    private WriteStats copyRows(Connection sourceConn, Connection targetConn, String selectSql,
                                List<Object> params, TableMeta table, String targetTable,
                                SyncContext ctx, List<String> pkTrack, PkCursor sink,
                                int batchSize, int fetchSize)
            throws SQLException {
        // Incremental windows and CDC replay never take the INSERT-only initial-load shortcut:
        // their rows routinely hit keys that already exist, which is exactly what the upsert
        // is for.
        return copyRows(sourceConn, targetConn, selectSql, params, table, targetTable, ctx,
                pkTrack, sink, batchSize, fetchSize, false);
    }

    /**
     * As above, with the writer's statement shape decided by the caller: an initial load into
     * a confirmed-empty table of a supporting dialect writes {@code INSERT}, everything else
     * keeps the upsert.
     */
    private WriteStats copyRows(Connection sourceConn, Connection targetConn, String selectSql,
                                List<Object> params, TableMeta table, String targetTable,
                                SyncContext ctx, List<String> pkTrack, PkCursor sink,
                                int batchSize, int fetchSize, boolean insertFirst)
            throws SQLException {
        return copyRows(sourceConn, targetConn, selectSql, params, table, targetTable, ctx,
                pkTrack, sink, batchSize, fetchSize, insertFirst, false, false, false);
    }

    /**
     * As above, with the caller saying whether the rows are a cursor window that the safety
     * margin will replay. On an emulated-upsert target that is what turns on the "only write a
     * row that really differs" condition; a full load never needs it, and would pay one extra
     * existence probe per inserted row for the privilege.
     */
    private WriteStats copyRows(Connection sourceConn, Connection targetConn, String selectSql,
                                List<Object> params, TableMeta table, String targetTable,
                                SyncContext ctx, List<String> pkTrack, PkCursor sink,
                                int batchSize, int fetchSize, boolean insertFirst,
                                boolean guardReplayedRows)
            throws SQLException {
        return copyRows(sourceConn, targetConn, selectSql, params, table, targetTable, ctx,
                pkTrack, sink, batchSize, fetchSize, insertFirst, guardReplayedRows, false,
                false);
    }

    private void restoreTargetAutoCommit(Connection targetConn, boolean originalAutoCommit) {
        try {
            targetConn.setAutoCommit(originalAutoCommit);
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not restore target autocommit: {}", e.getMessage());
        }
    }

    private static List<String> pkTypeNames(TableMeta table, List<String> pkColumns) {
        if (table == null || pkColumns == null || pkColumns.isEmpty()) {
            return null;
        }
        List<String> names = new ArrayList<>(pkColumns.size());
        for (String pk : pkColumns) {
            names.add(table.column(pk).map(ColumnMeta::getTypeName).orElse(null));
        }
        return names;
    }

    /** Per-copy-pass choice recorded once per full-load table in {@link FullLoadPathStats}. */
    private static final class FullLoadPathChoice {
        private FullLoadPathStats.Path path;
        private FullLoadPathStats.Reason reason;
        private String detail;
        private String writer;
        private boolean fallback;

        private void hit(FullLoadPathStats.Path selected) {
            hit(selected, this.writer);
        }

        private void hit(FullLoadPathStats.Path selected, String selectedWriter) {
            this.path = selected;
            this.writer = selectedWriter;
        }

        private void hitServer() {
            hitServer("insert-select");
        }

        private void hitServer(String selectedWriter) {
            this.path = FullLoadPathStats.Path.SAME_INSTANCE_SERVER;
            this.reason = null;
            this.detail = null;
            this.writer = selectedWriter;
            this.fallback = false;
        }

        private void skip(FullLoadPathStats.Reason why, String info) {
            this.reason = why;
            this.detail = info;
            if (why == FullLoadPathStats.Reason.COPY_PRE_COMMIT_FALLBACK
                    || why == FullLoadPathStats.Reason.SERVER_SIDE_PRE_COMMIT_FALLBACK) {
                this.fallback = true;
                this.writer = "jdbc-batch";
            }
        }

        /** Chinese operator-facing suffix appended to the throughput line. */
        private String logSuffix(java.util.function.Function<FullLoadPathStats.Reason, String>
                                         reasonText) {
            String pathCode = path == null ? FullLoadPathStats.Path.JDBC_COPY.code()
                    : path.code();
            String writerCode = writer == null ? "jdbc-batch" : writer;
            StringBuilder text = new StringBuilder("写入方式=")
                    .append(FullLoadPathStats.writerChinese(writerCode))
                    .append(" [").append(pathCode).append('/').append(writerCode).append(']');
            if (fallback) {
                text.append(" 已自动切换写入通道");
            } else if (reason != null && reason != FullLoadPathStats.Reason.STANDARD_PATH
                    && FullLoadPathStats.isStandardWriter(writerCode)) {
                String label = reasonText == null ? null : reasonText.apply(reason);
                if (label == null || label.isBlank()) {
                    label = reason.code();
                }
                text.append(" 未使用快路径=").append(label);
            }
            return text.toString();
        }

    }

    private static String shortError(Throwable e) {
        if (e == null) {
            return null;
        }
        String text = e.toString().replaceAll("\\s+", " ").trim();
        return text.length() <= 200 ? text : text.substring(0, 197) + "...";
    }

    private void recordFullLoadPath(SyncContext ctx, TableMeta table,
                                    FullLoadPathChoice choice, boolean fullLoad) {
        if (!fullLoad || ctx == null || table == null || choice == null) {
            return;
        }
        FullLoadPathStats.Path path = choice.path == null
                ? FullLoadPathStats.Path.JDBC_COPY : choice.path;
        FullLoadPathStats.Reason reason = choice.reason;
        if (path == FullLoadPathStats.Path.JDBC_COPY && reason == null) {
            reason = FullLoadPathStats.Reason.STANDARD_PATH;
        }
        String writer = choice.writer == null ? null : choice.writer;
        boolean fallback = choice.fallback;
        FullLoadPathStats.record(cacheProjectId(ctx), table.getName(), path, reason,
                writer, fallback);
        String key = projectScope(ctx) + ":path:" + table.getName() + "|" + path.code()
                + "|" + (reason == null ? "" : reason.code())
                + "|" + (writer == null ? "" : writer) + "|" + fallback;
        if (!fullLoadPathNotices.add(key)) {
            return;
        }
        String reasonText = reasonDescription(reason);
        String reasonLabel = reason == null ? "" : reasonText == null
                ? reason.code() : reason.code() + " - " + reasonText;
        String writerLabel = FullLoadPathStats.writerChinese(writer);
        if (path == FullLoadPathStats.Path.JDBC_COPY) {
            String extra = "";
            if (fallback) {
                extra = " 已自动切换写入通道";
            } else if (reason != null && reason != FullLoadPathStats.Reason.STANDARD_PATH
                    && FullLoadPathStats.isStandardWriter(writer)) {
                extra = " 未使用快路径 (" + reasonLabel + ")";
            }
            log.info("全量写入方式：{} 使用{} [{}]{}", table.getName(), writerLabel,
                    path.code() + "/" + (writer == null ? "jdbc-batch" : writer), extra);
        } else if (reason != null) {
            log.debug("Full load of {} uses {} (preferred path skipped: {}){}",
                    table.getName(), path.code(), reasonLabel,
                    choice.detail == null ? "" : ": " + choice.detail);
        }
    }

    /**
     * Resolves a path fallback reason through Spring's message bundle (Chinese for backend
     * logs, matching the product's default locale). Hand-built service instances without a
     * MessageSource fall back to the stable code alone.
     */
    private String reasonDescription(FullLoadPathStats.Reason reason) {
        if (reason == null || messages == null) {
            return null;
        }
        String key = reason.messageKey();
        try {
            String text = messages.get(key, java.util.Locale.SIMPLIFIED_CHINESE);
            if (text != null && !text.isBlank() && !key.equals(text)) {
                return text;
            }
        } catch (RuntimeException ignored) {
            // A missing/corrupt bundle must never break a full load.
        }
        return null;
    }

    /**
     * PostgreSQL-family (PostgreSQL / Kingbase) full-load fast path: stream source
     * {@code COPY (SELECT ...) TO STDOUT CSV} bytes directly into target {@code COPY ...
     * FROM STDIN CSV}. For a non-empty target the bytes land in the same UNLOGGED staging
     * table the normal writer uses and are merged with one ON CONFLICT statement. The source
     * server produces the wire text and the target server parses it, so Java never decodes or
     * re-renders each row (the dominant cost in the JDBC path).
     *
     * <p>Eligibility is deliberately strict: both products are PostgreSQL-family and both
     * live drivers expose the COPY API, no column cleansing rules, matching canonical column
     * types/names, common scalar types whose COPY text is locale/session-independent, and PK
     * types the CSV boundary tracker can decode for checkpointing. Same-product and
     * cross-product PG/Kingbase both use this path; anything else returns {@code null} with
     * no side effects and falls back to the normal JDBC/COPY writer.
     */
    private static boolean pgBinaryCopyPair(Connection sourceConn, Connection targetConn,
                                            DatabaseType sourceType, DatabaseType targetType) {
        if (sourceType == null || targetType == null
                || !PgCopyBridge.familySupported(sourceType)
                || !PgCopyBridge.familySupported(targetType)
                || !PgCopyBridge.availableForBinaryCopy(sourceConn, sourceType)
                || !PgCopyBridge.availableForBinaryCopy(targetConn, targetType)) {
            return false;
        }
        if (sourceType == targetType) {
            return true;
        }
        // Kingbase's binary COPY output carries a vendor-specific file signature that
        // PostgreSQL/Vastbase/openGauss reject; Kingbase itself accepts the standard
        // PostgreSQL signature, so keep it on CSV as a cross-product source.
        return sourceType != DatabaseType.KINGBASE;
    }

    private WriteStats trySameProductPgCopy(Connection sourceConn, Connection targetConn,
                                            String selectSql, List<Object> params,
                                            TableMeta table, String targetTable, SyncContext ctx,
                                            List<String> pkColumns, boolean insertFirst,
                                            boolean bulkMergeEligible, PkCursor sink,
                                            ThroughputMeter throughput,
                                            FullLoadPathChoice pathChoice,
                                            PageKeyScope pageScope) throws SQLException {
        if (sourceConn == null || targetConn == null || table == null || ctx == null
                || ctx.getConfig() == null || ctx.getSourceConfig() == null
                || ctx.getTargetConfig() == null) {
            pathChoice.skip(FullLoadPathStats.Reason.UNSUPPORTED_DATABASE, null);
            return null;
        }
        if (!properties.isPgCopyBaseline()) {
            pathChoice.skip(FullLoadPathStats.Reason.PG_COPY_DISABLED, null);
            return null;
        }
        if (!table.hasPrimaryKey() || pkColumns == null || pkColumns.isEmpty()
                || sink == null) {
            pathChoice.skip(FullLoadPathStats.Reason.NO_PRIMARY_KEY, null);
            return null;
        }
        if (selectSql == null || !selectSql.regionMatches(true, 0, "SELECT *", 0, 8)) {
            pathChoice.skip(FullLoadPathStats.Reason.COPY_SQL_UNSUPPORTED, null);
            return null;
        }
        DatabaseType sourceType = ctx.effectiveSourceType();
        DatabaseType targetType = ctx.effectiveTargetType();
        if (!pgCopyProduct(sourceType) || !pgCopyProduct(targetType)) {
            pathChoice.skip(FullLoadPathStats.Reason.UNSUPPORTED_DATABASE, null);
            return null;
        }
        boolean binary = pgBinaryCopyPair(sourceConn, targetConn, sourceType, targetType);
        if (!binary && (!PgCopyBridge.availableForCopyOut(sourceConn, sourceType)
                || !PgCopyBridge.available(targetConn, targetType))) {
            pathChoice.skip(FullLoadPathStats.Reason.COPY_DRIVER_UNAVAILABLE, null);
            return null;
        }
        if (!ColumnCleanser.forTable(ctx.getConfig(), table.getName()).isNoOp()) {
            pathChoice.skip(FullLoadPathStats.Reason.COLUMN_CLEANSER, null);
            return null;
        }
        SameProductCopyPlan plan = cachedServerCopyPlan(targetConn, table, targetTable, ctx,
                pkColumns, sourceType, targetType, false);
        if (plan == null) {
            pathChoice.skip(FullLoadPathStats.Reason.COPY_PLAN_UNSUPPORTED, null);
            return null;
        }
        List<String> targetNames = plan.targetNames();
        List<String> pkTargetNames = plan.pkTargetNames();
        List<Integer> pkTypes = plan.pkTypes();
        List<String> pkTypeNames = plan.pkTypeNames();
        String projected = "SELECT " + plan.projection() + selectSql.substring(8);
        String stagingTable = null;
        if (!insertFirst) {
            WriteStats directUpsert = trySameInstancePgDirectUpsert(sourceConn, targetConn,
                    projected, params, table, targetTable, ctx, plan, sink, throughput,
                    pathChoice, pageScope);
            if (directUpsert != null) {
                return directUpsert;
            }
            // Non-empty target: the normal writer stages the chunk in an UNLOGGED clone and
            // merges it with one ON CONFLICT statement. Stream the source COPY straight into
            // that same staging table so the Java row mapping/rendering is still skipped;
            // the set-based merge preserves the upsert semantics exactly.
            if (!bulkMergeEligible || !bulkMergeEnabled(ctx) || !properties.isPgCopyBaseline()
                    || (properties.getBulkMergeMinRows() > 0
                        && table.getApproximateRowCount() != null
                        && table.getApproximateRowCount() < properties.getBulkMergeMinRows())
                    || stagingLatch(ctx, targetTable).broken()) {
                pathChoice.skip(FullLoadPathStats.Reason.STAGING_UNAVAILABLE, null);
                return null;
            }
            String stagingKey = stagingReuseKey(ctx, targetTable);
            Long blockedUntil = stagingUnavailableUntil.get(stagingKey);
            if (blockedUntil != null && System.currentTimeMillis() < blockedUntil) {
                pathChoice.skip(FullLoadPathStats.Reason.STAGING_UNAVAILABLE, null);
                return null;
            }
            String reusable = reusableStagingTables.get(stagingKey);
            if (reusable != null && truncateStagingTable(targetConn, ctx, reusable)) {
                stagingTable = reusable;
            } else {
                if (reusable != null) {
                    reusableStagingTables.remove(stagingKey);
                    dropStagingTableQuietly(targetConn, ctx, reusable);
                }
                stagingTable = createStagingTable(targetConn, ctx, targetTable, targetNames);
                if (stagingTable == null) {
                    stagingUnavailableUntil.put(stagingKey,
                            System.currentTimeMillis() + STAGING_UNAVAILABLE_TTL_MS);
                    pathChoice.skip(FullLoadPathStats.Reason.STAGING_UNAVAILABLE, null);
                    return null;
                }
                reusableStagingTables.put(stagingKey, stagingTable);
                stagingUnavailableUntil.remove(stagingKey);
            }
        }
        String writeTable = stagingTable == null ? targetTable : stagingTable;
        // Same database instance on both ends: a server-side INSERT ... SELECT avoids moving
        // the row payloads through this JVM at all. It is strictly optional and falls back to
        // the streamed COPY path below on any pre-commit failure.
        WriteStats serverSide = trySameInstancePgCopy(sourceConn, targetConn, projected, params,
                table, targetTable, writeTable, stagingTable, ctx, targetNames, pkTargetNames,
                sink, throughput, pathChoice);
        if (serverSide != null) {
            return serverSide;
        }
        String sourceSelect = inlinePgCopyParams(projected, params);
        if (sourceSelect == null) {
            pathChoice.skip(FullLoadPathStats.Reason.COPY_PARAM_UNSUPPORTED, null);
            return null;
        }
        String targetCopySql = PgCopyBridge.copyInSqlWithFormat(
                ctx.getTargetDialect().getCopyInSql(ctx.getTargetSchema(), writeTable,
                        targetNames), binary);
        if (targetCopySql == null) {
            pathChoice.skip(FullLoadPathStats.Reason.COPY_SQL_UNSUPPORTED, null);
            return null;
        }
        String sourceCopySql = "COPY (" + sourceSelect + ") TO STDOUT "
                + (binary ? "BINARY" : "CSV");

        long queryStart = System.nanoTime();
        PgCopyBridge.CopyOutStream sourceCopy = null;
        PgCopyBridge.CopyStream targetCopy = null;
        boolean commitAttempted = false;
        try {
            sourceCopy = PgCopyBridge.copyOutCsv(sourceConn, sourceCopySql);
            throughput.recordQuery(System.nanoTime() - queryStart);
            targetCopy = PgCopyBridge.openCsv(targetConn, targetCopySql);
            PgCopyTracker tracker = binary ? new PgCopyBinaryTracker(pkTypes, pkTypeNames)
                    : new PgCopyCsvTracker(pkTypes, pkTypeNames);
            byte[] chunk;
            long writeNanos = 0L;
            while ((chunk = sourceCopy.read()) != null) {
                if (chunk.length == 0) {
                    continue;
                }
                long readStart = System.nanoTime();
                long before = tracker.rows();
                tracker.feed(chunk, chunk.length);
                throughput.recordRead(System.nanoTime() - readStart,
                        tracker.rows() - before);
                long writeStart = System.nanoTime();
                targetCopy.write(chunk, 0, chunk.length);
                writeNanos += System.nanoTime() - writeStart;
                FullLoadActivity.recordStreamRows(tracker.rows());
                ctx.requireLease();
            }
            long finishStart = System.nanoTime();
            tracker.finish();
            long copied = targetCopy.end();
            if (stagingTable != null) {
                mergeStagingTable(targetConn, ctx, targetTable, stagingTable, targetNames,
                        pkTargetNames);
            }
            writeNanos += System.nanoTime() - finishStart;
            if (tracker.rows() != copied) {
                throw new SQLException("same-family COPY row-count mismatch: source stream "
                        + tracker.rows() + " row(s), target accepted " + copied);
            }
            // Decode/validate the checkpoint boundary before committing the target: a
            // failure after the commit could not be retried safely by the normal path.
            List<Object> lastPk = copied == 0 ? null : tracker.lastPk();
            if (copied > 0 && lastPk == null) {
                throw new SQLException("same-family COPY produced rows without a primary-key"
                        + " boundary");
            }
            ctx.requireLease();
            commitAttempted = true;
            commitAndRecordAfterTimedWrite(targetConn, throughput, writeNanos);
            sink.values.clear();
            if (lastPk != null) {
                sink.values.addAll(lastPk);
            }
            WriteStats stats = new WriteStats();
            stats.read = copied;
            stats.inserted = copied;
            pathChoice.hit(FullLoadPathStats.Path.COPY_PASSTHROUGH,
                    binary ? "pg-copy-binary" : "pg-copy-csv");
            throughput.logSummary(stats.changedRows());
            String noticeKey = projectScope(ctx) + ":" + table.getName();
            if (pgCopyPassthroughNotices.add(noticeKey)) {
                String skipText = reasonDescription(pathChoice.reason);
                String skipReason = pathChoice.reason == null ? ""
                        : skipText == null ? " [" + pathChoice.reason.code() + "]"
                        : " [" + pathChoice.reason.code() + ": " + skipText + "]";
                log.info("Full load of {} streams {} COPY OUT -> {} COPY IN directly{}",
                        table.getName(), sourceType, targetType, skipReason);
            }
            return stats;
        } catch (Exception e) {
            closeQuietly(targetCopy);
            closeQuietly(sourceCopy);
            if (!commitAttempted) {
                if (e instanceof StopRequestedException
                        || e instanceof LockLostException
                        || e instanceof PoolContentionException) {
                    // Never downgrade a stop/lease/pool-control signal into an ordinary
                    // fallback: the standard writer would continue past the abort/lease loss.
                    rollbackQuietly(targetConn);
                    throw (RuntimeException) e;
                }
                // Nothing has been committed: roll the target transaction back and let the
                // established JDBC/COPY writer handle this page, so an unsupported source
                // expression or target constraint can never fail a table that would have
                // loaded through the normal path.
                rollbackQuietly(targetConn);
                pathChoice.skip(FullLoadPathStats.Reason.COPY_PRE_COMMIT_FALLBACK, shortError(e));
                String fallbackKey = projectScope(ctx) + ":" + table.getName();
                if (pgCopyPassthroughFallbackNotices.add(fallbackKey)) {
                    log.warn("Same-family COPY passthrough failed for {} ({}); falling back"
                            + " to the standard writer", table.getName(), e.toString());
                }
                return null;
            }
            if (e instanceof SQLException sql) {
                throw sql;
            }
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new SQLException("same-family COPY passthrough failed: " + e, e);
        } finally {
            closeQuietly(targetCopy);
            closeQuietly(sourceCopy);
        }
    }

    private static void closeQuietly(PgCopyBridge.CopyStream stream) {
        if (stream != null) {
            stream.close();
        }
    }

    private static void closeQuietly(PgCopyBridge.CopyOutStream stream) {
        if (stream != null) {
            stream.close();
        }
    }

    /**
     * Same-instance non-empty-target full load: run the page as one server-side
     * {@code INSERT ... SELECT ... ON CONFLICT (pk) DO UPDATE ... RETURNING pk}. On PostgreSQL,
     * Kingbase and HighGo this removes the staging table plus second merge entirely while
     * returning the page's row count and maximum primary key for the checkpoint.
     */
    private WriteStats trySameInstancePgDirectUpsert(Connection sourceConn,
                                                     Connection targetConn, String projected,
                                                     List<Object> params, TableMeta table,
                                                     String targetTable, SyncContext ctx,
                                                     SameProductCopyPlan plan, PkCursor sink,
                                                     ThroughputMeter throughput,
                                                     FullLoadPathChoice pathChoice,
                                                     PageKeyScope pageScope)
            throws SQLException {
        DatabaseType targetType = ctx.effectiveTargetType();
        SqlDialect targetDialect = ctx.getTargetDialect();
        boolean onConflict = targetDialect != null && targetDialect.supportsOnConflictUpsert();
        boolean odku = targetDialect != null && targetDialect.supportsOnDuplicateKeyUpsert()
                && (targetType == DatabaseType.OPENGAUSS || targetType == DatabaseType.GAUSSDB);
        if (!properties.isSameInstanceServerBaseline()
                || (!onConflict && !odku)
                || !sameInstanceFamilySupported(targetType)) {
            return null;
        }
        if (sourceAndTargetSameTable(ctx, table, targetTable)
                || sameInstanceEndpointSkipReason(ctx) != null
                || !sameDatabaseInstance(sourceConn, targetConn, ctx)) {
            return null;
        }
        if (!serverSidePkOrderingSafe(table)
                && !sameInstanceTextPkCollationSafe(targetConn, table, targetTable, targetTable,
                        null, ctx, plan.pkTargetNames())) {
            pathChoice.skip(FullLoadPathStats.Reason.TEXT_PRIMARY_KEY, null);
            return null;
        }
        String blockKey = projectScope(ctx) + "|" + targetDbId(ctx) + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT);
        Long blockedUntil = sameInstanceServerCopyBlocked.get(blockKey);
        if (blockedUntil != null && System.currentTimeMillis() < blockedUntil) {
            pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_BLOCKED, null);
            return null;
        }
        String targetQualified = targetDialect.qualify(ctx.getTargetSchema(), targetTable);
        List<String> targetNames = plan.targetNames();
        List<String> pkTargetNames = plan.pkTargetNames();
        String insertColumns = targetNames.stream().map(targetDialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String returning = pkTargetNames.stream().map(targetDialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String conflict = pkTargetNames.stream().map(targetDialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String descending = pkTargetNames.stream()
                .map(column -> targetDialect.quoteIdentifier(column) + " DESC")
                .collect(java.util.stream.Collectors.joining(", "));
        java.util.Set<String> keys = new java.util.HashSet<>();
        for (String pk : pkTargetNames) {
            keys.add(pk.toUpperCase(java.util.Locale.ROOT));
        }
        List<String> updatable = targetNames.stream()
                .filter(column -> !keys.contains(column.toUpperCase(java.util.Locale.ROOT)))
                .toList();
        if (odku && (pageScope == null || updatable.isEmpty())) {
            // openGauss/GaussDB reject RETURNING on ODKU and key-only tables use the
            // emulated update-then-insert path; keep those shapes on the staged path.
            return null;
        }
        String updates;
        String sql;
        if (onConflict) {
            updates = updatable.isEmpty()
                    ? targetDialect.quoteIdentifier(pkTargetNames.get(0)) + " = EXCLUDED."
                            + targetDialect.quoteIdentifier(pkTargetNames.get(0))
                    : updatable.stream()
                            .map(column -> targetDialect.quoteIdentifier(column) + " = EXCLUDED."
                                    + targetDialect.quoteIdentifier(column))
                            .collect(java.util.stream.Collectors.joining(", "));
            sql = "WITH jync_upserted AS (INSERT INTO " + targetQualified + " ("
                    + insertColumns + ") " + projected + " ON CONFLICT (" + conflict
                    + ") DO UPDATE SET " + updates + " RETURNING " + returning
                    + ") SELECT COUNT(*) OVER(), " + returning + " FROM jync_upserted ORDER BY "
                    + descending + " LIMIT 1";
        } else {
            updates = updatable.stream()
                    .map(column -> targetDialect.quoteIdentifier(column) + " = VALUES("
                            + targetDialect.quoteIdentifier(column) + ")")
                    .collect(java.util.stream.Collectors.joining(", "));
            sql = "INSERT INTO " + targetQualified + " (" + insertColumns + ") " + projected
                    + " ON DUPLICATE KEY UPDATE " + updates;
        }
        Savepoint savepoint = null;
        boolean commitAttempted = false;
        try {
            savepoint = targetConn.setSavepoint("jync_srv_upsert");
            long start = System.nanoTime();
            long rows = 0L;
            List<Object> lastPk = null;
            if (onConflict) {
                try (PreparedStatement ps = targetConn.prepareStatement(sql)) {
                    JdbcUtil.applyQueryTimeout(ps, properties.getCopyTimeoutSeconds());
                    for (int i = 0; i < params.size(); i++) {
                        JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), targetDialect);
                    }
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) {
                            rows = rs.getLong(1);
                            if (rows > 0) {
                                ResultSetMetaData md = rs.getMetaData();
                                lastPk = new ArrayList<>(pkTargetNames.size());
                                for (int i = 0; i < pkTargetNames.size(); i++) {
                                    int column = i + 2;
                                    lastPk.add(JdbcRowMapper.readValue(rs, column,
                                            md.getColumnType(column),
                                            md.getColumnTypeName(column),
                                            ctx.effectiveSourceType()));
                                }
                            }
                        }
                    }
                }
            } else {
                try (PreparedStatement ps = targetConn.prepareStatement(sql)) {
                    JdbcUtil.applyQueryTimeout(ps, properties.getCopyTimeoutSeconds());
                    for (int i = 0; i < params.size(); i++) {
                        JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), targetDialect);
                    }
                    ps.executeUpdate();
                }
                ServerPageBoundary boundary = readServerPageBoundaryAndCount(targetConn, ctx,
                        plan, projected, params);
                rows = boundary.rows();
                lastPk = boundary.lastPk();
                if (rows > 0 && lastPk == null) {
                    throw new SQLException("upserted rows have no source PK boundary in page"
                            + " scope");
                }
            }
            throughput.recordRead(0L, rows);
            long writeElapsedNanos = System.nanoTime() - start;
            ctx.requireLease();
            releaseSavepointQuietly(targetConn, savepoint);
            savepoint = null;
            commitAttempted = true;
            commitAndRecordAfterTimedWrite(targetConn, throughput, writeElapsedNanos);
            sink.values.clear();
            if (lastPk != null) {
                sink.values.addAll(lastPk);
            }
            WriteStats stats = new WriteStats();
            stats.read = rows;
            stats.inserted = rows;
            pathChoice.hitServer("insert-select-upsert");
            throughput.logSummary(stats.changedRows());
            String noticeKey = projectScope(ctx) + ":" + table.getName();
            if (pgCopyPassthroughNotices.add(noticeKey)) {
                log.info("Full load of {} uses same-instance server-side INSERT ... SELECT"
                        + " directly ({} -> {})", table.getName(), ctx.effectiveSourceType(),
                        ctx.effectiveTargetType());
            }
            return stats;
        } catch (Exception e) {
            if (savepoint != null) {
                rollbackToSavepointQuietly(targetConn, savepoint);
            }
            if (e instanceof StopRequestedException || e instanceof LockLostException
                    || e instanceof PoolContentionException) {
                if (commitAttempted) {
                    throw (RuntimeException) e;
                }
                rollbackQuietly(targetConn);
                throw (RuntimeException) e;
            }
            if (!commitAttempted) {
                sameInstanceServerCopyBlocked.put(blockKey,
                        System.currentTimeMillis() + GUARD_VERDICT_TTL_MS);
                pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_PRE_COMMIT_FALLBACK,
                        shortError(e));
                log.debug("Same-instance direct upsert of {} unavailable ({}); falling back"
                        + " to streamed COPY", table.getName(), e.toString());
                return null;
            }
            if (e instanceof SQLException sqlError) {
                throw sqlError;
            }
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new SQLException("same-instance direct upsert failed: " + e, e);
        }
    }

    /** Source-page count and maximum PK boundary read without a RETURNING clause. */
    private record ServerPageBoundary(long rows, List<Object> lastPk) {
    }

    private ServerPageBoundary readServerPageBoundaryAndCount(Connection targetConn,
                                                              SyncContext ctx,
                                                              SameProductCopyPlan plan,
                                                              String projected,
                                                              List<Object> params)
            throws SQLException {
        SqlDialect dialect = ctx.getTargetDialect();
        String countSql = "SELECT COUNT(*) FROM (" + projected + ") jync_src_page";
        long rows;
        try (PreparedStatement ps = targetConn.prepareStatement(countSql)) {
            JdbcUtil.applyQueryTimeout(ps, properties.getQueryTimeoutSeconds());
            for (int i = 0; i < params.size(); i++) {
                JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), dialect);
            }
            try (ResultSet rs = ps.executeQuery()) {
                rows = rs.next() ? rs.getLong(1) : 0L;
            }
        }
        List<Object> lastPk = null;
        if (rows > 0) {
            String pkList = plan.pkTargetNames().stream().map(dialect::quoteIdentifier)
                    .collect(java.util.stream.Collectors.joining(", "));
            String descending = plan.pkTargetNames().stream()
                    .map(column -> dialect.quoteIdentifier(column) + " DESC")
                    .collect(java.util.stream.Collectors.joining(", "));
            String inner = "SELECT " + pkList + " FROM (" + projected
                    + ") jync_src_page ORDER BY " + descending;
            String boundarySql = dialect.getPaginationSql(inner, 0, 1);
            try (PreparedStatement ps = targetConn.prepareStatement(boundarySql)) {
                JdbcUtil.applyQueryTimeout(ps, properties.getQueryTimeoutSeconds());
                for (int i = 0; i < params.size(); i++) {
                    JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), dialect);
                }
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        ResultSetMetaData md = rs.getMetaData();
                        lastPk = new ArrayList<>(plan.pkTargetNames().size());
                        for (int i = 0; i < plan.pkTargetNames().size(); i++) {
                            lastPk.add(JdbcRowMapper.readValue(rs, i + 1,
                                    md.getColumnType(i + 1), md.getColumnTypeName(i + 1),
                                    ctx.effectiveSourceType()));
                        }
                    }
                }
            }
        }
        return new ServerPageBoundary(rows, lastPk);
    }

    /**
     * Same-database server-side fast path: when source and target are the same
     * PostgreSQL/Kingbase database instance (same cluster + current_database), run one
     * {@code INSERT ... SELECT ... LIMIT n RETURNING pk} on the target connection. No row
     * payload crosses the network or passes through Java; only the last primary key (for the
     * chunk checkpoint) comes back. A savepoint isolates any failure so the caller can fall
     * back to the streamed COPY path without losing the surrounding transaction.
     */
    private WriteStats trySameInstancePgCopy(Connection sourceConn, Connection targetConn,
                                             String projected, List<Object> params,
                                             TableMeta table, String targetTable,
                                             String writeTable, String stagingTable,
                                             SyncContext ctx, List<String> targetNames,
                                             List<String> pkTargetNames, PkCursor sink,
                                             ThroughputMeter throughput,
                                             FullLoadPathChoice pathChoice) throws SQLException {
        if (sourceConn == null || targetConn == null || ctx == null) {
            pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_PRE_COMMIT_FALLBACK, "no connection");
            return null;
        }
        if (!properties.isSameInstanceServerBaseline()) {
            pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_DISABLED, null);
            return null;
        }
        if (ctx.effectiveSourceType() != ctx.effectiveTargetType()) {
            pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_TYPE_MISMATCH, null);
            return null;
        }
        if (!pgCopyProduct(ctx.effectiveSourceType())) {
            pathChoice.skip(FullLoadPathStats.Reason.UNSUPPORTED_DATABASE, null);
            return null;
        }
        FullLoadPathStats.Reason endpointSkip = sameInstanceEndpointSkipReason(ctx);
        if (endpointSkip != null) {
            pathChoice.skip(endpointSkip, null);
            return null;
        }
        if (sourceAndTargetSameTable(ctx, table, targetTable)) {
            pathChoice.skip(FullLoadPathStats.Reason.SAME_TABLE, null);
            return null;
        }
        String blockKey = projectScope(ctx) + "|" + targetDbId(ctx) + "|"
                + String.valueOf(writeTable).toUpperCase(java.util.Locale.ROOT);
        Long blockedUntil = sameInstanceServerCopyBlocked.get(blockKey);
        if (blockedUntil != null && System.currentTimeMillis() < blockedUntil) {
            pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_BLOCKED, null);
            return null;
        }
        if (!sameDatabaseInstance(sourceConn, targetConn, ctx)) {
            pathChoice.skip(FullLoadPathStats.Reason.INSTANCE_MISMATCH, null);
            return null;
        }
        if (!serverSidePkOrderingSafe(table)
                && !sameInstanceTextPkCollationSafe(targetConn, table, targetTable, writeTable,
                        stagingTable, ctx, pkTargetNames)) {
            pathChoice.skip(FullLoadPathStats.Reason.TEXT_PRIMARY_KEY, null);
            return null;
        }
        SqlDialect targetDialect = ctx.getTargetDialect();
        String targetQualified = targetDialect.qualify(ctx.getTargetSchema(), writeTable);
        String insertColumns = targetNames.stream().map(targetDialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String returning = pkTargetNames.stream().map(targetDialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String descending = pkTargetNames.stream()
                .map(column -> targetDialect.quoteIdentifier(column) + " DESC")
                .collect(java.util.stream.Collectors.joining(", "));
        String serverSql = "WITH jync_inserted AS (INSERT INTO " + targetQualified + " ("
                + insertColumns + ") " + projected + " RETURNING " + returning
                + ") SELECT COUNT(*) OVER(), " + returning + " FROM jync_inserted ORDER BY "
                + descending + " LIMIT 1";
        Savepoint savepoint = null;
        boolean commitAttempted = false;
        try {
            savepoint = targetConn.setSavepoint("jync_srv_copy");
            long start = System.nanoTime();
            long rows = 0L;
            List<Object> lastPk = null;
            try (PreparedStatement ps = targetConn.prepareStatement(serverSql)) {
                JdbcUtil.applyQueryTimeout(ps, properties.getCopyTimeoutSeconds());
                for (int i = 0; i < params.size(); i++) {
                    JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), targetDialect);
                }
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        rows = rs.getLong(1);
                        ResultSetMetaData md = rs.getMetaData();
                        lastPk = new ArrayList<>(pkTargetNames.size());
                        for (int i = 0; i < pkTargetNames.size(); i++) {
                            int column = i + 2;
                            lastPk.add(JdbcRowMapper.readValue(rs, column,
                                    md.getColumnType(column), md.getColumnTypeName(column),
                                    ctx.effectiveSourceType()));
                        }
                    }
                }
            }
            if (stagingTable != null) {
                mergeStagingTable(targetConn, ctx, targetTable, stagingTable, targetNames,
                        pkTargetNames);
            }
            throughput.recordRead(0L, rows);
            long writeElapsedNanos = System.nanoTime() - start;
            ctx.requireLease();
            releaseSavepointQuietly(targetConn, savepoint);
            savepoint = null;
            commitAttempted = true;
            commitAndRecordAfterTimedWrite(targetConn, throughput, writeElapsedNanos);
            sink.values.clear();
            if (lastPk != null) {
                sink.values.addAll(lastPk);
            }
            WriteStats stats = new WriteStats();
            stats.read = rows;
            stats.inserted = rows;
            pathChoice.hitServer("insert-select");
            throughput.logSummary(stats.changedRows());
            String noticeKey = projectScope(ctx) + ":" + table.getName();
            if (pgCopyPassthroughNotices.add(noticeKey)) {
                log.info("Full load of {} uses same-instance server-side INSERT ... SELECT"
                        + " directly ({} -> {})", table.getName(), ctx.effectiveSourceType(),
                        ctx.effectiveTargetType());
            }
            return stats;
        } catch (Exception e) {
            if (savepoint != null) {
                rollbackToSavepointQuietly(targetConn, savepoint);
            }
            if (e instanceof StopRequestedException || e instanceof LockLostException
                    || e instanceof PoolContentionException) {
                if (commitAttempted) {
                    throw (RuntimeException) e;
                }
                rollbackQuietly(targetConn);
                throw (RuntimeException) e;
            }
            if (!commitAttempted) {
                sameInstanceServerCopyBlocked.put(blockKey,
                        System.currentTimeMillis() + GUARD_VERDICT_TTL_MS);
                pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_PRE_COMMIT_FALLBACK, shortError(e));
                log.debug("Same-instance server-side load of {} unavailable ({}); falling back"
                        + " to streamed COPY", table.getName(), e.toString());
                return null;
            }
            if (e instanceof SQLException sql) {
                throw sql;
            }
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new SQLException("same-instance server-side load failed: " + e, e);
        }
    }

    /**
     * Text primary keys are safe for server-side INSERT ... SELECT only when source and target
     * (and the staging clone when the target is non-empty) use the same collation. The page
     * is ordered on the source table and the RETURNING boundary is ordered on the write table;
     * differing collations could pick a different last row and corrupt the checkpoint.
     */
    /**
     * Decides whether a PG/Kingbase incremental window is large enough for the source COPY
     * OUT -> target COPY IN staging passthrough. The count probe follows the same guards as
     * the staging-bulk decision so an unindexed/unknown source is not scanned twice.
     */
    private boolean shouldUseIncrementalPgCopyPassthrough(Connection sourceConn,
                                                          Connection targetConn,
                                                          TableMeta table,
                                                          CursorStrategy strategy,
                                                          SyncContext ctx, String windowSql,
                                                          List<Object> params,
                                                          IncrementalWindowCount windowCount) {
        int threshold = properties.getIncrementalPgCopyMinRows();
        DatabaseType sourceType = ctx.effectiveSourceType();
        DatabaseType targetType = ctx.effectiveTargetType();
        if (threshold <= 0 || sourceConn == null || table == null || strategy == null
                || ctx == null || windowSql == null || !table.hasPrimaryKey()
                || strategy.isPseudoColumn() || strategy.getColumn() == null
                || ctx.getTargetConfig() == null
                || !properties.isPgCopyBaseline() || !pgCopyProduct(sourceType)
                || !pgCopyProduct(targetType)
                || !ColumnCleanser.forTable(ctx.getConfig(), table.getName()).isNoOp()
                || !windowSql.startsWith("SELECT * ")
                || !(PgCopyBridge.availableForCopyOut(sourceConn, sourceType)
                    || pgBinaryCopyPair(sourceConn, targetConn, sourceType, targetType))) {
            return false;
        }
        Long approximate = table.getApproximateRowCount();
        if (approximate != null && approximate < threshold) {
            return false;
        }
        Boolean indexed = cursorColumnIsIndexed(sourceConn, table, strategy.getColumn(), ctx);
        if (Boolean.FALSE.equals(indexed)) {
            return false;
        }
        if (approximate == null && !Boolean.TRUE.equals(indexed)) {
            return false;
        }
        Long windowRows = incrementalWindowCount(sourceConn, table, strategy, ctx, windowSql,
                params, windowCount);
        if (windowRows != null && windowRows >= threshold) {
            log.debug("Incremental window of {} has {} row(s) >= threshold {};"
                    + " PG COPY passthrough eligible", table.getName(), windowRows, threshold);
            return true;
        }
        return false;
    }

    /**
     * Cross-server PostgreSQL/Kingbase incremental passthrough: COPY OUT bytes flow directly
     * into a private staging table via COPY IN, then one guarded ON CONFLICT merge applies
     * the window. Row payloads never enter the JVM.
     */
    private WriteStats tryIncrementalPgCopyPassthrough(Connection sourceConn,
                                                       Connection targetConn,
                                                       String windowSql, List<Object> params,
                                                       TableMeta table, String targetTable,
                                                       SyncContext ctx) throws SQLException {
        if (sourceConn == null || targetConn == null || ctx == null
                || ctx.getConfig() == null || ctx.getSourceConfig() == null
                || ctx.getTargetConfig() == null || windowSql == null || table == null
                || !table.hasPrimaryKey() || !windowSql.startsWith("SELECT * ")) {
            return null;
        }
        DatabaseType sourceType = ctx.effectiveSourceType();
        DatabaseType targetType = ctx.effectiveTargetType();
        boolean binary = pgBinaryCopyPair(sourceConn, targetConn, sourceType, targetType);
        if (!properties.isPgCopyBaseline() || !pgCopyProduct(sourceType)
                || !pgCopyProduct(targetType)
                || !ColumnCleanser.forTable(ctx.getConfig(), table.getName()).isNoOp()
                || sourceAndTargetSameTable(ctx, table, targetTable)
                || (!binary && (!PgCopyBridge.availableForCopyOut(sourceConn, sourceType)
                    || !PgCopyBridge.available(targetConn, targetType)))) {
            return null;
        }
        String blockKey = projectScope(ctx) + "|" + targetDbId(ctx) + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT);
        Long blockedUntil = incrementalPgCopyBlocked.get(blockKey);
        if (blockedUntil != null && System.currentTimeMillis() < blockedUntil) {
            return null;
        }
        SameProductCopyPlan plan = cachedServerCopyPlan(targetConn, table, targetTable, ctx,
                table.getPrimaryKeys(), sourceType, targetType, false);
        if (plan == null) {
            return null;
        }
        String projected = projectSelectStar(windowSql, plan.projection());
        if (projected == null) {
            return null;
        }
        String sourceSelect = inlinePgCopyParams(projected, params);
        if (sourceSelect == null) {
            return null;
        }
        String stagingTable = prepareIncrementalPgStaging(targetConn, table, targetTable, ctx,
                plan.targetNames());
        if (stagingTable == null) {
            return null;
        }
        String stagingKey = stagingReuseKey(ctx, targetTable);
        String targetCopySql = PgCopyBridge.copyInSqlWithFormat(
                ctx.getTargetDialect().getCopyInSql(ctx.getTargetSchema(), stagingTable,
                        plan.targetNames()), binary);
        if (targetCopySql == null) {
            dropStagingTableQuietly(targetConn, ctx, stagingTable);
            reusableStagingTables.remove(stagingKey);
            return null;
        }
        String sourceCopySql = "COPY (" + sourceSelect + ") TO STDOUT "
                + (binary ? "BINARY" : "CSV");
        boolean guard = canGuardUnchangedRows(targetConn, ctx, targetTable, plan.targetNames(),
                plan.pkTargetNames());
        boolean originalAutoCommit = targetConn.getAutoCommit();
        Savepoint savepoint = null;
        boolean commitAttempted = false;
        PgCopyBridge.CopyOutStream sourceCopy = null;
        PgCopyBridge.CopyStream targetCopy = null;
        try {
            targetConn.setAutoCommit(false);
            savepoint = targetConn.setSavepoint("jync_srv_inc_copy");
            long start = System.nanoTime();
            sourceCopy = PgCopyBridge.copyOutCsv(sourceConn, sourceCopySql);
            targetCopy = PgCopyBridge.openCsv(targetConn, targetCopySql);
            byte[] chunk;
            while ((chunk = sourceCopy.read()) != null) {
                if (chunk.length == 0) {
                    continue;
                }
                targetCopy.write(chunk, 0, chunk.length);
                ctx.requireLease();
            }
            long copied = targetCopy.end();
            closeQuietly(targetCopy);
            targetCopy = null;
            closeQuietly(sourceCopy);
            sourceCopy = null;
            int merged = mergeStagingTable(targetConn, ctx, targetTable, stagingTable,
                    plan.targetNames(), plan.pkTargetNames(), guard);
            releaseSavepointQuietly(targetConn, savepoint);
            savepoint = null;
            ctx.requireLease();
            commitAttempted = true;
            targetConn.commit();
            long elapsed = System.nanoTime() - start;
            WriteStats stats = new WriteStats();
            stats.read = copied;
            stats.unclassified = Math.min(copied, Math.max(0L, merged));
            String noticeKey = projectScope(ctx) + ":inccopy:" + table.getName();
            if (incrementalPgCopyNotices.add(noticeKey)) {
                log.info("Incremental window of {} uses COPY OUT -> COPY IN passthrough directly"
                        + " ({} -> {}, {} row(s) in {} ms)", table.getName(), sourceType,
                        targetType, copied, elapsed / 1_000_000L);
            }
            return stats;
        } catch (Exception e) {
            closeQuietly(targetCopy);
            closeQuietly(sourceCopy);
            if (savepoint != null) {
                rollbackToSavepointQuietly(targetConn, savepoint);
            }
            if (e instanceof StopRequestedException || e instanceof LockLostException
                    || e instanceof PoolContentionException) {
                if (!commitAttempted) {
                    rollbackQuietly(targetConn);
                }
                throw (RuntimeException) e;
            }
            if (!commitAttempted) {
                rollbackQuietly(targetConn);
                incrementalPgCopyBlocked.put(blockKey,
                        System.currentTimeMillis() + GUARD_VERDICT_TTL_MS);
                log.debug("Incremental COPY passthrough for {} unavailable ({}); falling back"
                        + " to batched upsert", table.getName(), e.toString());
                return null;
            }
            if (e instanceof SQLException sqlError) {
                throw sqlError;
            }
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new SQLException("incremental COPY passthrough failed: " + e, e);
        } finally {
            restoreTargetAutoCommit(targetConn, originalAutoCommit);
            dropStagingTableQuietly(targetConn, ctx, stagingTable);
            reusableStagingTables.remove(stagingKey);
        }
    }

    private String prepareIncrementalPgStaging(Connection targetConn, TableMeta table,
                                               String targetTable, SyncContext ctx,
                                               List<String> targetNames) {
        if (!bulkMergeEnabled(ctx) || stagingLatch(ctx, targetTable).broken()) {
            return null;
        }
        String stagingKey = stagingReuseKey(ctx, targetTable);
        Long blockedUntil = stagingUnavailableUntil.get(stagingKey);
        if (blockedUntil != null && System.currentTimeMillis() < blockedUntil) {
            return null;
        }
        String reusable = reusableStagingTables.get(stagingKey);
        if (reusable != null && truncateStagingTable(targetConn, ctx, reusable)) {
            return reusable;
        }
        if (reusable != null) {
            reusableStagingTables.remove(stagingKey);
            dropStagingTableQuietly(targetConn, ctx, reusable);
        }
        String staging = createStagingTable(targetConn, ctx, targetTable, targetNames);
        if (staging == null) {
            stagingUnavailableUntil.put(stagingKey,
                    System.currentTimeMillis() + STAGING_UNAVAILABLE_TTL_MS);
            return null;
        }
        reusableStagingTables.put(stagingKey, staging);
        stagingUnavailableUntil.remove(stagingKey);
        return staging;
    }

    /**
     * Oracle non-empty-target same-instance full load: one PL/SQL block runs a page
     * {@code MERGE INTO target USING (source page) ... RETURNING pk BULK COLLECT} and
     * returns only the affected row count and maximum PK boundary. This removes the staging
     * table and second target write for Oracle full reloads.
     */
    private WriteStats trySameInstanceOracleMergeReturning(Connection targetConn,
                                                           List<Object> params, TableMeta table,
                                                           String targetTable,
                                                           SameProductCopyPlan plan,
                                                           String projected, SyncContext ctx,
                                                           PkCursor sink,
                                                           ThroughputMeter throughput,
                                                           FullLoadPathChoice pathChoice)
            throws SQLException {
        if (table == null || plan == null || ctx == null
                || ctx.effectiveTargetType() != DatabaseType.ORACLE
                || plan.pkTargetNames().size() != 1 || plan.targetNames().isEmpty()
                || hasTextPrimaryKey(table)) {
            return null;
        }
        String pkTarget = plan.pkTargetNames().get(0);
        ColumnMeta pkColumn = table.column(table.getPrimaryKeys().get(0)).orElse(null);
        if (pkColumn == null) {
            return null;
        }
        int pkJdbcType = pkColumn.getJdbcType();
        if (pkJdbcType != Types.TINYINT && pkJdbcType != Types.SMALLINT
                && pkJdbcType != Types.INTEGER && pkJdbcType != Types.BIGINT
                && pkJdbcType != Types.NUMERIC && pkJdbcType != Types.DECIMAL
                && pkJdbcType != Types.DATE && pkJdbcType != Types.TIMESTAMP) {
            return null;
        }
        SqlDialect dialect = ctx.getTargetDialect();
        String targetQualified = dialect.qualify(ctx.getTargetSchema(), targetTable);
        String columnList = plan.targetNames().stream().map(dialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String pkQuoted = dialect.quoteIdentifier(pkTarget);
        java.util.Set<String> keys = new java.util.HashSet<>();
        for (String pk : plan.pkTargetNames()) {
            keys.add(pk.toUpperCase(java.util.Locale.ROOT));
        }
        List<String> updatable = plan.targetNames().stream()
                .filter(column -> !keys.contains(column.toUpperCase(java.util.Locale.ROOT)))
                .toList();
        String updates = updatable.isEmpty()
                ? "t." + pkQuoted + " = s." + pkQuoted
                : updatable.stream()
                        .map(column -> "t." + dialect.quoteIdentifier(column) + " = s."
                                + dialect.quoteIdentifier(column))
                        .collect(java.util.stream.Collectors.joining(", "));
        String insertValues = plan.targetNames().stream()
                .map(column -> "s." + dialect.quoteIdentifier(column))
                .collect(java.util.stream.Collectors.joining(", "));
        String block = "DECLARE TYPE jync_pk_t IS TABLE OF " + targetQualified + "." + pkQuoted
                + "%TYPE; jync_pk jync_pk_t; jync_cnt NUMBER; jync_max " + targetQualified + "."
                + pkQuoted + "%TYPE; BEGIN MERGE INTO " + targetQualified + " t USING ("
                + projected + ") s ON (t." + pkQuoted + " = s." + pkQuoted + ") WHEN MATCHED"
                + " THEN UPDATE SET " + updates + " WHEN NOT MATCHED THEN INSERT ("
                + columnList + ") VALUES (" + insertValues + ") RETURNING " + pkQuoted
                + " BULK COLLECT INTO jync_pk; jync_cnt := jync_pk.COUNT;"
                + " FOR jync_i IN 1..jync_cnt LOOP IF jync_max IS NULL OR jync_pk(jync_i) >"
                + " jync_max THEN jync_max := jync_pk(jync_i); END IF; END LOOP;"
                + " ? := jync_cnt; ? := jync_max; END;";
        String blockKey = projectScope(ctx) + "|" + targetDbId(ctx) + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT);
        Long blockedUntil = sameInstanceServerCopyBlocked.get(blockKey);
        if (blockedUntil != null && System.currentTimeMillis() < blockedUntil) {
            pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_BLOCKED, null);
            return null;
        }
        int countParam = params.size() + 1;
        int maxParam = countParam + 1;
        Savepoint savepoint = null;
        boolean commitAttempted = false;
        try {
            savepoint = targetConn.setSavepoint("jync_srv_ora_merge");
            long start = System.nanoTime();
            long rows;
            Object maxPk;
            try (java.sql.CallableStatement cs = targetConn.prepareCall(block)) {
                JdbcUtil.applyQueryTimeout(cs, properties.getCopyTimeoutSeconds());
                for (int i = 0; i < params.size(); i++) {
                    JdbcRowMapper.bindParameter(cs, i + 1, params.get(i), dialect);
                }
                cs.registerOutParameter(countParam, Types.BIGINT);
                switch (pkJdbcType) {
                    case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT ->
                            cs.registerOutParameter(maxParam, Types.BIGINT);
                    case Types.NUMERIC, Types.DECIMAL ->
                            cs.registerOutParameter(maxParam, Types.NUMERIC);
                    case Types.DATE -> cs.registerOutParameter(maxParam, Types.DATE);
                    default -> cs.registerOutParameter(maxParam, Types.TIMESTAMP);
                }
                cs.execute();
                rows = cs.getLong(countParam);
                maxPk = switch (pkJdbcType) {
                    case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT ->
                            cs.getLong(maxParam);
                    case Types.NUMERIC, Types.DECIMAL -> cs.getBigDecimal(maxParam);
                    case Types.DATE -> cs.getDate(maxParam);
                    default -> cs.getTimestamp(maxParam);
                };
            }
            throughput.recordRead(0L, rows);
            long writeElapsedNanos = System.nanoTime() - start;
            ctx.requireLease();
            releaseSavepointQuietly(targetConn, savepoint);
            savepoint = null;
            commitAttempted = true;
            commitAndRecordAfterTimedWrite(targetConn, throughput, writeElapsedNanos);
            sink.values.clear();
            if (rows > 0 && maxPk != null) {
                sink.values.add(maxPk);
            }
            WriteStats stats = new WriteStats();
            stats.read = rows;
            stats.inserted = rows;
            pathChoice.hitServer("merge-returning");
            throughput.logSummary(stats.changedRows());
            String noticeKey = projectScope(ctx) + ":" + table.getName();
            if (pgCopyPassthroughNotices.add(noticeKey)) {
                log.info("Full load of {} uses same-instance server-side MERGE ... RETURNING"
                        + " directly ({} -> {})", table.getName(), ctx.effectiveSourceType(),
                        ctx.effectiveTargetType());
            }
            return stats;
        } catch (Exception e) {
            if (savepoint != null) {
                rollbackToSavepointQuietly(targetConn, savepoint);
            }
            if (e instanceof StopRequestedException || e instanceof LockLostException
                    || e instanceof PoolContentionException) {
                if (commitAttempted) {
                    throw (RuntimeException) e;
                }
                rollbackQuietly(targetConn);
                throw (RuntimeException) e;
            }
            if (!commitAttempted) {
                sameInstanceServerCopyBlocked.put(blockKey,
                        System.currentTimeMillis() + GUARD_VERDICT_TTL_MS);
                pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_PRE_COMMIT_FALLBACK,
                        shortError(e));
                log.debug("Oracle server-side MERGE RETURNING load of {} unavailable ({});"
                        + " falling back", table.getName(), e.toString());
                return null;
            }
            if (e instanceof SQLException sqlError) {
                throw sqlError;
            }
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new SQLException("Oracle same-instance MERGE RETURNING failed: " + e, e);
        }
    }

    /**
     * MariaDB non-empty-target same-instance full load: MariaDB supports multi-row
     * {@code INSERT ... SELECT ... ON DUPLICATE KEY UPDATE ... RETURNING}, so the page can
     * upsert directly into the target and return its PK boundary without a staging table.
     */
    private WriteStats trySameInstanceMariaDbReturning(Connection targetConn,
                                                       List<Object> params, TableMeta table,
                                                       String targetTable,
                                                       SameProductCopyPlan plan,
                                                       String projected, SyncContext ctx,
                                                       PkCursor sink,
                                                       ThroughputMeter throughput,
                                                       FullLoadPathChoice pathChoice)
            throws SQLException {
        if (table == null || plan == null || ctx == null
                || ctx.effectiveTargetType() != DatabaseType.MARIADB
                || plan.pkTargetNames().size() != 1 || plan.targetNames().isEmpty()
                || hasTextPrimaryKey(table)) {
            return null;
        }
        ColumnMeta pkColumn = table.column(table.getPrimaryKeys().get(0)).orElse(null);
        if (pkColumn == null) {
            return null;
        }
        int pkJdbcType = pkColumn.getJdbcType();
        if (pkjdbcTypeUnsupported(pkJdbcType)) {
            return null;
        }
        SqlDialect dialect = ctx.getTargetDialect();
        String targetQualified = dialect.qualify(ctx.getTargetSchema(), targetTable);
        String columnList = plan.targetNames().stream().map(dialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String pkQuoted = dialect.quoteIdentifier(plan.pkTargetNames().get(0));
        java.util.Set<String> keys = new java.util.HashSet<>();
        for (String pk : plan.pkTargetNames()) {
            keys.add(pk.toUpperCase(java.util.Locale.ROOT));
        }
        List<String> updatable = plan.targetNames().stream()
                .filter(column -> !keys.contains(column.toUpperCase(java.util.Locale.ROOT)))
                .toList();
        String updates = updatable.isEmpty()
                ? pkQuoted + " = VALUES(" + pkQuoted + ")"
                : updatable.stream()
                        .map(column -> dialect.quoteIdentifier(column) + " = VALUES("
                                + dialect.quoteIdentifier(column) + ")")
                        .collect(java.util.stream.Collectors.joining(", "));
        String sql = "INSERT INTO " + targetQualified + " (" + columnList + ") " + projected
                + " ON DUPLICATE KEY UPDATE " + updates + " RETURNING " + pkQuoted;
        Savepoint savepoint = null;
        boolean commitAttempted = false;
        try {
            savepoint = targetConn.setSavepoint("jync_srv_maria");
            long start = System.nanoTime();
            long rows = 0L;
            Object maxPk = null;
            try (PreparedStatement ps = targetConn.prepareStatement(sql)) {
                JdbcUtil.applyQueryTimeout(ps, properties.getCopyTimeoutSeconds());
                for (int i = 0; i < params.size(); i++) {
                    JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), dialect);
                }
                try (ResultSet rs = ps.executeQuery()) {
                    ResultSetMetaData md = rs.getMetaData();
                    while (rs.next()) {
                        rows++;
                        Object value = JdbcRowMapper.readValue(rs, 1, md.getColumnType(1),
                                md.getColumnTypeName(1), ctx.effectiveSourceType());
                        if (value != null && (maxPk == null || comparePk(value, maxPk) > 0)) {
                            maxPk = value;
                        }
                    }
                }
            }
            throughput.recordRead(0L, rows);
            long writeElapsedNanos = System.nanoTime() - start;
            ctx.requireLease();
            releaseSavepointQuietly(targetConn, savepoint);
            savepoint = null;
            commitAttempted = true;
            commitAndRecordAfterTimedWrite(targetConn, throughput, writeElapsedNanos);
            sink.values.clear();
            if (rows > 0 && maxPk != null) {
                sink.values.add(maxPk);
            }
            WriteStats stats = new WriteStats();
            stats.read = rows;
            stats.inserted = rows;
            pathChoice.hitServer("on-duplicate-key");
            throughput.logSummary(stats.changedRows());
            String noticeKey = projectScope(ctx) + ":" + table.getName();
            if (pgCopyPassthroughNotices.add(noticeKey)) {
                log.info("Full load of {} uses same-instance server-side INSERT ... ON DUPLICATE"
                        + " KEY UPDATE ... RETURNING directly ({} -> {})", table.getName(),
                        ctx.effectiveSourceType(), ctx.effectiveTargetType());
            }
            return stats;
        } catch (Exception e) {
            if (savepoint != null) {
                rollbackToSavepointQuietly(targetConn, savepoint);
            }
            if (e instanceof StopRequestedException || e instanceof LockLostException
                    || e instanceof PoolContentionException) {
                if (commitAttempted) {
                    throw (RuntimeException) e;
                }
                rollbackQuietly(targetConn);
                throw (RuntimeException) e;
            }
            if (!commitAttempted) {
                log.debug("MariaDB direct upsert of {} unavailable ({}); falling back",
                        table.getName(), e.toString());
                return null;
            }
            if (e instanceof SQLException sqlError) {
                throw sqlError;
            }
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new SQLException("MariaDB same-instance direct upsert failed: " + e, e);
        }
    }

    private static boolean pkjdbcTypeUnsupported(int jdbcType) {
        return jdbcType != Types.TINYINT && jdbcType != Types.SMALLINT
                && jdbcType != Types.INTEGER && jdbcType != Types.BIGINT
                && jdbcType != Types.NUMERIC && jdbcType != Types.DECIMAL
                && jdbcType != Types.DATE && jdbcType != Types.TIMESTAMP;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static int comparePk(Object left, Object right) {
        if (left instanceof Number ln && right instanceof Number rn) {
            return new java.math.BigDecimal(ln.toString())
                    .compareTo(new java.math.BigDecimal(rn.toString()));
        }
        if (left instanceof Comparable comparable && right != null
                && left.getClass().isInstance(right)) {
            return comparable.compareTo(right);
        }
        return String.valueOf(left).compareTo(String.valueOf(right));
    }

    /**
     * Oracle/MySQL-family/Yashan/DM empty-target full-load direct write: the page runs as
     * one server-side INSERT ... SELECT straight into the target, and the chunk boundary is
     * read back from the target within the page's PK scope (the source page's lower/upper
     * key edges). Empty targets therefore skip the staging table and its second write. A
     * pre-commit failure falls back to the established staged path; the target boundary
     * scope is only valid because insertFirst confirmed the target was empty and parallel
     * workers own disjoint key ranges.
     */
    private WriteStats trySameInstanceEmptyTargetDirect(Connection targetConn,
                                                        List<Object> params, TableMeta table,
                                                        String targetTable,
                                                        SameProductCopyPlan plan,
                                                        String projected, SyncContext ctx,
                                                        boolean insertFirst, PkCursor sink,
                                                        ThroughputMeter throughput,
                                                        FullLoadPathChoice pathChoice,
                                                        PageKeyScope pageScope)
            throws SQLException {
        if (!insertFirst || !insertFirstSafe(table, plan, ctx, sink, pageScope)) {
            return null;
        }
        DatabaseType targetType = ctx.effectiveTargetType();
        boolean oracleFamily = targetType.getFamily() == DatabaseType.DialectFamily.ORACLE;
        boolean mysqlFamily = targetType.getFamily() == DatabaseType.DialectFamily.MYSQL;
        if (!oracleFamily && !mysqlFamily) {
            return null;
        }
        if (hasTextPrimaryKey(table)) {
            if (oracleFamily) {
                pathChoice.skip(FullLoadPathStats.Reason.TEXT_PRIMARY_KEY, null);
                return null;
            }
            if (!sameInstanceTextPkCollationSafe(targetConn, table, targetTable, targetTable,
                    null, ctx, plan.pkTargetNames())) {
                pathChoice.skip(FullLoadPathStats.Reason.TEXT_PRIMARY_KEY, null);
                return null;
            }
        }
        String blockKey = projectScope(ctx) + "|" + targetDbId(ctx) + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT);
        Long blockedUntil = sameInstanceDirectEmptyBlocked.get(blockKey);
        if (blockedUntil != null && System.currentTimeMillis() < blockedUntil) {
            return null;
        }
        Long serverBlockedUntil = sameInstanceServerCopyBlocked.get(blockKey);
        if (serverBlockedUntil != null && System.currentTimeMillis() < serverBlockedUntil) {
            return null;
        }
        SqlDialect dialect = ctx.getTargetDialect();
        String targetQualified = dialect.qualify(ctx.getTargetSchema(), targetTable);
        String columnList = plan.targetNames().stream().map(dialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String pkList = plan.pkTargetNames().stream().map(dialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String pkDescending = plan.pkTargetNames().stream()
                .map(column -> dialect.quoteIdentifier(column) + " DESC")
                .collect(java.util.stream.Collectors.joining(", "));
        List<Object> boundParams = new ArrayList<>();
        String predicate = KeysetChunker.rangePredicate(dialect, plan.pkTargetNames(),
                pageScope.lowerExclusive(), pageScope.upperInclusive(), boundParams,
                plan.pkTypeNames());
        String insertSql = "INSERT INTO " + targetQualified + " (" + columnList + ") "
                + projected;
        Savepoint savepoint = null;
        boolean commitAttempted = false;
        try {
            savepoint = targetConn.setSavepoint("jync_srv_empty");
            long start = System.nanoTime();
            int affected;
            try (PreparedStatement ps = targetConn.prepareStatement(insertSql)) {
                JdbcUtil.applyQueryTimeout(ps, properties.getCopyTimeoutSeconds());
                for (int i = 0; i < params.size(); i++) {
                    JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), dialect);
                }
                affected = ps.executeUpdate();
            }
            if (affected < 0) {
                throw new SQLException("target reported unknown row count for direct insert");
            }
            long rows = affected;
            List<Object> lastPk = null;
            if (rows > 0) {
                StringBuilder boundarySql = new StringBuilder("SELECT ").append(pkList)
                        .append(" FROM ").append(targetQualified);
                if (!predicate.isEmpty()) {
                    boundarySql.append(" WHERE ").append(predicate);
                }
                boundarySql.append(" ORDER BY ").append(pkDescending);
                String paged = dialect.getPaginationSql(boundarySql.toString(), 0, 1);
                try (PreparedStatement ps = targetConn.prepareStatement(paged)) {
                    JdbcUtil.applyQueryTimeout(ps, properties.getCopyTimeoutSeconds());
                    for (int i = 0; i < boundParams.size(); i++) {
                        JdbcRowMapper.bindParameter(ps, i + 1, boundParams.get(i), dialect);
                    }
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) {
                            ResultSetMetaData md = rs.getMetaData();
                            lastPk = new ArrayList<>(plan.pkTargetNames().size());
                            for (int i = 0; i < plan.pkTargetNames().size(); i++) {
                                lastPk.add(JdbcRowMapper.readValue(rs, i + 1,
                                        md.getColumnType(i + 1), md.getColumnTypeName(i + 1),
                                        ctx.effectiveSourceType()));
                            }
                        }
                    }
                }
                if (lastPk == null) {
                    throw new SQLException("inserted rows have no target PK boundary in page"
                            + " scope");
                }
            }
            throughput.recordRead(0L, rows);
            long writeElapsedNanos = System.nanoTime() - start;
            ctx.requireLease();
            releaseSavepointQuietly(targetConn, savepoint);
            savepoint = null;
            commitAttempted = true;
            commitAndRecordAfterTimedWrite(targetConn, throughput, writeElapsedNanos);
            sink.values.clear();
            if (lastPk != null) {
                sink.values.addAll(lastPk);
            }
            WriteStats stats = new WriteStats();
            stats.read = rows;
            stats.inserted = rows;
            pathChoice.hitServer("empty-direct-insert");
            throughput.logSummary(stats.changedRows());
            String noticeKey = projectScope(ctx) + ":directempty:" + table.getName();
            if (pgCopyPassthroughNotices.add(noticeKey)) {
                log.info("Full load of {} uses same-instance empty-target direct INSERT ..."
                        + " SELECT ({} -> {})", table.getName(),
                        ctx.effectiveSourceType(), targetType);
            }
            return stats;
        } catch (Exception e) {
            if (savepoint != null) {
                rollbackToSavepointQuietly(targetConn, savepoint);
            }
            if (e instanceof StopRequestedException || e instanceof LockLostException
                    || e instanceof PoolContentionException) {
                if (commitAttempted) {
                    throw (RuntimeException) e;
                }
                rollbackQuietly(targetConn);
                throw (RuntimeException) e;
            }
            if (!commitAttempted) {
                sameInstanceDirectEmptyBlocked.put(blockKey,
                        System.currentTimeMillis() + GUARD_VERDICT_TTL_MS);
                log.debug("Empty-target direct load of {} unavailable ({}); using staging",
                        table.getName(), e.toString());
                return null;
            }
            if (e instanceof SQLException sql) {
                throw sql;
            }
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new SQLException("same-instance empty-target direct load failed: " + e, e);
        }
    }

    private boolean insertFirstSafe(TableMeta table, SameProductCopyPlan plan, SyncContext ctx,
                                    PkCursor sink, PageKeyScope pageScope) {
        return table != null && plan != null && ctx != null && sink != null
                && pageScope != null && plan.pkTargetNames() != null
                && !plan.pkTargetNames().isEmpty();
    }

    /**
     * DM empty-target full load: a single-column non-text PK lets one PL/SQL block run the
     * page INSERT ... SELECT and return only the row count and max PK boundary. This avoids
     * the staging table + second target insert that the generic server-side path uses.
     */
    private WriteStats trySameInstanceDmReturning(Connection targetConn, List<Object> params,
                                                  TableMeta table, String targetTable,
                                                  SameProductCopyPlan plan, String projected,
                                                  SyncContext ctx, boolean insertFirst,
                                                  PkCursor sink, ThroughputMeter throughput,
                                                  FullLoadPathChoice pathChoice)
            throws SQLException {
        if (!insertFirst || table == null || plan == null || plan.pkTargetNames().size() != 1
                || hasTextPrimaryKey(table) || ctx == null
                || ctx.effectiveTargetType() != DatabaseType.DM) {
            return null;
        }
        String pkTarget = plan.pkTargetNames().get(0);
        ColumnMeta pkColumn = table.column(table.getPrimaryKeys().get(0)).orElse(null);
        if (pkColumn == null) {
            return null;
        }
        int pkJdbcType = pkColumn.getJdbcType();
        if (pkJdbcType != Types.TINYINT && pkJdbcType != Types.SMALLINT
                && pkJdbcType != Types.INTEGER && pkJdbcType != Types.BIGINT
                && pkJdbcType != Types.NUMERIC && pkJdbcType != Types.DECIMAL
                && pkJdbcType != Types.DATE && pkJdbcType != Types.TIMESTAMP) {
            return null;
        }
        SqlDialect dialect = ctx.getTargetDialect();
        String targetQualified = dialect.qualify(ctx.getTargetSchema(), targetTable);
        String columnList = plan.targetNames().stream().map(dialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String pkQuoted = dialect.quoteIdentifier(pkTarget);
        String block = "DECLARE TYPE jync_pk_t IS TABLE OF " + targetQualified + "." + pkQuoted
                + "%TYPE; jync_pk jync_pk_t; jync_cnt NUMBER; jync_max " + targetQualified + "."
                + pkQuoted + "%TYPE; BEGIN INSERT INTO " + targetQualified + " (" + columnList
                + ") " + projected + " RETURNING " + pkQuoted
                + " BULK COLLECT INTO jync_pk; jync_cnt := jync_pk.COUNT;"
                + " FOR jync_i IN 1..jync_cnt LOOP IF jync_max IS NULL OR jync_pk(jync_i) >"
                + " jync_max THEN jync_max := jync_pk(jync_i); END IF; END LOOP;"
                + " ? := jync_cnt; ? := jync_max; END;";
        String blockKey = projectScope(ctx) + "|" + targetDbId(ctx) + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT);
        Long blockedUntil = sameInstanceServerCopyBlocked.get(blockKey);
        if (blockedUntil != null && System.currentTimeMillis() < blockedUntil) {
            pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_BLOCKED, null);
            return null;
        }
        int countParam = params.size() + 1;
        int maxParam = countParam + 1;
        Savepoint savepoint = null;
        boolean commitAttempted = false;
        try {
            savepoint = targetConn.setSavepoint("jync_srv_dm");
            long start = System.nanoTime();
            long rows;
            Object maxPk;
            try (java.sql.CallableStatement cs = targetConn.prepareCall(block)) {
                JdbcUtil.applyQueryTimeout(cs, properties.getCopyTimeoutSeconds());
                for (int i = 0; i < params.size(); i++) {
                    JdbcRowMapper.bindParameter(cs, i + 1, params.get(i), dialect);
                }
                cs.registerOutParameter(countParam, Types.BIGINT);
                switch (pkJdbcType) {
                    case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT ->
                            cs.registerOutParameter(maxParam, Types.BIGINT);
                    case Types.NUMERIC, Types.DECIMAL ->
                            cs.registerOutParameter(maxParam, Types.NUMERIC);
                    case Types.DATE -> cs.registerOutParameter(maxParam, Types.DATE);
                    default -> cs.registerOutParameter(maxParam, Types.TIMESTAMP);
                }
                cs.execute();
                rows = cs.getLong(countParam);
                maxPk = switch (pkJdbcType) {
                    case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT ->
                            cs.getLong(maxParam);
                    case Types.NUMERIC, Types.DECIMAL -> cs.getBigDecimal(maxParam);
                    case Types.DATE -> cs.getDate(maxParam);
                    default -> cs.getTimestamp(maxParam);
                };
            }
            throughput.recordRead(0L, rows);
            long writeElapsedNanos = System.nanoTime() - start;
            ctx.requireLease();
            releaseSavepointQuietly(targetConn, savepoint);
            savepoint = null;
            commitAttempted = true;
            commitAndRecordAfterTimedWrite(targetConn, throughput, writeElapsedNanos);
            sink.values.clear();
            if (rows > 0 && maxPk != null) {
                sink.values.add(maxPk);
            }
            WriteStats stats = new WriteStats();
            stats.read = rows;
            stats.inserted = rows;
            pathChoice.hitServer("insert-select-returning");
            throughput.logSummary(stats.changedRows());
            String noticeKey = projectScope(ctx) + ":" + table.getName();
            if (pgCopyPassthroughNotices.add(noticeKey)) {
                log.info("Full load of {} uses same-instance server-side INSERT ... SELECT ..."
                        + " RETURNING directly ({} -> {})", table.getName(),
                        ctx.effectiveSourceType(), ctx.effectiveTargetType());
            }
            return stats;
        } catch (Exception e) {
            if (savepoint != null) {
                rollbackToSavepointQuietly(targetConn, savepoint);
            }
            if (e instanceof StopRequestedException || e instanceof LockLostException
                    || e instanceof PoolContentionException) {
                if (commitAttempted) {
                    throw (RuntimeException) e;
                }
                rollbackQuietly(targetConn);
                throw (RuntimeException) e;
            }
            if (!commitAttempted) {
                sameInstanceServerCopyBlocked.put(blockKey,
                        System.currentTimeMillis() + GUARD_VERDICT_TTL_MS);
                pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_PRE_COMMIT_FALLBACK,
                        shortError(e));
                log.debug("DM server-side RETURNING load of {} unavailable ({}); falling back",
                        table.getName(), e.toString());
                return null;
            }
            if (e instanceof SQLException sql) {
                throw sql;
            }
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new SQLException("DM same-instance server-side RETURNING failed: " + e, e);
        }
    }

    /**
     * Same-instance incremental server-side DML: the window's source SELECT and target upsert
     * run as one statement on the target connection, so row payloads never cross the JVM or
     * network. Returns null when the shape is ineligible or a pre-commit failure needs the
     * standard batched writer.
     */
    private WriteStats trySameInstanceIncrementalServerCopy(Connection sourceConn,
                                                            Connection targetConn,
                                                            String windowSql,
                                                            List<Object> params,
                                                            TableMeta table,
                                                            String targetTable,
                                                            CursorStrategy strategy,
                                                            SyncContext ctx) throws SQLException {
        if (sourceConn == null || targetConn == null || table == null || ctx == null
                || ctx.getConfig() == null || ctx.getSourceConfig() == null
                || ctx.getTargetConfig() == null || windowSql == null || !table.hasPrimaryKey()
                || !windowSql.startsWith("SELECT * ")) {
            return null;
        }
        DatabaseType sourceType = ctx.effectiveSourceType();
        DatabaseType targetType = ctx.effectiveTargetType();
        if (sourceType != targetType || !sameInstanceFamilySupported(targetType)
                || !properties.isSameInstanceServerBaseline()
                || !ColumnCleanser.forTable(ctx.getConfig(), table.getName()).isNoOp()
                || sameInstanceEndpointSkipReason(ctx) != null
                || sourceAndTargetSameTable(ctx, table, targetTable)) {
            return null;
        }
        String blockKey = projectScope(ctx) + "|" + targetDbId(ctx) + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT);
        Long blockedUntil = sameInstanceServerCopyBlocked.get(blockKey);
        if (blockedUntil != null && System.currentTimeMillis() < blockedUntil) {
            return null;
        }
        if (!sameDatabaseInstance(sourceConn, targetConn, ctx)) {
            return null;
        }
        boolean generic = targetType.getFamily() != DatabaseType.DialectFamily.POSTGRES;
        SameProductCopyPlan plan = cachedServerCopyPlan(targetConn, table, targetTable, ctx,
                table.getPrimaryKeys(), sourceType, targetType, generic);
        if (plan == null) {
            return null;
        }
        String projected = projectSelectStar(windowSql,
                projectionWithTargetAliases(ctx, plan));
        if (projected == null) {
            return null;
        }
        SqlDialect targetDialect = ctx.getTargetDialect();
        String targetQualified = targetDialect.qualify(ctx.getTargetSchema(), targetTable);
        String columnList = plan.targetNames().stream().map(targetDialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String pkList = plan.pkTargetNames().stream().map(targetDialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        java.util.Set<String> keys = new java.util.HashSet<>();
        for (String pk : plan.pkTargetNames()) {
            keys.add(pk.toUpperCase(java.util.Locale.ROOT));
        }
        List<String> updatable = plan.targetNames().stream()
                .filter(column -> !keys.contains(column.toUpperCase(java.util.Locale.ROOT)))
                .toList();
        String sql;
        boolean mysqlFamily = targetDialect.family() == DatabaseType.DialectFamily.MYSQL;
        if (targetDialect.family() == DatabaseType.DialectFamily.POSTGRES
                && targetDialect.supportsOnConflictUpsert()) {
            String updates = updatable.stream()
                    .map(column -> targetDialect.quoteIdentifier(column) + " = EXCLUDED."
                            + targetDialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(", "));
            if (updatable.isEmpty()) {
                sql = "INSERT INTO " + targetQualified + " (" + columnList + ") " + projected
                        + " ON CONFLICT (" + pkList + ") DO NOTHING";
            } else {
                String guard = stagingChangeGuard(updatable, targetDialect, "jync_inc_t",
                        "EXCLUDED");
                sql = "INSERT INTO " + targetQualified + " AS jync_inc_t (" + columnList + ") "
                        + projected + " ON CONFLICT (" + pkList + ") DO UPDATE SET " + updates
                        + (targetDialect.supportsUpsertGuard() && guard != null
                                ? " WHERE " + guard : "");
            }
        } else if (targetDialect.family() == DatabaseType.DialectFamily.ORACLE
                || targetDialect.family() == DatabaseType.DialectFamily.POSTGRES) {
            String on = plan.pkTargetNames().stream()
                    .map(column -> "t." + targetDialect.quoteIdentifier(column) + " = s."
                            + targetDialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(" AND "));
            String updates = updatable.stream()
                    .map(column -> "t." + targetDialect.quoteIdentifier(column) + " = s."
                            + targetDialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(", "));
            String insertValues = plan.targetNames().stream()
                    .map(column -> "s." + targetDialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(", "));
            StringBuilder merge = new StringBuilder("MERGE INTO ").append(targetQualified)
                    .append(" t USING (").append(projected).append(") s ON (").append(on)
                    .append(')');
            if (!updates.isEmpty()) {
                merge.append(" WHEN MATCHED THEN UPDATE SET ").append(updates);
                String guard = stagingChangeGuard(updatable, targetDialect, "t", "s");
                if (guard != null) {
                    merge.append(" WHERE ").append(guard);
                }
            }
            merge.append(" WHEN NOT MATCHED THEN INSERT (").append(columnList)
                    .append(") VALUES (").append(insertValues).append(')');
            sql = merge.toString();
        } else if (targetDialect.family() == DatabaseType.DialectFamily.SQLSERVER) {
            String on = plan.pkTargetNames().stream()
                    .map(column -> "t." + targetDialect.quoteIdentifier(column) + " = s."
                            + targetDialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(" AND "));
            String updates = updatable.stream()
                    .map(column -> "t." + targetDialect.quoteIdentifier(column) + " = s."
                            + targetDialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(", "));
            String insertValues = plan.targetNames().stream()
                    .map(column -> "s." + targetDialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(", "));
            StringBuilder merge = new StringBuilder("MERGE INTO ").append(targetQualified)
                    .append(" AS t USING (").append(projected).append(") AS s ON (")
                    .append(on).append(')');
            if (!updates.isEmpty()) {
                merge.append(" WHEN MATCHED");
                String guard = stagingChangeGuard(updatable, targetDialect, "t", "s");
                if (guard != null) {
                    merge.append(" AND ").append(guard);
                }
                merge.append(" THEN UPDATE SET ").append(updates);
            }
            merge.append(" WHEN NOT MATCHED THEN INSERT (").append(columnList)
                    .append(") VALUES (").append(insertValues).append(");");
            sql = merge.toString();
        } else if (mysqlFamily) {
            String updates = updatable.stream()
                    .map(column -> targetDialect.quoteIdentifier(column) + " = VALUES("
                            + targetDialect.quoteIdentifier(column) + ")")
                    .collect(java.util.stream.Collectors.joining(", "));
            String tail;
            if (updates.isEmpty()) {
                String firstKey = targetDialect.quoteIdentifier(plan.pkTargetNames().get(0));
                tail = " ON DUPLICATE KEY UPDATE " + firstKey + " = " + firstKey;
            } else {
                tail = " ON DUPLICATE KEY UPDATE " + updates;
            }
            sql = "INSERT INTO " + targetQualified + " (" + columnList + ") " + projected + tail;
        } else {
            return null;
        }
        String identityOn = null;
        String identityOff = null;
        if (targetDialect.getSetIdentityInsertSql(ctx.getTargetSchema(), targetTable, true)
                != null) {
            java.util.Map<String, String> identities =
                    identityCastTypesCached(targetConn, ctx, targetTable);
            boolean hasIdentity = identities != null
                    ? table.getColumns().stream().map(ColumnMeta::getName).anyMatch(name ->
                            identities.keySet().stream().anyMatch(id -> id.equalsIgnoreCase(name)))
                    : table.getColumns().stream().anyMatch(ColumnMeta::isAutoIncrement);
            if (hasIdentity) {
                identityOn = targetDialect.getSetIdentityInsertSql(ctx.getTargetSchema(),
                        targetTable, true);
                identityOff = targetDialect.getSetIdentityInsertSql(ctx.getTargetSchema(),
                        targetTable, false);
            }
        }
        // Read the window row count BEFORE the server-side DML runs. Counting afterwards
        // can include rows committed between the DML's snapshot and the count: a late row
        // not written by the DML could push the count over the safety-lag cap and suppress
        // the cursor rewind, making that row invisible forever.
        long lagCap = properties.getSafetyLagMaxRows();
        long preCount = -1L;
        if (lagCap > 0 && !bookkeepingCountWouldScan(sourceConn, table, strategy, ctx,
                "incremental window count")) {
            try {
                preCount = countIncrementalWindow(sourceConn, windowSql, params,
                        ctx.getSourceDialect());
            } catch (SQLException | RuntimeException countFailed) {
                log.debug("Could not count incremental window of {} for read stats: {}",
                        table.getName(), countFailed.toString());
            }
        }
        boolean originalAutoCommit = targetConn.getAutoCommit();
        Savepoint savepoint = null;
        boolean commitAttempted = false;
        boolean armed = false;
        try {
            targetConn.setAutoCommit(false);
            if (identityOn != null) {
                try (Statement st = targetConn.createStatement()) {
                    st.execute(identityOn);
                }
                armed = true;
            }
            savepoint = targetConn.setSavepoint("jync_srv_inc");
            long start = System.nanoTime();
            long affected;
            try (PreparedStatement ps = targetConn.prepareStatement(sql)) {
                JdbcUtil.applyQueryTimeout(ps, properties.getCopyTimeoutSeconds());
                for (int i = 0; i < params.size(); i++) {
                    JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), targetDialect);
                }
                affected = ps.executeUpdate();
            }
            // Read rows and changed rows are different numbers on every product: a
            // replayed unchanged row still counts as read (the safety-lag cap keys off it)
            // while affected reports zero. Count only when the count can change the cap
            // decision (bounded window) and do it on the source connection, so a target
            // account without SELECT on the source schema cannot roll back a successful DML.
            long rawChanged = Math.max(0L, affected);
            long rows = preCount >= 0 ? preCount : rawChanged;
            long changed = Math.min(rows, rawChanged);
            long elapsed = System.nanoTime() - start;
            releaseSavepointQuietly(targetConn, savepoint);
            savepoint = null;
            ctx.requireLease();
            commitAttempted = true;
            targetConn.commit();
            WriteStats stats = new WriteStats();
            stats.read = rows;
            stats.unclassified = changed;
            String noticeKey = projectScope(ctx) + ":incserver:" + table.getName();
            if (incrementalServerCopyNotices.add(noticeKey)) {
                log.info("Incremental window of {} uses same-instance server-side DML directly"
                        + " ({} -> {}, {} row(s) in {} ms)", table.getName(), sourceType,
                        targetType, rows, elapsed / 1_000_000L);
            }
            return stats;
        } catch (Exception e) {
            if (savepoint != null) {
                rollbackToSavepointQuietly(targetConn, savepoint);
            }
            if (e instanceof StopRequestedException || e instanceof LockLostException
                    || e instanceof PoolContentionException) {
                if (!commitAttempted) {
                    rollbackQuietly(targetConn);
                }
                throw (RuntimeException) e;
            }
            if (!commitAttempted) {
                sameInstanceServerCopyBlocked.put(blockKey,
                        System.currentTimeMillis() + GUARD_VERDICT_TTL_MS);
                log.debug("Same-instance incremental server-side DML for {} unavailable ({});"
                        + " falling back to batched writer", table.getName(), e.toString());
                return null;
            }
            if (e instanceof SQLException sqlError) {
                throw sqlError;
            }
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new SQLException("same-instance incremental server-side DML failed: " + e, e);
        } finally {
            if (armed && identityOff != null) {
                try (Statement st = targetConn.createStatement()) {
                    st.execute(identityOff);
                } catch (SQLException | RuntimeException e) {
                    log.debug("Could not disable IDENTITY_INSERT for {}: {}", targetTable,
                            e.toString());
                }
            }
            restoreTargetAutoCommit(targetConn, originalAutoCommit);
        }
    }

    private long countIncrementalWindow(Connection targetConn, String windowSql,
                                        List<Object> params, SqlDialect dialect)
            throws SQLException {
        String countSql = "SELECT COUNT(*) " + windowSql.substring(8);
        try (PreparedStatement ps = targetConn.prepareStatement(countSql)) {
            JdbcUtil.applyQueryTimeout(ps, properties.getQueryTimeoutSeconds());
            for (int i = 0; i < params.size(); i++) {
                JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), dialect);
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    /**
     * Same-instance server-side full-load dispatch for the non-PostgreSQL families. All row
     * payloads stay inside the database; only the page's row count and last PK boundary come
     * back to Java for the chunk checkpoint.
     */
    private WriteStats trySameInstanceFamilyServerCopy(Connection sourceConn,
                                                       Connection targetConn, String selectSql,
                                                       List<Object> params, TableMeta table,
                                                       String targetTable, SyncContext ctx,
                                                       List<String> pkColumns,
                                                       boolean insertFirst,
                                                       boolean bulkMergeEligible, PkCursor sink,
                                                       ThroughputMeter throughput,
                                                       FullLoadPathChoice pathChoice,
                                                       String identityOn, PageKeyScope pageScope)
            throws SQLException {
        if (sourceConn == null || targetConn == null || table == null || ctx == null
                || ctx.getConfig() == null || ctx.getSourceConfig() == null
                || ctx.getTargetConfig() == null || sink == null || selectSql == null
                || pkColumns == null || pkColumns.isEmpty() || !table.hasPrimaryKey()) {
            return null;
        }
        DatabaseType sourceType = ctx.effectiveSourceType();
        DatabaseType targetType = ctx.effectiveTargetType();
        if (sourceType == DatabaseType.POSTGRESQL || sourceType == DatabaseType.KINGBASE) {
            return null; // existing PG/Kingbase path owns these products
        }
        if (!sameInstanceFamilySupported(targetType)) {
            return null;
        }
        if (sourceType != targetType) {
            pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_TYPE_MISMATCH, null);
            return null;
        }
        if (!properties.isSameInstanceServerBaseline()) {
            pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_DISABLED, null);
            return null;
        }
        if (!ColumnCleanser.forTable(ctx.getConfig(), table.getName()).isNoOp()) {
            pathChoice.skip(FullLoadPathStats.Reason.COLUMN_CLEANSER, null);
            return null;
        }
        if (sourceAndTargetSameTable(ctx, table, targetTable)) {
            pathChoice.skip(FullLoadPathStats.Reason.SAME_TABLE, null);
            return null;
        }
        FullLoadPathStats.Reason endpointSkip = sameInstanceEndpointSkipReason(ctx);
        if (endpointSkip != null) {
            pathChoice.skip(endpointSkip, null);
            return null;
        }
        if (!sameDatabaseInstance(sourceConn, targetConn, ctx)) {
            pathChoice.skip(FullLoadPathStats.Reason.INSTANCE_MISMATCH, null);
            return null;
        }
        if (targetType.getFamily() == DatabaseType.DialectFamily.SQLSERVER) {
            return trySameInstanceSqlServerOutput(sourceConn, targetConn, selectSql, params,
                    table, targetTable, ctx, pkColumns, insertFirst, bulkMergeEligible, sink,
                    throughput, pathChoice, identityOn);
        }
        return trySameInstanceStagedServerCopy(sourceConn, targetConn, selectSql, params, table,
                targetTable, ctx, pkColumns, insertFirst, bulkMergeEligible, sink,
                throughput, pathChoice, pageScope);
    }

    private SameProductCopyPlan serverCopyPlanForFamily(Connection targetConn, TableMeta table,
                                                        String targetTable, SyncContext ctx,
                                                        List<String> pkColumns,
                                                        DatabaseType sourceType,
                                                        DatabaseType targetType,
                                                        FullLoadPathChoice pathChoice) {
        boolean generic = targetType.getFamily() != DatabaseType.DialectFamily.POSTGRES;
        SameProductCopyPlan plan = cachedServerCopyPlan(targetConn, table, targetTable, ctx,
                pkColumns, sourceType, targetType, generic);
        if (plan == null) {
            pathChoice.skip(FullLoadPathStats.Reason.COPY_PLAN_UNSUPPORTED, null);
        }
        return plan;
    }

    private String prepareSameInstanceStagingTable(Connection targetConn, TableMeta table,
                                                   String targetTable, SyncContext ctx,
                                                   List<String> targetNames, boolean insertFirst,
                                                   boolean bulkMergeEligible,
                                                   FullLoadPathChoice pathChoice) {
        if (!insertFirst && (!bulkMergeEligible || !bulkMergeEnabled(ctx)
                || (properties.getBulkMergeMinRows() > 0
                    && table.getApproximateRowCount() != null
                    && table.getApproximateRowCount() < properties.getBulkMergeMinRows())
                || stagingLatch(ctx, targetTable).broken())) {
            pathChoice.skip(FullLoadPathStats.Reason.STAGING_UNAVAILABLE, null);
            return null;
        }
        String stagingKey = stagingReuseKey(ctx, targetTable);
        Long blockedUntil = stagingUnavailableUntil.get(stagingKey);
        if (blockedUntil != null && System.currentTimeMillis() < blockedUntil) {
            pathChoice.skip(FullLoadPathStats.Reason.STAGING_UNAVAILABLE, null);
            return null;
        }
        String reusable = reusableStagingTables.get(stagingKey);
        if (reusable != null && truncateStagingTable(targetConn, ctx, reusable)) {
            return reusable;
        }
        if (reusable != null) {
            reusableStagingTables.remove(stagingKey);
            dropStagingTableQuietly(targetConn, ctx, reusable);
        }
        String stagingTable = createStagingTable(targetConn, ctx, targetTable, targetNames);
        if (stagingTable == null) {
            stagingUnavailableUntil.put(stagingKey,
                    System.currentTimeMillis() + STAGING_UNAVAILABLE_TTL_MS);
            pathChoice.skip(FullLoadPathStats.Reason.STAGING_UNAVAILABLE, null);
            return null;
        }
        reusableStagingTables.put(stagingKey, stagingTable);
        stagingUnavailableUntil.remove(stagingKey);
        return stagingTable;
    }

    /**
     * MySQL and DM/Yashan non-empty-target same-instance full load: one server-side
     * {@code INSERT ... SELECT ... ON DUPLICATE KEY UPDATE} (MySQL) or
     * {@code MERGE INTO target USING (source page)} (DM/Yashan) upserts the page in place.
     * Neither accepts RETURNING on that form, so the checkpoint boundary and exact page row
     * count are read from the source page projection under the same savepoint.
     */
    private WriteStats trySameInstanceFamilyDirectUpsert(Connection targetConn,
                                                         List<Object> params, TableMeta table,
                                                         String targetTable,
                                                         SameProductCopyPlan plan,
                                                         String projected, SyncContext ctx,
                                                         PkCursor sink,
                                                         ThroughputMeter throughput,
                                                         FullLoadPathChoice pathChoice,
                                                         PageKeyScope pageScope)
            throws SQLException {
        if (table == null || plan == null || ctx == null || pageScope == null) {
            return null;
        }
        DatabaseType targetType = ctx.effectiveTargetType();
        if (targetType != DatabaseType.MYSQL && targetType != DatabaseType.DM
                && targetType != DatabaseType.YASHANDB) {
            return null;
        }
        SqlDialect dialect = ctx.getTargetDialect();
        if (dialect == null) {
            return null;
        }
        if (hasTextPrimaryKey(table)
                && (targetType.getFamily() == DatabaseType.DialectFamily.ORACLE
                    || !sameInstanceTextPkCollationSafe(targetConn, table, targetTable,
                            targetTable, null, ctx, plan.pkTargetNames()))) {
            pathChoice.skip(FullLoadPathStats.Reason.TEXT_PRIMARY_KEY, null);
            return null;
        }
        String blockKey = projectScope(ctx) + "|" + targetDbId(ctx) + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT);
        Long blockedUntil = sameInstanceServerCopyBlocked.get(blockKey);
        if (blockedUntil != null && System.currentTimeMillis() < blockedUntil) {
            pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_BLOCKED, null);
            return null;
        }
        String targetQualified = dialect.qualify(ctx.getTargetSchema(), targetTable);
        String columnList = plan.targetNames().stream().map(dialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        java.util.Set<String> keys = new java.util.HashSet<>();
        for (String pk : plan.pkTargetNames()) {
            keys.add(pk.toUpperCase(java.util.Locale.ROOT));
        }
        List<String> updatable = plan.targetNames().stream()
                .filter(column -> !keys.contains(column.toUpperCase(java.util.Locale.ROOT)))
                .toList();
        if (updatable.isEmpty()) {
            return null;
        }
        String sql;
        if (targetType == DatabaseType.MYSQL) {
            String updates = updatable.stream()
                    .map(column -> dialect.quoteIdentifier(column) + " = VALUES("
                            + dialect.quoteIdentifier(column) + ")")
                    .collect(java.util.stream.Collectors.joining(", "));
            sql = "INSERT INTO " + targetQualified + " (" + columnList + ") " + projected
                    + " ON DUPLICATE KEY UPDATE " + updates;
        } else {
            String on = plan.pkTargetNames().stream()
                    .map(column -> "t." + dialect.quoteIdentifier(column) + " = s."
                            + dialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(" AND "));
            String updates = updatable.stream()
                    .map(column -> "t." + dialect.quoteIdentifier(column) + " = s."
                            + dialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(", "));
            String insertValues = plan.targetNames().stream()
                    .map(column -> "s." + dialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(", "));
            sql = "MERGE INTO " + targetQualified + " t USING (" + projected + ") s ON ("
                    + on + ") WHEN MATCHED THEN UPDATE SET " + updates
                    + " WHEN NOT MATCHED THEN INSERT (" + columnList + ") VALUES ("
                    + insertValues + ")";
        }
        Savepoint savepoint = null;
        boolean commitAttempted = false;
        try {
            savepoint = targetConn.setSavepoint("jync_srv_family_upsert");
            long start = System.nanoTime();
            try (PreparedStatement ps = targetConn.prepareStatement(sql)) {
                JdbcUtil.applyQueryTimeout(ps, properties.getCopyTimeoutSeconds());
                for (int i = 0; i < params.size(); i++) {
                    JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), dialect);
                }
                ps.executeUpdate();
            }
            ServerPageBoundary boundary = readServerPageBoundaryAndCount(targetConn, ctx, plan,
                    projected, params);
            long rows = boundary.rows();
            List<Object> lastPk = boundary.lastPk();
            if (rows > 0 && lastPk == null) {
                throw new SQLException("upserted rows have no source PK boundary in page scope");
            }
            throughput.recordRead(0L, rows);
            long writeElapsedNanos = System.nanoTime() - start;
            ctx.requireLease();
            releaseSavepointQuietly(targetConn, savepoint);
            savepoint = null;
            commitAttempted = true;
            commitAndRecordAfterTimedWrite(targetConn, throughput, writeElapsedNanos);
            sink.values.clear();
            if (lastPk != null) {
                sink.values.addAll(lastPk);
            }
            WriteStats stats = new WriteStats();
            stats.read = rows;
            stats.inserted = rows;
            pathChoice.hitServer("insert-select-upsert");
            throughput.logSummary(stats.changedRows());
            String noticeKey = projectScope(ctx) + ":familyupsert:" + table.getName();
            if (pgCopyPassthroughNotices.add(noticeKey)) {
                log.info("Full load of {} uses same-instance server-side INSERT ... SELECT"
                        + " (upsert) directly ({} -> {})", table.getName(),
                        ctx.effectiveSourceType(), targetType);
            }
            return stats;
        } catch (Exception e) {
            if (savepoint != null) {
                rollbackToSavepointQuietly(targetConn, savepoint);
            }
            if (e instanceof StopRequestedException || e instanceof LockLostException
                    || e instanceof PoolContentionException) {
                if (commitAttempted) {
                    throw (RuntimeException) e;
                }
                rollbackQuietly(targetConn);
                throw (RuntimeException) e;
            }
            if (!commitAttempted) {
                sameInstanceServerCopyBlocked.put(blockKey,
                        System.currentTimeMillis() + GUARD_VERDICT_TTL_MS);
                pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_PRE_COMMIT_FALLBACK,
                        shortError(e));
                log.debug("Same-instance direct family upsert of {} unavailable ({}); falling"
                        + " back to staging", table.getName(), e.toString());
                return null;
            }
            if (e instanceof SQLException sqlError) {
                throw sqlError;
            }
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new SQLException("same-instance family direct upsert failed: " + e, e);
        }
    }

    /**
     * Oracle/DM/Yashan, MySQL-family and non-PG PostgreSQL-family products use a private
     * staging table for every page: INSERT ... SELECT lands the source page server-side,
     * COUNT/MAX-PK reads back the checkpoint boundary from that private table, then a plain
     * INSERT (empty target) or set-based merge (non-empty target) moves it into the target.
     * This uses only plain INSERT ... SELECT supported by MySQL 5.7 and 8, Oracle, DM and
     * Yashan, with no RETURNING, CTE or OUTPUT dependency.
     */
    private WriteStats trySameInstanceStagedServerCopy(Connection sourceConn,
                                                       Connection targetConn, String selectSql,
                                                       List<Object> params, TableMeta table,
                                                       String targetTable, SyncContext ctx,
                                                       List<String> pkColumns,
                                                       boolean insertFirst,
                                                       boolean bulkMergeEligible, PkCursor sink,
                                                       ThroughputMeter throughput,
                                                       FullLoadPathChoice pathChoice,
                                                       PageKeyScope pageScope)
            throws SQLException {
        DatabaseType sourceType = ctx.effectiveSourceType();
        DatabaseType targetType = ctx.effectiveTargetType();
        SameProductCopyPlan plan = serverCopyPlanForFamily(targetConn, table, targetTable, ctx,
                pkColumns, sourceType, targetType, pathChoice);
        if (plan == null) {
            return null;
        }
        // Alias every projected source column to the target spelling: the Oracle/DM/Yashan
        // MERGE branches reference s.<targetColumn>, and a source/target column mapping
        // would otherwise make the fast path fail (and stay blocked for the guard TTL).
        String projected = projectSelectStar(selectSql,
                projectionWithTargetAliases(ctx, plan));
        if (projected == null) {
            pathChoice.skip(FullLoadPathStats.Reason.COPY_SQL_UNSUPPORTED, null);
            return null;
        }
        WriteStats dmDirect = trySameInstanceDmReturning(targetConn, params, table, targetTable,
                plan, projected, ctx, insertFirst, sink, throughput, pathChoice);
        if (dmDirect != null) {
            return dmDirect;
        }
        if (!insertFirst) {
            WriteStats oracleMerge = trySameInstanceOracleMergeReturning(targetConn, params,
                    table, targetTable, plan, projected, ctx, sink, throughput, pathChoice);
            if (oracleMerge != null) {
                return oracleMerge;
            }
            WriteStats mariaDirect = trySameInstanceMariaDbReturning(targetConn, params, table,
                    targetTable, plan, projected, ctx, sink, throughput, pathChoice);
            if (mariaDirect != null) {
                return mariaDirect;
            }
            WriteStats familyDirect = trySameInstanceFamilyDirectUpsert(targetConn, params,
                    table, targetTable, plan, projected, ctx, sink, throughput, pathChoice,
                    pageScope);
            if (familyDirect != null) {
                return familyDirect;
            }
        }
        WriteStats emptyDirect = trySameInstanceEmptyTargetDirect(targetConn, params, table,
                targetTable, plan, projected, ctx, insertFirst, sink, throughput, pathChoice,
                pageScope);
        if (emptyDirect != null) {
            return emptyDirect;
        }
        String stagingTable = prepareSameInstanceStagingTable(targetConn, table, targetTable,
                ctx, plan.targetNames(), insertFirst, bulkMergeEligible, pathChoice);
        if (stagingTable == null) {
            return null;
        }
        if (hasTextPrimaryKey(table)) {
            if (targetType.getFamily() == DatabaseType.DialectFamily.ORACLE
                    || !sameInstanceTextPkCollationSafe(targetConn, table, targetTable,
                            stagingTable, stagingTable, ctx, plan.pkTargetNames())) {
                pathChoice.skip(FullLoadPathStats.Reason.TEXT_PRIMARY_KEY, null);
                return null;
            }
        }
        SqlDialect targetDialect = ctx.getTargetDialect();
        String stageQualified = targetDialect.qualify(ctx.getTargetSchema(), stagingTable);
        String targetQualified = targetDialect.qualify(ctx.getTargetSchema(), targetTable);
        String columnList = plan.targetNames().stream().map(targetDialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String pkList = plan.pkTargetNames().stream().map(targetDialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String pkDescending = plan.pkTargetNames().stream()
                .map(column -> targetDialect.quoteIdentifier(column) + " DESC")
                .collect(java.util.stream.Collectors.joining(", "));
        String blockKey = projectScope(ctx) + "|" + targetDbId(ctx) + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT);
        Long blockedUntil = sameInstanceServerCopyBlocked.get(blockKey);
        if (blockedUntil != null && System.currentTimeMillis() < blockedUntil) {
            pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_BLOCKED, null);
            return null;
        }
        Savepoint savepoint = null;
        boolean commitAttempted = false;
        try {
            savepoint = targetConn.setSavepoint("jync_srv_copy");
            long start = System.nanoTime();
            String stageInsert = "INSERT INTO " + stageQualified + " (" + columnList + ") "
                    + projected;
            int insertedCount;
            try (PreparedStatement ps = targetConn.prepareStatement(stageInsert)) {
                JdbcUtil.applyQueryTimeout(ps, properties.getCopyTimeoutSeconds());
                for (int i = 0; i < params.size(); i++) {
                    JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), targetDialect);
                }
                insertedCount = ps.executeUpdate();
            }
            long rows;
            if (insertedCount >= 0) {
                rows = insertedCount;
            } else {
                rows = 0L;
                try (Statement st = targetConn.createStatement()) {
                    JdbcUtil.applyQueryTimeout(st, properties.getQueryTimeoutSeconds());
                    try (ResultSet rs = st.executeQuery(
                            "SELECT COUNT(*) FROM " + stageQualified)) {
                        if (rs.next()) {
                            rows = rs.getLong(1);
                        }
                    }
                }
            }
            List<Object> lastPk = null;
            if (rows > 0) {
                String boundary = "SELECT " + pkList + " FROM " + stageQualified
                        + " ORDER BY " + pkDescending;
                boundary = targetDialect.getPaginationSql(boundary, 0, 1);
                try (PreparedStatement ps = targetConn.prepareStatement(boundary);
                     ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        ResultSetMetaData md = rs.getMetaData();
                        lastPk = new ArrayList<>(plan.pkTargetNames().size());
                        for (int i = 0; i < plan.pkTargetNames().size(); i++) {
                            lastPk.add(JdbcRowMapper.readValue(rs, i + 1,
                                    md.getColumnType(i + 1), md.getColumnTypeName(i + 1),
                                    ctx.effectiveSourceType()));
                        }
                    }
                }
            }
            if (insertFirst) {
                String insertTarget = "INSERT INTO " + targetQualified + " (" + columnList
                        + ") SELECT " + columnList + " FROM " + stageQualified;
                try (Statement st = targetConn.createStatement()) {
                    JdbcUtil.applyQueryTimeout(st, properties.getCopyTimeoutSeconds());
                    st.executeUpdate(insertTarget);
                }
            } else {
                mergeStagingTable(targetConn, ctx, targetTable, stagingTable,
                        plan.targetNames(), plan.pkTargetNames());
            }
            throughput.recordRead(0L, rows);
            long writeElapsedNanos = System.nanoTime() - start;
            ctx.requireLease();
            releaseSavepointQuietly(targetConn, savepoint);
            savepoint = null;
            commitAttempted = true;
            commitAndRecordAfterTimedWrite(targetConn, throughput, writeElapsedNanos);
            sink.values.clear();
            if (lastPk != null) {
                sink.values.addAll(lastPk);
            }
            WriteStats stats = new WriteStats();
            stats.read = rows;
            stats.inserted = rows;
            pathChoice.hitServer("insert-select");
            throughput.logSummary(stats.changedRows());
            String noticeKey = projectScope(ctx) + ":" + table.getName();
            if (pgCopyPassthroughNotices.add(noticeKey)) {
                log.info("Full load of {} uses same-instance server-side INSERT ... SELECT"
                        + " directly ({} -> {})", table.getName(), sourceType,
                        ctx.effectiveTargetType());
            }
            return stats;
        } catch (Exception e) {
            if (savepoint != null) {
                rollbackToSavepointQuietly(targetConn, savepoint);
            }
            if (e instanceof StopRequestedException || e instanceof LockLostException
                    || e instanceof PoolContentionException) {
                if (commitAttempted) {
                    throw (RuntimeException) e;
                }
                rollbackQuietly(targetConn);
                throw (RuntimeException) e;
            }
            if (!commitAttempted) {
                sameInstanceServerCopyBlocked.put(blockKey,
                        System.currentTimeMillis() + GUARD_VERDICT_TTL_MS);
                pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_PRE_COMMIT_FALLBACK,
                        shortError(e));
                log.debug("Same-instance server-side load of {} unavailable ({}); falling back"
                        + " to standard writer", table.getName(), e.toString());
                return null;
            }
            if (e instanceof SQLException sql) {
                throw sql;
            }
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new SQLException("same-instance server-side load failed: " + e, e);
        }
    }

    /**
     * SQL Server same-instance full-load path using INSERT/MERGE ... OUTPUT INTO a private
     * temp table. The temp table is cloned from the target PK columns (preserving exact
     * types/collations), then COUNT(*) OVER() plus TOP (1) ORDER BY PK returns only the
     * boundary to Java. Empty targets use INSERT; non-empty targets use MERGE.
     */
    private WriteStats trySameInstanceSqlServerOutput(Connection sourceConn,
                                                      Connection targetConn, String selectSql,
                                                      List<Object> params, TableMeta table,
                                                      String targetTable, SyncContext ctx,
                                                      List<String> pkColumns,
                                                      boolean insertFirst,
                                                      boolean bulkMergeEligible, PkCursor sink,
                                                      ThroughputMeter throughput,
                                                      FullLoadPathChoice pathChoice,
                                                      String identityOn) throws SQLException {
        if (!insertFirst && (!bulkMergeEligible || !bulkMergeEnabled(ctx)
                || (properties.getBulkMergeMinRows() > 0
                    && table.getApproximateRowCount() != null
                    && table.getApproximateRowCount() < properties.getBulkMergeMinRows()))) {
            pathChoice.skip(FullLoadPathStats.Reason.STAGING_UNAVAILABLE, null);
            return null;
        }
        DatabaseType targetType = ctx.effectiveTargetType();
        SameProductCopyPlan plan = serverCopyPlanForFamily(targetConn, table, targetTable, ctx,
                pkColumns, ctx.effectiveSourceType(), targetType, pathChoice);
        if (plan == null) {
            return null;
        }
        String projected = projectSelectStar(selectSql,
                projectionWithTargetAliases(ctx, plan));
        if (projected == null) {
            pathChoice.skip(FullLoadPathStats.Reason.COPY_SQL_UNSUPPORTED, null);
            return null;
        }
        if (hasTextPrimaryKey(table)
                && !sameInstanceTextPkCollationSafe(targetConn, table, targetTable, targetTable,
                        null, ctx, plan.pkTargetNames())) {
            pathChoice.skip(FullLoadPathStats.Reason.TEXT_PRIMARY_KEY, null);
            return null;
        }
        String blockKey = projectScope(ctx) + "|" + targetDbId(ctx) + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT);
        Long blockedUntil = sameInstanceServerCopyBlocked.get(blockKey);
        if (blockedUntil != null && System.currentTimeMillis() < blockedUntil) {
            pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_BLOCKED, null);
            return null;
        }
        SqlDialect targetDialect = ctx.getTargetDialect();
        String targetQualified = targetDialect.qualify(ctx.getTargetSchema(), targetTable);
        String columnList = plan.targetNames().stream().map(targetDialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String pkList = plan.pkTargetNames().stream().map(targetDialect::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining(", "));
        String pkDescending = plan.pkTargetNames().stream()
                .map(column -> targetDialect.quoteIdentifier(column) + " DESC")
                .collect(java.util.stream.Collectors.joining(", "));
        String outputList = plan.pkTargetNames().stream()
                .map(column -> "INSERTED." + targetDialect.quoteIdentifier(column))
                .collect(java.util.stream.Collectors.joining(", "));
        String temp = "#jync_pk_" + Long.toHexString(
                System.nanoTime() ^ Thread.currentThread().getId());
        String tempTableSql = sqlServerTempPkTableSql(targetConn, ctx, targetTable,
                plan.pkTargetNames(), temp);
        if (tempTableSql == null) {
            pathChoice.skip(FullLoadPathStats.Reason.COPY_PLAN_UNSUPPORTED, null);
            return null;
        }
        StringBuilder batch = new StringBuilder("SET NOCOUNT ON;\n");
        batch.append(tempTableSql).append(";\n");
        if (insertFirst) {
            batch.append("INSERT INTO ").append(targetQualified).append(" (")
                    .append(columnList).append(") OUTPUT ").append(outputList)
                    .append(" INTO ").append(temp).append(' ').append(projected).append(";\n");
        } else {
            java.util.Set<String> keys = new java.util.HashSet<>();
            for (String pk : plan.pkTargetNames()) {
                keys.add(pk.toUpperCase(java.util.Locale.ROOT));
            }
            String on = plan.pkTargetNames().stream()
                    .map(column -> "t." + targetDialect.quoteIdentifier(column) + " = s."
                            + targetDialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(" AND "));
            String updates = plan.targetNames().stream()
                    .filter(column -> !keys.contains(column.toUpperCase(java.util.Locale.ROOT)))
                    .map(column -> "t." + targetDialect.quoteIdentifier(column) + " = s."
                            + targetDialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(", "));
            String insertValues = plan.targetNames().stream()
                    .map(column -> "s." + targetDialect.quoteIdentifier(column))
                    .collect(java.util.stream.Collectors.joining(", "));
            batch.append("MERGE INTO ").append(targetQualified).append(" AS t USING (")
                    .append(projected).append(") AS s ON (").append(on).append(')');
            if (!updates.isEmpty()) {
                batch.append(" WHEN MATCHED THEN UPDATE SET ").append(updates);
            } else {
                // A key-only table has no non-key column to update, but a MERGE without a
                // WHEN MATCHED branch omits matched rows from OUTPUT. The page would then
                // look empty (rows == 0), stopping the keyset walk before later keys.
                String pk = targetDialect.quoteIdentifier(plan.pkTargetNames().get(0));
                batch.append(" WHEN MATCHED THEN UPDATE SET t.").append(pk)
                        .append(" = s.").append(pk);
            }
            batch.append(" WHEN NOT MATCHED THEN INSERT (").append(columnList)
                    .append(") VALUES (").append(insertValues).append(')');
            batch.append(" OUTPUT ").append(outputList).append(" INTO ").append(temp)
                    .append(";\n");
        }
        batch.append("SELECT TOP (1) COUNT(*) OVER(), ").append(pkList).append(" FROM ")
                .append(temp).append(" ORDER BY ").append(pkDescending).append(";\n");
        batch.append("DROP TABLE ").append(temp).append(";\nSET NOCOUNT OFF;");
        String identityOff = null;
        Savepoint savepoint = null;
        boolean commitAttempted = false;
        boolean noCountTouched = false;
        try {
            if (identityOn != null) {
                try (Statement idStmt = targetConn.createStatement()) {
                    idStmt.execute(identityOn);
                }
                identityOff = targetDialect.getSetIdentityInsertSql(ctx.getTargetSchema(),
                        targetTable, false);
            }
            savepoint = targetConn.setSavepoint("jync_srv_copy");
            long start = System.nanoTime();
            long rows = 0L;
            List<Object> lastPk = null;
            try (PreparedStatement ps = targetConn.prepareStatement(batch.toString())) {
                JdbcUtil.applyQueryTimeout(ps, properties.getCopyTimeoutSeconds());
                for (int i = 0; i < params.size(); i++) {
                    JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), targetDialect);
                }
                noCountTouched = true;
                boolean hasRs = ps.execute();
                boolean found = false;
                while (true) {
                    if (hasRs) {
                        ResultSet rs = ps.getResultSet();
                        if (rs != null) {
                            try (rs) {
                                ResultSetMetaData md = rs.getMetaData();
                                if (md.getColumnCount() >= 1
                                        + plan.pkTargetNames().size()) {
                                    if (rs.next()) {
                                        rows = rs.getLong(1);
                                        lastPk = new ArrayList<>(plan.pkTargetNames().size());
                                        for (int i = 0; i < plan.pkTargetNames().size(); i++) {
                                            int column = i + 2;
                                            lastPk.add(JdbcRowMapper.readValue(rs, column,
                                                    md.getColumnType(column),
                                                    md.getColumnTypeName(column),
                                                    ctx.effectiveSourceType()));
                                        }
                                    }
                                    found = true;
                                }
                            }
                        }
                    }
                    if (found) {
                        break;
                    }
                    hasRs = ps.getMoreResults();
                    if (!hasRs && ps.getUpdateCount() == -1) {
                        break;
                    }
                }
                if (!found) {
                    throw new SQLException("SQL Server same-instance OUTPUT batch produced no"
                            + " result set");
                }
            }
            throughput.recordRead(0L, rows);
            long writeElapsedNanos = System.nanoTime() - start;
            ctx.requireLease();
            releaseSavepointQuietly(targetConn, savepoint);
            savepoint = null;
            commitAttempted = true;
            commitAndRecordAfterTimedWrite(targetConn, throughput, writeElapsedNanos);
            sink.values.clear();
            if (lastPk != null) {
                sink.values.addAll(lastPk);
            }
            WriteStats stats = new WriteStats();
            stats.read = rows;
            stats.inserted = rows;
            pathChoice.hitServer("sqlserver-output");
            throughput.logSummary(stats.changedRows());
            String noticeKey = projectScope(ctx) + ":" + table.getName();
            if (pgCopyPassthroughNotices.add(noticeKey)) {
                log.info("Full load of {} uses same-instance server-side INSERT ... SELECT"
                        + " directly ({} -> {})", table.getName(), ctx.effectiveSourceType(),
                        targetType);
            }
            return stats;
        } catch (Exception e) {
            if (savepoint != null) {
                rollbackToSavepointQuietly(targetConn, savepoint);
            }
            if (e instanceof StopRequestedException || e instanceof LockLostException
                    || e instanceof PoolContentionException) {
                if (commitAttempted) {
                    throw (RuntimeException) e;
                }
                rollbackQuietly(targetConn);
                throw (RuntimeException) e;
            }
            if (!commitAttempted) {
                sameInstanceServerCopyBlocked.put(blockKey,
                        System.currentTimeMillis() + GUARD_VERDICT_TTL_MS);
                pathChoice.skip(FullLoadPathStats.Reason.SERVER_SIDE_PRE_COMMIT_FALLBACK,
                        shortError(e));
                log.debug("Same-instance server-side load of {} unavailable ({}); falling back"
                        + " to standard writer", table.getName(), e.toString());
                return null;
            }
            if (e instanceof SQLException sql) {
                throw sql;
            }
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new SQLException("same-instance server-side load failed: " + e, e);
        } finally {
            if (noCountTouched) {
                // SET NOCOUNT ON is session-level: an exception before the batch tail (or a
                // pooled connection returned without reading all results) would otherwise
                // leave later JDBC batch writers with zero update counts, misclassifying
                // inserts/updates and corrupting emulated-upsert probes.
                try (Statement noCountStmt = targetConn.createStatement()) {
                    noCountStmt.execute("SET NOCOUNT OFF");
                } catch (SQLException | RuntimeException e) {
                    log.debug("Could not reset NOCOUNT for {}: {}", targetTable, e.toString());
                }
            }
            if (identityOff != null) {
                try (Statement idStmt = targetConn.createStatement()) {
                    idStmt.execute(identityOff);
                } catch (SQLException | RuntimeException e) {
                    log.debug("Could not disable IDENTITY_INSERT for {}: {}", targetTable,
                            e.toString());
                }
            }
        }
    }

    /**
     * Creates the private SQL Server temp table used by OUTPUT INTO. SELECT ... INTO would
     * copy an IDENTITY property from the target PK and then reject OUTPUT values; building
     * the DDL from sys.columns keeps exact types, lengths and collations without identity.
     */
    private String sqlServerTempPkTableSql(Connection targetConn, SyncContext ctx,
                                           String targetTable, List<String> pkNames,
                                           String tempName) throws SQLException {
        String qualified = mssqlQualified(ctx, targetTable);
        Map<String, String> definitions = new HashMap<>();
        String sql = "SELECT c.name, t.name, c.max_length, c.precision, c.scale,"
                + " c.collation_name FROM sys.columns c"
                + " JOIN sys.types t ON c.user_type_id = t.user_type_id"
                + " WHERE c.object_id = OBJECT_ID(?)";
        try (PreparedStatement ps = targetConn.prepareStatement(sql)) {
            JdbcUtil.applyQueryTimeout(ps, properties.getMetadataQueryTimeoutSeconds());
            ps.setString(1, qualified);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    String type = rs.getString(2).toLowerCase(java.util.Locale.ROOT);
                    int maxLength = rs.getInt(3);
                    int precision = rs.getInt(4);
                    int scale = rs.getInt(5);
                    String collation = rs.getString(6);
                    StringBuilder ddl = new StringBuilder(type);
                    if ("char".equals(type) || "varchar".equals(type)
                            || "nchar".equals(type) || "nvarchar".equals(type)
                            || "binary".equals(type) || "varbinary".equals(type)) {
                        int length = maxLength;
                        if (("nchar".equals(type) || "nvarchar".equals(type))
                                && maxLength > 0) {
                            length = maxLength / 2;
                        }
                        ddl.append('(').append(length < 0 ? "max" : length).append(')');
                        if (collation != null && !collation.isBlank()
                                && (type.startsWith("char") || type.startsWith("nchar")
                                    || type.startsWith("varchar") || type.startsWith("nvarchar"))) {
                            ddl.append(" COLLATE ").append(collation);
                        }
                    } else if ("decimal".equals(type) || "numeric".equals(type)) {
                        ddl.append('(').append(precision).append(',').append(scale).append(')');
                    } else if ("datetime2".equals(type) || "datetimeoffset".equals(type)
                            || "time".equals(type)) {
                        ddl.append('(').append(scale).append(')');
                    }
                    if (name != null) {
                        definitions.put(name.toUpperCase(java.util.Locale.ROOT),
                                ddl.toString());
                    }
                }
            }
        }
        StringBuilder table = new StringBuilder("CREATE TABLE ").append(tempName).append(" (");
        for (int i = 0; i < pkNames.size(); i++) {
            String definition = definitions.get(pkNames.get(i).toUpperCase(java.util.Locale.ROOT));
            if (definition == null) {
                return null;
            }
            if (i > 0) {
                table.append(", ");
            }
            table.append(ctx.getTargetDialect().quoteIdentifier(pkNames.get(i))).append(' ')
                    .append(definition);
        }
        return table.append(')').toString();
    }

    private static String projectionWithTargetAliases(SyncContext ctx,
                                                      SameProductCopyPlan plan) {
        if (ctx == null || plan == null || plan.sourceNames() == null
                || plan.targetNames() == null
                || plan.sourceNames().size() != plan.targetNames().size()) {
            return null;
        }
        List<String> parts = new ArrayList<>(plan.targetNames().size());
        for (int i = 0; i < plan.targetNames().size(); i++) {
            String source = plan.sourceNames().get(i);
            String target = plan.targetNames().get(i);
            if (source == null || source.isEmpty() || target == null || target.isEmpty()) {
                return null;
            }
            parts.add(ctx.getSourceDialect().quoteIdentifier(source) + " AS "
                    + ctx.getTargetDialect().quoteIdentifier(target));
        }
        return String.join(", ", parts);
    }

    private boolean sameInstanceTextPkCollationSafe(Connection targetConn, TableMeta table,
                                                    String targetTable, String writeTable,
                                                    String stagingTable, SyncContext ctx,
                                                    List<String> pkTargetNames) {
        DatabaseType targetType = ctx.effectiveTargetType();
        if (targetType.getFamily() == DatabaseType.DialectFamily.ORACLE) {
            // Oracle-family text comparison depends on session NLS_SORT/NLS_COMP, so keep
            // text keys on the established writer rather than risk a boundary mismatch.
            return false;
        }
        String sourceSchema = ctx.getSourceSchema();
        String targetSchema = ctx.getTargetSchema();
        String key = projectScope(ctx) + "|" + targetDbId(ctx) + "|" + targetType + "|"
                + sourceSchema + "." + table.getName() + "|"
                + targetSchema + "." + targetTable + "|" + writeTable;
        long now = System.currentTimeMillis();
        CachedGuardVerdict cached = sameInstanceTextPkCollation.get(key);
        if (cached != null && now - cached.at() <= GUARD_VERDICT_TTL_MS) {
            return cached.guardable();
        }
        boolean safe = false;
        Savepoint savepoint = null;
        try {
            savepoint = targetConn.setSavepoint("jync_collation");
            List<String> pkColumns = table.getPrimaryKeys();
            if (sourceSchema != null && !sourceSchema.isBlank()
                    && targetSchema != null && !targetSchema.isBlank()
                    && pkTargetNames != null && pkColumns.size() == pkTargetNames.size()) {
                safe = true;
                for (int i = 0; i < pkColumns.size() && safe; i++) {
                    String sourceCollation = serverColumnCollation(targetConn, targetType,
                            sourceSchema, table.getName(), pkColumns.get(i));
                    String targetCollation = serverColumnCollation(targetConn, targetType,
                            targetSchema, targetTable, pkTargetNames.get(i));
                    if (sourceCollation == null || targetCollation == null
                            || !sourceCollation.equals(targetCollation)) {
                        safe = false;
                        break;
                    }
                    if (stagingTable != null) {
                        String stagingCollation = serverColumnCollation(targetConn, targetType,
                                targetSchema, stagingTable, pkTargetNames.get(i));
                        if (stagingCollation == null
                                || !stagingCollation.equals(sourceCollation)) {
                            safe = false;
                        }
                    }
                }
            }
            releaseSavepointQuietly(targetConn, savepoint);
            savepoint = null;
        } catch (SQLException | RuntimeException e) {
            if (savepoint != null) {
                rollbackToSavepointQuietly(targetConn, savepoint);
            }
            log.debug("Could not verify text primary-key collations for {}: {}",
                    table.getName(), e.toString());
            safe = false;
        }
        sameInstanceTextPkCollation.put(key, new CachedGuardVerdict(safe, now));
        return safe;
    }

    /** Collation identity of one character column, or null when it cannot be verified. */
    private String serverColumnCollation(Connection conn, DatabaseType targetType,
                                         String schema, String table, String column)
            throws SQLException {
        return switch (targetType.getFamily()) {
            case POSTGRES -> {
                String sql = "SELECT a.attcollation::text FROM pg_attribute a"
                        + " JOIN pg_class c ON c.oid = a.attrelid"
                        + " JOIN pg_namespace n ON n.oid = c.relnamespace"
                        + " WHERE n.nspname = ? AND c.relname = ? AND a.attname = ?"
                        + " AND a.attnum > 0 AND NOT a.attisdropped";
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    JdbcUtil.applyQueryTimeout(ps, properties.getMetadataQueryTimeoutSeconds());
                    ps.setString(1, schema);
                    ps.setString(2, table);
                    ps.setString(3, column);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (!rs.next()) {
                            yield null;
                        }
                        String value = rs.getString(1);
                        yield value == null || "0".equals(value.trim()) ? null : value.trim();
                    }
                }
            }
            case MYSQL -> {
                String sql = "SELECT CHARACTER_SET_NAME, COLLATION_NAME"
                        + " FROM information_schema.columns"
                        + " WHERE table_schema = ? AND table_name = ? AND column_name = ?";
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    JdbcUtil.applyQueryTimeout(ps, properties.getMetadataQueryTimeoutSeconds());
                    ps.setString(1, schema);
                    ps.setString(2, table);
                    ps.setString(3, column);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (!rs.next()) {
                            yield null;
                        }
                        String charset = rs.getString(1);
                        String collation = rs.getString(2);
                        if (charset == null || collation == null || collation.isBlank()) {
                            yield null;
                        }
                        yield charset + "|" + collation;
                    }
                }
            }
            case SQLSERVER -> {
                String sql = "SELECT COLLATION_NAME FROM INFORMATION_SCHEMA.COLUMNS"
                        + " WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?";
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    JdbcUtil.applyQueryTimeout(ps, properties.getMetadataQueryTimeoutSeconds());
                    ps.setString(1, schema);
                    ps.setString(2, table);
                    ps.setString(3, column);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (!rs.next()) {
                            yield null;
                        }
                        String collation = rs.getString(1);
                        yield collation == null || collation.isBlank() ? null : collation;
                    }
                }
            }
            default -> null;
        };
    }

    /**
     * Server-side ordering/checkpoint comes back through the target PK columns; text key
     * ordering can differ from the source column's collation, so text-keyed tables require
     * {@link #sameInstanceTextPkCollationSafe} and otherwise stay on the streamed COPY path
     * where the boundary comes from source-ordered rows.
     */
    private static boolean serverSidePkOrderingSafe(TableMeta table) {
        if (table == null || !table.hasPrimaryKey()) {
            return false;
        }
        for (String pk : table.getPrimaryKeys()) {
            if (!table.column(pk).isPresent()
                    || isTextPkColumn(table.column(pk).get())) {
                return false;
            }
        }
        return true;
    }

    private boolean sameInstanceCandidate(SyncContext ctx) {
        return sameInstanceEndpointSkipReason(ctx) == null;
    }

    private static FullLoadPathStats.Reason sameInstanceEndpointSkipReason(SyncContext ctx) {
        String source = endpointKey(ctx.getSourceConfig(), ctx.effectiveSourceType());
        String target = endpointKey(ctx.getTargetConfig(), ctx.effectiveTargetType());
        if (source == null || target == null) {
            return FullLoadPathStats.Reason.ENDPOINT_UNKNOWN;
        }
        return source.equals(target) ? null : FullLoadPathStats.Reason.CROSS_INSTANCE;
    }

    /** MySQL-family and DM can sync across schemas on the same server; database name is not
     * part of the endpoint identity there. */
    private static boolean endpointKeyIncludesDatabase(DatabaseType type) {
        if (type == null) {
            return true;
        }
        if (type.getFamily() == DatabaseType.DialectFamily.MYSQL) {
            return false;
        }
        return type != DatabaseType.DM;
    }

    private static String endpointKey(DatabaseConfig config, DatabaseType type) {
        if (config == null) {
            return null;
        }
        boolean includeDatabase = endpointKeyIncludesDatabase(type);
        String host = config.getHost();
        int port = config.getPort() != null && config.getPort() > 0
                ? config.getPort() : (type == null ? 5432 : type.getDefaultPort());
        String database = config.getDatabaseName();
        String custom = config.getCustomUrl();
        if (custom != null && !custom.isBlank()) {
            String trimmed = custom.trim();
            if (!trimmed.regionMatches(true, 0, "jdbc:", 0, 5)) {
                return null;
            }
            boolean oracleFamily = trimmed.regionMatches(true, 0, "jdbc:oracle", 0, 11);
            String rest = null;
            if (oracleFamily) {
                int at = trimmed.indexOf('@');
                if (at < 0) {
                    return null;
                }
                String after = trimmed.substring(at + 1);
                if (after.startsWith("//")) {
                    rest = after.substring(2);
                } else if (after.indexOf('(') >= 0 || after.indexOf('=') >= 0) {
                    return null;          // TNS descriptor or unknown form
                } else {
                    // @host:port:SID
                    int firstColon = after.indexOf(':');
                    if (firstColon <= 0) {
                        return null;
                    }
                    host = after.substring(0, firstColon);
                    int secondColon = after.indexOf(':', firstColon + 1);
                    if (secondColon < 0) {
                        return null;
                    }
                    Integer parsed = parseEndpointPort(
                            after.substring(firstColon + 1, secondColon), port);
                    if (parsed == null) {
                        return null;
                    }
                    port = parsed;
                    String sid = after.substring(secondColon + 1);
                    if (!sid.isBlank()) {
                        database = sid;
                    }
                }
            } else {
                int scheme = trimmed.indexOf("://");
                if (scheme < 0) {
                    return null;
                }
                rest = trimmed.substring(scheme + 3);
            }
            if (rest != null) {
                int end = rest.length();
                for (char delimiter : new char[]{'/', '?', ';'}) {
                    int at = rest.indexOf(delimiter);
                    if (at >= 0 && at < end) {
                        end = at;
                    }
                }
                String authority = rest.substring(0, end);
                int atSign = authority.lastIndexOf('@');
                if (atSign >= 0) {
                    authority = authority.substring(atSign + 1);
                }
                if (authority.isEmpty() || authority.indexOf(',') >= 0
                        || authority.indexOf('(') >= 0 || authority.indexOf('=') >= 0) {
                    return null;
                }
                if (authority.startsWith("[")) {
                    int close = authority.indexOf(']');
                    if (close <= 1) {
                        return null;
                    }
                    host = authority.substring(1, close);
                    if (close + 1 < authority.length()) {
                        if (authority.charAt(close + 1) != ':') {
                            return null;
                        }
                        Integer parsed = parseEndpointPort(
                                authority.substring(close + 2), port);
                        if (parsed == null) {
                            return null;
                        }
                        port = parsed;
                    }
                } else {
                    int colon = authority.lastIndexOf(':');
                    if (colon >= 0 && authority.indexOf(':') == colon) {
                        host = authority.substring(0, colon);
                        Integer parsed = parseEndpointPort(authority.substring(colon + 1),
                                port);
                        if (parsed == null) {
                            return null;
                        }
                        port = parsed;
                    } else {
                        host = authority;
                    }
                }
                int slash = rest.indexOf('/');
                if (slash >= 0) {
                    int dbEnd = rest.length();
                    for (char delimiter : new char[]{'?', ';'}) {
                        int at = rest.indexOf(delimiter, slash + 1);
                        if (at >= 0 && at < dbEnd) {
                            dbEnd = at;
                        }
                    }
                    String pathDatabase = rest.substring(slash + 1, dbEnd);
                    if (!pathDatabase.isBlank()) {
                        database = pathDatabase;
                    }
                }
                String paramDatabase = urlDatabaseParameter(trimmed);
                if (paramDatabase != null && !paramDatabase.isBlank()) {
                    database = paramDatabase;
                }
            }
        }
        if (host == null || host.isBlank()) {
            return null;
        }
        if (includeDatabase && (database == null || database.isBlank())) {
            return null;
        }
        String key = String.valueOf(type) + "|"
                + host.trim().toLowerCase(java.util.Locale.ROOT) + ":" + port;
        return includeDatabase ? key + "/" + database.trim() : key;
    }

    private static String urlDatabaseParameter(String url) {
        java.util.regex.Matcher matcher = java.util.regex.Pattern
                .compile("(?i)[?&;](?:databaseName|database)=([^;&?]+)")
                .matcher(url);
        return matcher.find() ? java.net.URLDecoder.decode(matcher.group(1),
                java.nio.charset.StandardCharsets.UTF_8) : null;
    }

    private static Integer parseEndpointPort(String text, int fallback) {
        if (text == null || text.isBlank()) {
            return fallback;
        }
        try {
            int parsed = Integer.parseInt(text.trim());
            return parsed >= 1 && parsed <= 65535 ? parsed : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private boolean sameDatabaseInstance(Connection sourceConn, Connection targetConn,
                                         SyncContext ctx) {
        ServerDatabase source = serverDatabase(sourceConn, ctx.effectiveSourceType());
        if (source == null) {
            return false;
        }
        ServerDatabase target = serverDatabase(targetConn, ctx.effectiveTargetType());
        return target != null && source.equals(target);
    }

    private ServerDatabase serverDatabase(Connection conn, DatabaseType type) {
        if (conn == null || type == null) {
            return null;
        }
        ServerDatabase cached = serverDatabaseCache.get(conn);
        if (cached != null) {
            return cached;
        }
        ServerDatabase identity = switch (type.getFamily()) {
            case POSTGRES -> postgresServerDatabase(conn);
            case ORACLE -> oracleFamilyServerDatabase(conn);
            case MYSQL -> mysqlFamilyServerDatabase(conn);
            case SQLSERVER -> sqlServerDatabase(conn);
            default -> null;
        };
        if (identity != null) {
            serverDatabaseCache.put(conn, identity);
        }
        return identity;
    }

    @FunctionalInterface
    private interface IdentityMapper {
        ServerDatabase map(ResultSet rs) throws SQLException;
    }

    /**
     * Runs identity probes in order, isolating each failed statement in a savepoint when the
     * connection is inside a transaction (a failed PostgreSQL-family SELECT would otherwise
     * leave the target transaction aborted before the fallback can run).
     */
    private ServerDatabase probeServerDatabase(Connection conn, List<String> queries,
                                               IdentityMapper mapper) {
        boolean transactional = false;
        try {
            transactional = !conn.getAutoCommit();
        } catch (SQLException | RuntimeException ignored) {
            // autocommit state unknown; probes run without a savepoint
        }
        for (String sql : queries) {
            Savepoint savepoint = null;
            try {
                if (transactional) {
                    try {
                        savepoint = conn.setSavepoint("jync_identity_probe");
                    } catch (SQLException | RuntimeException ignored) {
                        savepoint = null;
                    }
                }
                try (Statement st = conn.createStatement()) {
                    JdbcUtil.applyQueryTimeout(st, properties.getMetadataQueryTimeoutSeconds());
                    try (ResultSet rs = st.executeQuery(sql)) {
                        if (rs.next()) {
                            ServerDatabase identity = mapper.map(rs);
                            if (identity != null) {
                                if (savepoint != null) {
                                    releaseSavepointQuietly(conn, savepoint);
                                }
                                return identity;
                            }
                        }
                    }
                }
                if (savepoint != null) {
                    releaseSavepointQuietly(conn, savepoint);
                }
            } catch (SQLException | RuntimeException e) {
                if (savepoint != null) {
                    rollbackToSavepointQuietly(conn, savepoint);
                }
                log.debug("Server identity probe failed for {} ({})", sql, e.toString());
            }
        }
        return null;
    }

    private ServerDatabase postgresServerDatabase(Connection conn) {
        return probeServerDatabase(conn, List.of(
                "SELECT system_identifier::text, current_database()"
                        + " FROM pg_control_system()",
                "SELECT pg_system_identifier()::text, current_database()",
                "SELECT pg_postmaster_start_time()::text, current_database()"), rs -> {
            String system = rs.getString(1);
            String database = rs.getString(2);
            return system == null || database == null
                    ? null : new ServerDatabase(system, database);
        });
    }

    private ServerDatabase oracleFamilyServerDatabase(Connection conn) {
        return probeServerDatabase(conn, List.of(
                "SELECT SYS_CONTEXT('USERENV','DB_NAME'),"
                        + " SYS_CONTEXT('USERENV','CON_NAME') FROM dual",
                "SELECT SYS_CONTEXT('USERENV','DB_NAME') FROM dual"), rs -> {
            String database = rs.getString(1);
            if (database == null) {
                return null;
            }
            String container = rs.getMetaData().getColumnCount() >= 2
                    ? rs.getString(2) : null;
            return new ServerDatabase(database + "|" + (container == null ? "" : container),
                    "");
        });
    }

    private ServerDatabase mysqlFamilyServerDatabase(Connection conn) {
        return probeServerDatabase(conn, List.of(
                "SELECT @@server_uuid, @@hostname, @@datadir",
                "SELECT @@hostname, @@port, @@datadir"), rs -> {
            StringBuilder id = new StringBuilder();
            int columns = Math.min(3, rs.getMetaData().getColumnCount());
            for (int i = 1; i <= columns; i++) {
                String value = rs.getString(i);
                if (value == null || value.isBlank()) {
                    return null;
                }
                if (i > 1) {
                    id.append('|');
                }
                id.append(value);
            }
            return id.length() == 0 ? null : new ServerDatabase(id.toString(), "");
        });
    }

    private ServerDatabase sqlServerDatabase(Connection conn) {
        return probeServerDatabase(conn, List.of(
                "SELECT CAST(SERVERPROPERTY('ServerName') AS NVARCHAR(128)), DB_NAME()"),
                rs -> {
                    String server = rs.getString(1);
                    String database = rs.getString(2);
                    return server == null || database == null
                            ? null : new ServerDatabase(server, database);
                });
    }

    private record ServerDatabase(String systemIdentifier, String database) {
    }

    private static boolean sourceAndTargetSameTable(SyncContext ctx, TableMeta table,
                                                    String targetTable) {
        if (table == null || targetTable == null
                || !table.getName().equalsIgnoreCase(targetTable)) {
            return false;
        }
        String sourceSchema = ctx.getSourceSchema();
        String targetSchema = ctx.getTargetSchema();
        if (sourceSchema == null || sourceSchema.isBlank()
                || targetSchema == null || targetSchema.isBlank()) {
            return true;
        }
        return sourceSchema.equalsIgnoreCase(targetSchema);
    }

    private void rollbackToSavepointQuietly(Connection targetConn, Savepoint savepoint) {
        try {
            targetConn.rollback(savepoint);
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not roll back to savepoint: {}", e.toString());
        }
    }

    private void releaseSavepointQuietly(Connection targetConn, Savepoint savepoint) {
        if (savepoint == null) {
            return;
        }
        try {
            targetConn.releaseSavepoint(savepoint);
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not release savepoint: {}", e.toString());
        }
    }

    private SameProductCopyPlan cachedServerCopyPlan(Connection targetConn, TableMeta table,
                                                     String targetTable, SyncContext ctx,
                                                     List<String> pkColumns,
                                                     DatabaseType sourceType,
                                                     DatabaseType targetType,
                                                     boolean generic) {
        String planKey = sameProductCopyPlanKey(ctx, table, targetTable, pkColumns,
                sourceType, targetType);
        long now = System.currentTimeMillis();
        CachedSameProductCopyPlan cached = sameProductCopyPlans.get(planKey);
        if (cached != null && now - cached.at() < GUARD_VERDICT_TTL_MS) {
            return cached.plan();
        }
        SameProductCopyPlan built = generic
                ? buildGenericServerCopyPlan(targetConn, table, targetTable, ctx, pkColumns,
                        sourceType, targetType)
                : buildSameProductCopyPlan(targetConn, table, targetTable, ctx, pkColumns,
                        sourceType, targetType);
        sameProductCopyPlans.put(planKey, new CachedSameProductCopyPlan(built, now));
        return built;
    }

    /**
     * Plan for non-PostgreSQL families: target catalog columns and source columns must match
     * by normalized scalar type and JDBC type, no generated target column may be involved,
     * and the PK columns must be boundary-decodable. Keeping this strict means an unusual or
     * mismatched target shape returns null and keeps the established row writer.
     */
    private SameProductCopyPlan buildGenericServerCopyPlan(Connection targetConn,
                                                           TableMeta table,
                                                           String targetTable,
                                                           SyncContext ctx,
                                                           List<String> pkColumns,
                                                           DatabaseType sourceType,
                                                           DatabaseType targetType) {
        List<ColumnMeta> sourceColumns = table.getColumns();
        if (sourceColumns == null || sourceColumns.isEmpty()) {
            return null;
        }
        Map<String, ColumnMeta> sourceByUpper = new HashMap<>();
        for (ColumnMeta column : sourceColumns) {
            if (column == null || column.getName() == null
                    || sourceByUpper.put(column.getName().toUpperCase(java.util.Locale.ROOT),
                            column) != null) {
                return null;
            }
        }
        Map<String, TargetTableVerifier.TargetColumnSnapshot> targetColumns;
        try {
            targetColumns = TargetTableVerifier.columnsSnapshot(targetConn,
                    ctx.getTargetSchema(), targetTable, targetType,
                    ctx.targetPreservesIdentifierCase(targetTable));
        } catch (SQLException | RuntimeException e) {
            return null;
        }
        if (targetColumns == null || targetColumns.isEmpty()) {
            return null;
        }
        for (TargetTableVerifier.TargetColumnSnapshot snapshot : targetColumns.values()) {
            if (snapshot.generated()) {
                return null;
            }
        }
        StringBuilder projection = new StringBuilder();
        List<String> sourceNames = new ArrayList<>(sourceColumns.size());
        List<String> targetNames = new ArrayList<>(sourceColumns.size());
        Map<String, String> targetNameBySource = new HashMap<>();
        for (ColumnMeta column : sourceColumns) {
            String targetName = ctx.getConfig().targetColumnName(column.getName());
            if (targetName == null) {
                return null;
            }
            TargetTableVerifier.TargetColumnSnapshot targetColumn =
                    targetColumns.get(targetName.toUpperCase(java.util.Locale.ROOT));
            if (targetColumn == null || targetColumn.generated()
                    || !serverCopyCompatibleType(column, targetColumn, sourceType, targetType)) {
                return null;
            }
            if (targetNames.size() > 0) {
                projection.append(", ");
            }
            projection.append(ctx.getSourceDialect().quoteIdentifier(column.getName()));
            sourceNames.add(column.getName());
            String actualTargetName = targetColumn.name() == null
                    ? targetName : targetColumn.name();
            targetNames.add(actualTargetName);
            targetNameBySource.put(column.getName().toUpperCase(java.util.Locale.ROOT),
                    actualTargetName);
        }
        List<String> pkTargetNames = new ArrayList<>(pkColumns.size());
        List<Integer> pkTypes = new ArrayList<>(pkColumns.size());
        List<String> pkTypeNames = new ArrayList<>(pkColumns.size());
        Set<String> seenTargetPks = new HashSet<>();
        for (String pk : pkColumns) {
            ColumnMeta column = sourceByUpper.get(pk.toUpperCase(java.util.Locale.ROOT));
            if (column == null) {
                return null;
            }
            if (!supportsServerCopyPkColumn(column.getJdbcType(), column.getTypeName(),
                    targetType)) {
                return null;
            }
            String mapped = targetNameBySource.get(pk.toUpperCase(java.util.Locale.ROOT));
            if (mapped == null
                    || !seenTargetPks.add(mapped.toUpperCase(java.util.Locale.ROOT))) {
                return null;
            }
            pkTargetNames.add(mapped);
            pkTypes.add(column.getJdbcType());
            pkTypeNames.add(column.getTypeName());
        }
        return new SameProductCopyPlan(projection.toString(), List.copyOf(sourceNames),
                List.copyOf(targetNames), List.copyOf(pkTargetNames),
                List.copyOf(pkTypes), List.copyOf(pkTypeNames));
    }

    /**
     * Whether a source column can be loaded straight into the target column by the
     * same-instance server-side path. MySQL → MySQL deliberately creates a source
     * {@code TIMESTAMP} as {@code DATETIME} (to keep the session wall-clock value from being
     * reinterpreted by the target session time zone), so that one normalized pair must be
     * accepted here or every table carrying a TIMESTAMP column loses the fast path.
     */
    static boolean serverCopyCompatibleType(ColumnMeta source,
                                            TargetTableVerifier.TargetColumnSnapshot target,
                                            DatabaseType sourceDbType,
                                            DatabaseType targetDbType) {
        if (source.getJdbcType() != target.jdbcType()) {
            return false;
        }
        String sourceType = canonicalServerCopyType(source.getTypeName());
        String targetTypeName = canonicalServerCopyType(target.typeName());
        if (sourceType.isEmpty()) {
            return false;
        }
        boolean mysqlTimestampToDatetime = sourceDbType != null && targetDbType != null
                && sourceDbType.getFamily() == DatabaseType.DialectFamily.MYSQL
                && targetDbType.getFamily() == DatabaseType.DialectFamily.MYSQL
                && "timestamp".equals(sourceType) && "datetime".equals(targetTypeName);
        if (!sourceType.equals(targetTypeName) && !mysqlTimestampToDatetime) {
            return false;
        }
        return switch (source.getJdbcType()) {
            case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT,
                    Types.NUMERIC, Types.DECIMAL, Types.REAL, Types.FLOAT, Types.DOUBLE,
                    Types.BOOLEAN, Types.BIT, Types.CHAR, Types.VARCHAR, Types.LONGVARCHAR,
                    Types.NCHAR, Types.NVARCHAR, Types.LONGNVARCHAR, Types.DATE, Types.TIME,
                    Types.TIMESTAMP, Types.TIME_WITH_TIMEZONE,
                    Types.TIMESTAMP_WITH_TIMEZONE, Types.BINARY, Types.VARBINARY,
                    Types.LONGVARBINARY, Types.BLOB, Types.CLOB, Types.NCLOB -> true;
            default -> false;
        };
    }

    private static String canonicalServerCopyType(String typeName) {
        if (typeName == null) {
            return "";
        }
        String type = typeName.trim().toLowerCase(java.util.Locale.ROOT);
        int paren = type.indexOf('(');
        if (paren >= 0) {
            type = type.substring(0, paren);
        }
        type = type.replaceAll("\\s+", " ").trim();
        // SQL Server's driver reports an identity column type as "bigint identity".
        if (type.endsWith(" identity")) {
            type = type.substring(0, type.length() - " identity".length()).trim();
        }
        return switch (type) {
            case "character varying", "varchar2" -> "varchar";
            case "character", "bpchar" -> "char";
            case "decimal" -> "numeric";
            case "int2" -> "smallint";
            case "int4", "integer" -> "integer";
            case "int8" -> "bigint";
            case "float4" -> "real";
            case "float8" -> "double";
            case "bool" -> "boolean";
            case "long varchar" -> "longvarchar";
            default -> type;
        };
    }

    static boolean supportsServerCopyPkColumn(int jdbcType, String typeName,
                                              DatabaseType targetType) {
        String normalized = typeName == null ? ""
                : typeName.trim().toLowerCase(java.util.Locale.ROOT);
        if (targetType == DatabaseType.SQLSERVER && "uniqueidentifier".equals(normalized)) {
            return true;
        }
        return PgCopyCsvTracker.supportsPkColumn(jdbcType, typeName);
    }

    private static boolean isTextPkColumn(ColumnMeta column) {
        if (column == null) {
            return false;
        }
        String typeName = column.getTypeName() == null ? ""
                : column.getTypeName().trim().toLowerCase(java.util.Locale.ROOT);
        if ("uniqueidentifier".equals(typeName) || "uuid".equals(typeName)) {
            return false;
        }
        int type = column.getJdbcType();
        return type == Types.CHAR || type == Types.VARCHAR || type == Types.LONGVARCHAR
                || type == Types.NCHAR || type == Types.NVARCHAR
                || type == Types.LONGNVARCHAR || type == Types.CLOB
                || type == Types.NCLOB;
    }

    private static boolean hasTextPrimaryKey(TableMeta table) {
        if (table == null || !table.hasPrimaryKey()) {
            return false;
        }
        for (String pk : table.getPrimaryKeys()) {
            if (table.column(pk).map(DataSyncService::isTextPkColumn).orElse(false)) {
                return true;
            }
        }
        return false;
    }

    private String sameProductCopyPlanKey(SyncContext ctx, TableMeta table,
                                          String targetTable, List<String> pkColumns,
                                          DatabaseType sourceType, DatabaseType targetType) {
        StringBuilder signature = new StringBuilder();
        if (table.getColumns() != null) {
            for (ColumnMeta column : table.getColumns()) {
                if (column == null) {
                    signature.append("null;");
                    continue;
                }
                signature.append(column.getName()).append(':')
                        .append(column.getJdbcType()).append(':')
                        .append(column.getTypeName()).append(':')
                        .append(column.getSize()).append(';');
            }
        }
        return cacheProjectId(ctx) + "|" + targetDbId(ctx) + "|"
                + String.valueOf(ctx.getSourceSchema()) + "|"
                + String.valueOf(table.getName()).toUpperCase(java.util.Locale.ROOT) + "|"
                + String.valueOf(targetTable).toUpperCase(java.util.Locale.ROOT) + "|"
                + String.valueOf(ctx.getTargetSchema()) + "|" + sourceType + "|" + targetType
                + "|" + ctx.targetPreservesIdentifierCase(targetTable) + "|"
                + String.join(",", pkColumns) + "|" + signature;
    }

    private SameProductCopyPlan buildSameProductCopyPlan(Connection targetConn, TableMeta table,
                                                         String targetTable, SyncContext ctx,
                                                         List<String> pkColumns,
                                                         DatabaseType sourceType,
                                                         DatabaseType targetType) {
        List<ColumnMeta> sourceColumns = table.getColumns();
        if (sourceColumns == null || sourceColumns.isEmpty()) {
            return null;
        }
        Map<String, ColumnMeta> sourceByUpper = new HashMap<>();
        for (ColumnMeta column : sourceColumns) {
            if (column == null || column.getName() == null
                    || sourceByUpper.put(column.getName().toUpperCase(java.util.Locale.ROOT),
                            column) != null) {
                return null;
            }
        }
        Map<String, TargetTableVerifier.TargetColumnSnapshot> targetColumns;
        try {
            targetColumns = TargetTableVerifier.columnsSnapshot(targetConn,
                    ctx.getTargetSchema(), targetTable, targetType,
                    ctx.targetPreservesIdentifierCase(targetTable));
        } catch (SQLException | RuntimeException e) {
            return null;
        }
        if (targetColumns == null || targetColumns.isEmpty()) {
            return null;
        }
        for (TargetTableVerifier.TargetColumnSnapshot snapshot : targetColumns.values()) {
            if (snapshot.generated()) {
                return null;
            }
        }
        List<ColumnMeta> ordered = new ArrayList<>(sourceColumns.size());
        Set<String> placed = new HashSet<>();
        List<String> sourceNames = new ArrayList<>(sourceColumns.size());
        List<String> targetNames = new ArrayList<>(sourceColumns.size());
        Map<String, String> targetNameBySource = new HashMap<>();
        List<Integer> pkTypes = new ArrayList<>(pkColumns.size());
        List<String> pkTypeNames = new ArrayList<>(pkColumns.size());
        for (String pk : pkColumns) {
            if (pk == null) {
                return null;
            }
            ColumnMeta column = sourceByUpper.get(pk.toUpperCase(java.util.Locale.ROOT));
            if (column == null || !placed.add(column.getName().toUpperCase(java.util.Locale.ROOT))) {
                return null;
            }
            if (!PgCopyCsvTracker.supportsPkColumn(column.getJdbcType(),
                    column.getTypeName())) {
                return null;
            }
            ordered.add(column);
            pkTypes.add(column.getJdbcType());
            pkTypeNames.add(column.getTypeName());
        }
        for (ColumnMeta column : sourceColumns) {
            if (placed.add(column.getName().toUpperCase(java.util.Locale.ROOT))) {
                ordered.add(column);
            }
        }
        if (ordered.size() != sourceColumns.size()) {
            return null;
        }
        StringBuilder projection = new StringBuilder();
        for (ColumnMeta column : ordered) {
            String targetName = ctx.getConfig().targetColumnName(column.getName());
            if (targetName == null) {
                return null;
            }
            TargetTableVerifier.TargetColumnSnapshot targetColumn =
                    targetColumns.get(targetName.toUpperCase(java.util.Locale.ROOT));
            if (targetColumn == null || targetColumn.generated()
                    || !copyCompatibleType(column, targetColumn)) {
                return null;
            }
            if (targetNames.size() > 0) {
                projection.append(", ");
            }
            projection.append(ctx.getSourceDialect().quoteIdentifier(column.getName()));
            sourceNames.add(column.getName());
            String actualTargetName = targetColumn.name() == null
                    ? targetName : targetColumn.name();
            targetNames.add(actualTargetName);
            targetNameBySource.put(column.getName().toUpperCase(java.util.Locale.ROOT),
                    actualTargetName);
        }
        List<String> pkTargetNames = new ArrayList<>(pkColumns.size());
        for (String pk : pkColumns) {
            String mapped = targetNameBySource.get(pk.toUpperCase(java.util.Locale.ROOT));
            if (mapped == null) {
                return null;
            }
            pkTargetNames.add(mapped);
        }
        return new SameProductCopyPlan(projection.toString(), List.copyOf(sourceNames),
                List.copyOf(targetNames), List.copyOf(pkTargetNames),
                List.copyOf(pkTypes), List.copyOf(pkTypeNames));
    }

    private static boolean copyCompatibleType(ColumnMeta source,
                                               TargetTableVerifier.TargetColumnSnapshot target) {
        if (source.getJdbcType() != target.jdbcType()) {
            return false;
        }
        String sourceType = canonicalCopyType(source.getTypeName());
        String targetType = canonicalCopyType(target.typeName());
        return !sourceType.isEmpty() && sourceType.equals(targetType)
                && safeSameProductCopyType(sourceType);
    }

    /**
     * Only types whose PostgreSQL/Kingbase text form is canonical across servers. Locale- or
     * session-driven forms (money/cash, interval styles, exotic extension types) keep the
     * JDBC writer that renders normalized values; the common scalar types below cover normal
     * business tables without risking a locale-dependent COPY parse.
     */
    private static boolean safeSameProductCopyType(String canonicalType) {
        if (canonicalType.endsWith("[]") || canonicalType.startsWith("_")) {
            // PostgreSQL-family binary/text array wire forms are shared by PG, openGauss
            // and GaussDB; the copy compatibility check already requires both sides to
            // report the same canonical array type.
            return true;
        }
        return switch (canonicalType) {
            case "smallint", "integer", "bigint", "numeric", "real", "double precision",
                    "boolean", "char", "varchar", "text", "bytea", "date", "time", "timetz",
                    "timestamp", "timestamptz", "uuid", "json", "jsonb" -> true;
            default -> false;
        };
    }

    private static boolean pgCopyProduct(DatabaseType type) {
        return PgCopyBridge.familySupported(type);
    }

    private static String canonicalCopyType(String typeName) {
        if (typeName == null) {
            return "";
        }
        String type = typeName.trim().toLowerCase(java.util.Locale.ROOT);
        int paren = type.indexOf('(');
        if (paren >= 0) {
            type = type.substring(0, paren);
        }
        type = type.replaceAll("\\s+", " ").trim();
        return switch (type) {
            case "character varying", "varchar" -> "varchar";
            case "character", "char", "bpchar" -> "char";
            case "bigint", "int8" -> "bigint";
            case "integer", "int", "int4", "serial" -> "integer";
            case "smallint", "int2", "smallserial" -> "smallint";
            case "double precision", "float8" -> "double precision";
            case "real", "float4" -> "real";
            case "numeric", "decimal" -> "numeric";
            case "boolean", "bool" -> "boolean";
            case "timestamp without time zone", "timestamp" -> "timestamp";
            case "timestamp with time zone", "timestamptz" -> "timestamptz";
            case "time without time zone", "time" -> "time";
            case "time with time zone", "timetz" -> "timetz";
            default -> type;
        };
    }

    /**
     * Substitutes generated-page {@code ?} placeholders with safe PostgreSQL/Kingbase
     * literals so the query can be wrapped in server-side COPY (CopyManager has no bind
     * parameters). Returns null when a placeholder has an unsupported value type; callers
     * then fall back to the prepared-statement path.
     */
    private static String inlinePgCopyParams(String sql, List<Object> params) {
        if (sql == null) {
            return null;
        }
        int paramCount = params == null ? 0 : params.size();
        StringBuilder out = new StringBuilder(sql.length() + 32);
        int next = 0;
        char quote = 0;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (quote != 0) {
                out.append(c);
                if (c == quote) {
                    if (i + 1 < sql.length() && sql.charAt(i + 1) == quote) {
                        out.append(sql.charAt(++i));
                    } else {
                        quote = 0;
                    }
                }
                continue;
            }
            if (c == '\'' || c == '"' || c == '`') {
                quote = c;
                out.append(c);
                continue;
            }
            if (c == '?') {
                if (next >= paramCount) {
                    return null;
                }
                String literal = pgCopyLiteral(params.get(next++));
                if (literal == null) {
                    return null;
                }
                out.append(literal);
                continue;
            }
            out.append(c);
        }
        return next == paramCount ? out.toString() : null;
    }

    private static String pgCopyLiteral(Object value) {
        if (value == null) {
            return "NULL";
        }
        if (value instanceof Boolean flag) {
            return flag ? "TRUE" : "FALSE";
        }
        if (value instanceof Integer || value instanceof Long || value instanceof Short
                || value instanceof Byte || value instanceof java.math.BigInteger
                || value instanceof java.math.BigDecimal) {
            return value.toString();
        }
        if (value instanceof Float || value instanceof Double) {
            double number = ((Number) value).doubleValue();
            return Double.isFinite(number) ? value.toString() : null;
        }
        if (value instanceof byte[] bytes) {
            return "decode('" + java.util.HexFormat.of().formatHex(bytes) + "', 'hex')";
        }
        if (value instanceof java.sql.Timestamp timestamp) {
            // Use the same wall-clock text PreparedStatement.setTimestamp carries for the
            // zone-less timestamp cursor this is generated from.
            return pgStringLiteral(timestamp.toString());
        }
        if (value instanceof java.sql.Date date) {
            return pgStringLiteral(date.toString());
        }
        if (value instanceof java.sql.Time time) {
            return pgStringLiteral(time.toString());
        }
        if (value instanceof java.time.LocalDateTime dateTime) {
            return pgStringLiteral(dateTime.toString().replace('T', ' '));
        }
        if (value instanceof java.time.LocalDate date) {
            return pgStringLiteral(date.toString());
        }
        if (value instanceof java.time.LocalTime time) {
            return pgStringLiteral(time.toString());
        }
        if (value instanceof java.time.Instant instant) {
            return pgStringLiteral(instant.toString());
        }
        if (value instanceof java.time.OffsetDateTime offset) {
            return pgStringLiteral(offset.toString());
        }
        if (value instanceof java.time.ZonedDateTime zoned) {
            return pgStringLiteral(zoned.toOffsetDateTime().toString());
        }
        if (value instanceof CharSequence text) {
            return pgStringLiteral(text.toString());
        }
        return null;
    }

    private static String pgStringLiteral(String text) {
        if (text.indexOf('\u0000') >= 0) {
            return null;
        }
        String escaped = text.replace("\\", "\\\\")
                .replace("'", "''")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t");
        return "E'" + escaped + "'";
    }

    private WriteStats copyRows(Connection sourceConn, Connection targetConn, String selectSql,
                                List<Object> params, TableMeta table, String targetTable,
                                SyncContext ctx, List<String> pkTrack, PkCursor sink,
                                int batchSize, int fetchSize, boolean insertFirst,
                                boolean guardReplayedRows, boolean bulkMergeEligible,
                                boolean fullLoad)
            throws SQLException {
        return copyRows(sourceConn, targetConn, selectSql, params, table, targetTable, ctx,
                pkTrack, sink, batchSize, fetchSize, insertFirst, guardReplayedRows,
                bulkMergeEligible, fullLoad, null);
    }

    private WriteStats copyRows(Connection sourceConn, Connection targetConn, String selectSql,
                                List<Object> params, TableMeta table, String targetTable,
                                SyncContext ctx, List<String> pkTrack, PkCursor sink,
                                int batchSize, int fetchSize, boolean insertFirst,
                                boolean guardReplayedRows, boolean bulkMergeEligible,
                                boolean fullLoad, PageKeyScope pageScope)
            throws SQLException {
        SqlDialect targetDialect = ctx.getTargetDialect();
        List<String> pkColumns = table.getPrimaryKeys();

        boolean originalAutoCommit = targetConn.getAutoCommit();
        targetConn.setAutoCommit(false);

        // SQL Server rejects explicit identity-column values with error 544 unless the
        // session has run SET IDENTITY_INSERT ON for the target table. Only one table per
        // session can be armed, so it is switched off again in the finally below.
        // Decide from the TARGET catalog, not the source: a pre-created target may have a
        // plain key where the source is auto-increment (SET would fail with 8106), and a
        // target identity fed by an Oracle sequence has no source auto-increment flag (the
        // explicit insert would fail with 544).
        boolean hasIdentityColumn = false;
        // Only dialects that have the switch need the check (SQL Server; tests may use a
        // fake dialect that claims it).
        if (targetDialect.getSetIdentityInsertSql(ctx.getTargetSchema(), targetTable, true)
                != null) {
            java.util.Map<String, String> targetIdentities =
                    identityCastTypesCached(targetConn, ctx, targetTable);
            if (targetIdentities != null) {
                hasIdentityColumn = table.getColumns().stream()
                        .map(ColumnMeta::getName)
                        .anyMatch(name -> targetIdentities.keySet().stream()
                                .anyMatch(id -> id.equalsIgnoreCase(name)));
            } else {
                // The target catalog could not be read (permissions, a proxy, a test
                // double). Keep the historical source-flag behavior rather than never
                // arming; the failure mode is the old one, not a new one.
                hasIdentityColumn = table.getColumns().stream()
                        .anyMatch(ColumnMeta::isAutoIncrement);
            }
        }
        String identityOn = hasIdentityColumn
                ? targetDialect.getSetIdentityInsertSql(ctx.getTargetSchema(), targetTable, true)
                : null;

        WriteStats total = new WriteStats();
        boolean identityArmed = false;
        // PostgreSQL-family drivers only honor a fetch size inside a transaction; opening one
        // around the read is what makes a large source stream instead of landing in a heap
        // buffer. Other families read the same rows with autocommit untouched.
        SourceReadSession sourceRead = null;
        // The meter starts before the page query, so elapsed is the pass's real wall time and
        // rows/s cannot look healthy while most of the time is spent waiting for the cursor.
        FullLoadPathChoice pathChoice = new FullLoadPathChoice();
        ThroughputMeter throughput = new ThroughputMeter(table.getName());
        if (fullLoad) {
            throughput.setPathSummarySupplier(() ->
                    pathChoice.logSuffix(this::reasonDescription));
        }
        // Same-product PostgreSQL/Kingbase full loads can stream the source server's COPY
        // output straight into the target COPY input, avoiding JDBC row mapping and CSV
        // rendering entirely. Only an empty-target direct load (plain COPY INSERT) qualifies;
        // every unsupported shape returns null and continues on the established path.
        WriteStats direct;
        try {
            direct = trySameProductPgCopy(sourceConn, targetConn, selectSql, params,
                    table, targetTable, ctx, pkColumns, insertFirst, bulkMergeEligible, sink,
                    throughput, pathChoice, pageScope);
            if (direct == null) {
                direct = trySameInstanceFamilyServerCopy(sourceConn, targetConn, selectSql,
                        params, table, targetTable, ctx, pkColumns, insertFirst,
                        bulkMergeEligible, sink, throughput, pathChoice, identityOn,
                        pageScope);
            }
        } catch (SQLException | RuntimeException e) {
            rollbackQuietly(targetConn);
            restoreTargetAutoCommit(targetConn, originalAutoCommit);
            throw e;
        }
        if (direct != null) {
            recordFullLoadPath(ctx, table, pathChoice, fullLoad);
            restoreTargetAutoCommit(targetConn, originalAutoCommit);
            return direct;
        }
        if (pathChoice.path == null) {
            pathChoice.hit(FullLoadPathStats.Path.JDBC_COPY);
        }
        if (pathChoice.reason == null) {
            pathChoice.skip(FullLoadPathStats.Reason.STANDARD_PATH, null);
        }
        long queryStarted = System.nanoTime();
        try (PreparedStatement select = sourceConn.prepareStatement(selectSql)) {
            sourceRead = SourceReadSession.begin(sourceConn, needsSourceTransaction(ctx));
            // The copy itself: its duration grows with the table, so it takes the copy budget
            // rather than the short-statement bound that a wedged statement is meant to hit.
            JdbcUtil.applyQueryTimeout(select, properties.getCopyTimeoutSeconds());
            if (identityOn != null) {
                try (Statement idStmt = targetConn.createStatement()) {
                    idStmt.execute(identityOn);
                }
                identityArmed = true;
            }
            // The dialect decides how to ask its driver for a streamed read: MySQL-protocol
            // sources need the Integer.MIN_VALUE sentinel, everyone else honors the
            // configured fetch size.
            select.setFetchSize(ctx.getSourceDialect().streamingFetchSize(fetchSize));
            for (int i = 0; i < params.size(); i++) {
                JdbcRowMapper.bindParameter(select, i + 1, params.get(i),
                        ctx.getSourceDialect());
            }

            try (ResultSet rs = select.executeQuery()) {
                throughput.recordQuery(System.nanoTime() - queryStarted);
                ResultSetMetaData md = rs.getMetaData();
                List<String> columns = JdbcRowMapper.columnNames(md);
                List<Integer> jdbcTypes = JdbcRowMapper.columnTypes(md);
                List<String> typeNames = JdbcRowMapper.columnTypeNames(md);
                // A target column the catalog marks generated/computed cannot be named in
                // an INSERT/UPDATE (PostgreSQL "cannot insert a non-DEFAULT value", MySQL
                // 3105, SQL Server 271, Oracle ORA-54013). The target computes it, so omit
                // it from the WRITE list. The read plan keeps every source column — it
                // addresses the result set by ordinal — and the projection is applied to
                // sqlColumns/bindOrder only. A generated PRIMARY KEY stays in the write
                // list: there is no valid value to bind, and the existing hard error names
                // it instead of silently mis-keying the upsert.
                Set<String> generatedTargets =
                        generatedTargetColumns(targetConn, ctx, targetTable);
                List<String> writtenColumns = columns;
                Set<String> skippedReadColumns = Set.of();
                // Two source columns that differ only in case cannot be told apart by the
                // upper-cased catalog set; filtering could silently drop the real one. Such
                // a schema keeps the old behaviour (the generated column then fails the
                // write visibly) instead of writing the wrong column list.
                if (!generatedTargets.isEmpty() && !hasCaseOnlyDuplicates(columns)) {
                    List<String> kept = new ArrayList<>(columns.size());
                    List<String> dropped = new ArrayList<>();
                    for (String name : columns) {
                        boolean generated = generatedTargets.contains(
                                name.toUpperCase(java.util.Locale.ROOT));
                        boolean key = pkColumns.stream()
                                .anyMatch(pk -> pk.equalsIgnoreCase(name));
                        if (generated && !key) {
                            dropped.add(name);
                        } else {
                            kept.add(name);
                        }
                    }
                    if (!dropped.isEmpty()) {
                        String notice = projectScope(ctx) + ":generated:" + targetTable;
                        if (generatedColumnNotices.add(notice)) {
                            log.warn("Target table {} declares generated column(s) {}; writes"
                                    + " omit them and the target computes their values",
                                    targetTable, dropped);
                        }
                        writtenColumns = kept;
                        // The write list omits every generated column, but a column the
                        // cursor/PK tracker reads in-memory is still needed: skipping it
                        // would leave 'new cursor value' null and the incremental scan
                        // would re-read the same window forever. Read it, just do not
                        // write it.
                        Set<String> skip = new HashSet<>();
                        for (String name : dropped) {
                            boolean tracked = pkTrack != null && pkTrack.stream()
                                    .anyMatch(pk -> pk.equalsIgnoreCase(name));
                            if (!tracked) {
                                skip.add(name);
                            }
                        }
                        skippedReadColumns = skip;
                    }
                }
                Set<String> writtenUpper = new HashSet<>(writtenColumns.size());
                for (String name : writtenColumns) {
                    writtenUpper.add(name.toUpperCase(java.util.Locale.ROOT));
                }
                // Target metadata by name, so a column's type can be refined by the dialect:
                // a text LOB lands in a CLOB and must be bound (and null-typed) as one.
                Map<String, ColumnMeta> metaByColumn = new HashMap<>();
                for (ColumnMeta column : table.getColumns()) {
                    metaByColumn.put(column.getName().toUpperCase(java.util.Locale.ROOT), column);
                }
                // PG-family targets can store a quoted identifier in a different case than
                // the source reports (Vastbase's lower_case_column_names, for one). Quote the
                // target catalog's spelling so the upsert can resolve its columns.
                Map<String, String> spellings = targetDialect instanceof VastbaseDialect
                        && !hasCaseOnlyDuplicates(columns)
                        ? targetColumnSpellings(targetConn, ctx, targetTable, columns)
                        : Map.of();
                List<String> sqlColumns = writtenColumns;
                List<String> sqlPkColumns = pkColumns;
                if (!spellings.isEmpty()) {
                    sqlColumns = writtenColumns.stream()
                            .map(c -> spellings.getOrDefault(
                                    c.toUpperCase(java.util.Locale.ROOT), c))
                            .toList();
                    sqlPkColumns = pkColumns.stream()
                            .map(c -> spellings.getOrDefault(
                                    c.toUpperCase(java.util.Locale.ROOT), c))
                            .toList();
                }
                Map<String, Integer> typeByColumn = new HashMap<>();
                Map<String, String> typeNameByColumn = new HashMap<>();
                // [precision, scale] per column, read off the source metadata exactly as the
                // mssql driver would read them from a ResultSet source: the TDS bulk stream
                // encodes them as column metadata, so decimal/datetime2 columns sent as 0/0
                // would land truncated. Only the SQL Server bulk path consumes the map.
                Map<String, int[]> precisionScaleByColumn = new HashMap<>();
                // Target-dialect DDL declarations per result column, so dialects whose upsert
                // needs typed markers (DB2 MERGE, SQL0418) can wrap each placeholder in CAST.
                Map<String, String> declarationByColumn = new HashMap<>();
                for (int i = 0; i < columns.size(); i++) {
                    String sourceName = columns.get(i);
                    String upper = sourceName.toUpperCase(java.util.Locale.ROOT);
                    if (!writtenUpper.contains(upper)) {
                        continue;             // target computes this generated column
                    }
                    int effectiveType = effectiveTargetType(ctx.effectiveSourceType(), jdbcTypes.get(i),
                            typeNames.get(i), md.getPrecision(i + 1));
                    ColumnMeta columnMeta = metaByColumn.get(upper);
                    String targetName = spellings.isEmpty() ? sourceName
                            : spellings.getOrDefault(upper, sourceName);
                    typeByColumn.put(targetName, bindTypeFor(targetDialect, columnMeta,
                            ctx.effectiveSourceType(), effectiveType, typeNames.get(i)));
                    typeNameByColumn.put(targetName, typeNames.get(i));
                    precisionScaleByColumn.put(targetName,
                            bulkPrecisionScale(targetDialect, columnMeta,
                                    ctx.effectiveSourceType(), effectiveType,
                                    md.getPrecision(i + 1), md.getScale(i + 1)));
                    if (columnMeta != null) {
                        String mapped = targetDialect.mapType(columnMeta,
                                ctx.effectiveSourceType());
                        String castable = mapped == null ? null : targetDialect.castType(mapped);
                        if (castable != null) {
                            declarationByColumn.put(targetName, castable);
                        }
                    }
                }

                // SQL Server presets bind strings as varchar (sendStringParametersAsUnicode
                // = false) to keep varchar predicates index-seekable. A string bound into an
                // NVARCHAR column would then be encoded in the database codepage and lose
                // characters outside it, so the bind type comes from the TARGET column.
                if (ctx.getTargetConfig() != null
                        && ctx.getTargetConfig().effectiveType() == DatabaseType.SQLSERVER) {
                    Set<String> unicode = unicodeTextColumns(targetConn, ctx, targetTable);
                    if (!unicode.isEmpty()) {
                        for (int i = 0; i < sqlColumns.size(); i++) {
                            String column = sqlColumns.get(i);
                            if (unicode.contains(column.toUpperCase(java.util.Locale.ROOT))
                                    && isTextBindType(typeByColumn.get(column))) {
                                typeByColumn.put(column, Types.NVARCHAR);
                            }
                        }
                    }
                    // mssql-jdbc has no CLOB/BLOB encoder in writeTypeInfo, but by this
                    // point every value is a String/byte[] (or a value the row writer
                    // materializes). Naming the NVARCHAR/VARBINARY parameter keeps
                    // SQLServerBulkCopy engaged for text/binary LOB tables instead of
                    // failing every segment and falling back; the batched fallback binds
                    // these types correctly too.
                    for (Map.Entry<String, Integer> entry : typeByColumn.entrySet()) {
                        entry.setValue(sqlServerBulkBindType(entry.getValue()));
                    }
                }

                // A table an external migration tool created keeps the tool's types, typically
                // Oracle-flavoured blob columns. The JDBC type code is binary for both blob and
                // bytea, so only the catalog tells them apart — and the driver declares a
                // different parameter type for each. Empty when the dialect does not need it or
                // the metadata cannot be read; every binary value then keeps the bytea bind.
                Set<String> blobColumns = blobColumnNames(targetConn, ctx, targetTable,
                        targetDialect, jdbcTypes);

                boolean emulateUpsert = pkColumns.isEmpty()
                        || (targetDialect instanceof GenericSqlDialect
                            && !((GenericSqlDialect) targetDialect).supportsNativeUpsert())
                        // openGauss/GaussDB cannot assign a key column in ON DUPLICATE KEY
                        // UPDATE, so a table whose columns are all key has no valid native
                        // form: emulate it (the exists-probe makes the duplicate a no-op).
                        || (targetDialect.emulatesKeyOnlyUpsert()
                            && coversAllColumns(sqlPkColumns, sqlColumns))
                        // Vastbase's native ON CONFLICT has no place for the guard, so a
                        // guarded incremental window is written UPDATE-then-INSERT; bulk
                        // loads keep the single statement.
                        || (guardReplayedRows && targetDialect.emulatesUpsertGuard());
                boolean emulated = emulateUpsert && !sqlPkColumns.isEmpty();

                // Non-empty target: stage the chunk, then merge it with one set-based
                // statement. PG stages through COPY; MySQL stages through the ordinary
                // batched INSERT (no COPY protocol). A failed staging attempt breaks the
                // table latch and the caller retries the chunk through the batched upsert.
                // KingbaseES V9 (PostgreSQL compatibility mode) was verified on a real
                // instance: UNLOGGED CTAS, ON CONFLICT/EXCLUDED and the COPY bridge all work.
                // An Oracle-mode database would refuse the DDL at staging creation and fall
                // back to the batched upsert.
                boolean pgTarget = ctx.getTargetConfig() != null
                        && (ctx.getTargetConfig().effectiveType() == DatabaseType.POSTGRESQL
                            || ctx.getTargetConfig().effectiveType() == DatabaseType.KINGBASE);
                boolean mysqlTarget = ctx.getTargetConfig() != null
                        && ctx.resolveTargetFamily() == DatabaseType.DialectFamily.MYSQL;
                // Native Oracle, DM8 (verified CTAS + MERGE) and SQL Server.
                boolean oracleTarget = ctx.getTargetConfig() != null
                        && ctx.getTargetConfig().effectiveType() == DatabaseType.ORACLE;
                boolean dmTarget = ctx.getTargetConfig() != null
                        && ctx.getTargetConfig().effectiveType() == DatabaseType.DM;
                boolean yashanTarget = ctx.getTargetConfig() != null
                        && ctx.getTargetConfig().effectiveType() == DatabaseType.YASHANDB;
                boolean sqlserverTarget = ctx.getTargetConfig() != null
                        && ctx.getTargetConfig().effectiveType() == DatabaseType.SQLSERVER;
                boolean stagingSupported = !emulated && (pgTarget
                        ? properties.isPgCopyBaseline() && blobColumns.isEmpty()
                                && PgCopyBridge.available(targetConn,
                                        ctx.getTargetConfig().getType())
                        : mysqlTarget || oracleTarget || dmTarget || yashanTarget
                                || sqlserverTarget);
                String stagingTable = null;
                String stagingKey = null;
                if (bulkMergeEligible && bulkMergeEnabled(ctx)
                        && !insertFirst && !pkColumns.isEmpty() && stagingSupported
                        && (!fullLoad || properties.getBulkMergeMinRows() <= 0
                                || table.getApproximateRowCount() == null
                                || table.getApproximateRowCount()
                                        >= properties.getBulkMergeMinRows())
                        // Only a staging failure disables staging. A broken COPY/LOAD DATA
                        // latch merely means the empty staging table is filled through the
                        // ordinary batched INSERT; the set-based merge still applies.
                        && !stagingLatch(ctx, targetTable).broken()) {
                    stagingKey = stagingReuseKey(ctx, targetTable);
                    Long blockedUntil = stagingUnavailableUntil.get(stagingKey);
                    if (blockedUntil != null && System.currentTimeMillis() < blockedUntil) {
                        // The target already refused this table's staging DDL; use the
                        // batched upsert directly instead of repeating the failure.
                        stagingKey = null;
                    } else {
                        String reusable = reusableStagingTables.get(stagingKey);
                        if (reusable != null
                                && truncateStagingTable(targetConn, ctx, reusable)) {
                            stagingTable = reusable;
                        } else {
                            if (reusable != null) {
                                reusableStagingTables.remove(stagingKey);
                                dropStagingTableQuietly(targetConn, ctx, reusable);
                            }
                            stagingTable = createStagingTable(targetConn, ctx, targetTable,
                                    sqlColumns);
                            if (stagingTable != null) {
                                reusableStagingTables.put(stagingKey, stagingTable);
                                stagingUnavailableUntil.remove(stagingKey);
                            } else {
                                stagingUnavailableUntil.put(stagingKey,
                                        System.currentTimeMillis()
                                                + STAGING_UNAVAILABLE_TTL_MS);
                            }
                        }
                    }
                }
                final String stagingKeyForCleanup = stagingKey;
                boolean keepStaging = false;
                String writeTable = stagingTable != null ? stagingTable : targetTable;
                // The staging table is empty by construction, so the INSERT-first shape
                // applies to it even though the real target already holds rows.
                boolean insertFirstWrite = stagingTable != null || insertFirst;

                // An INSERT has no match clause, so the key columns only decide that shape —
                // the cursor and replay logic above keeps using the real key list.
                List<String> statementKeys = insertFirstWrite ? List.of() : sqlPkColumns;
                // One dictionary read per table per pass — and none at all when the answer
                // cannot be used: insert-first ignores the guard (empty statement keys), and
                // an emulated full load never guards replayed rows. Oracle/MySQL dictionary
                // queries are ms-scale; a 50-table 2s poll used to pay ~25 of them a second
                // for answers thrown away.
                boolean canGuard = !insertFirst && !(emulated && !guardReplayedRows)
                        && (emulated || targetDialect.supportsUpsertGuard())
                        && canGuardUnchangedRows(targetConn, ctx, targetTable, sqlColumns,
                                sqlPkColumns);
                String upsertSql = targetDialect.getUpsertSql(ctx.getTargetSchema(), targetTable,
                        sqlColumns, statementKeys, typeByColumn, canGuard, declarationByColumn);
                // A MySQL staging pass writes a plain INSERT into the staging table (no keys
                // there); the merge afterwards moves it into the real target.
                String writeUpsertSql = stagingTable == null ? upsertSql
                        : targetDialect.getUpsertSql(ctx.getTargetSchema(), stagingTable,
                                sqlColumns, List.of());
                if (stagingTable != null && properties.isOracleDirectPathBaseline()
                        && !emulated && ctx.getTargetConfig() != null
                        && (ctx.getTargetConfig().effectiveType() == DatabaseType.ORACLE
                            || ctx.getTargetConfig().effectiveType()
                                    == DatabaseType.YASHANDB)) {
                    // The staging table is empty and trigger-free: the direct-path hint is
                    // exactly as safe there as on the empty-target INSERT shortcut.
                    writeUpsertSql = targetDialect.directPathInsertSql(writeUpsertSql);
                }
                List<String> bindOrder = targetDialect.upsertBindOrder(sqlColumns, statementKeys);
                // A keyless table has no key to absorb a partial replay. Commit only at the
                // end of the pass so a retried chunk rolls the whole thing back; per-batch
                // commits left the first batches in the target and the retry re-inserted
                // them as plain INSERT duplicates (full load included). Keyed tables keep
                // the batch cadence because an upsert can be replayed safely.
                boolean commitEachBatch = !pkColumns.isEmpty();

                if (pkColumns.isEmpty()) {
                    // Without a key there is no way to identify an existing row, so repeated
                    // delivery would duplicate data. Warn loudly; the user should add a key or
                    // accept insert-only semantics.
                    log.warn("Table {} has no primary key: writes cannot be made idempotent, so "
                            + "a retry may duplicate rows. Add a primary key for safe sync.",
                            table.getName());
                }


                ColumnCleanser cleanser = ColumnCleanser.forTable(
                        ctx.getConfig(), table.getName());
                LobReadPolicy lobPolicy = buildLobPolicy(ctx.getSourceDialect(), table, columns, md,
                        pkColumns, pkTrack, cleanser, emulated,
                        !ctx.getSourceDialect().streamsValidAcrossColumns(),
                        ctx.resolveTargetFamily() == DatabaseType.DialectFamily.MYSQL);
                // An emulated upsert binds the same row up to three times, and a source whose
                // driver invalidates a stream once the next column is read cannot keep a live
                // reader at all: both cases need the value on disk before the row moves on.
                LobSpillSession spillSession = lobPolicy.largeMode() == LobReadPolicy.Mode.SPILL
                        ? spillStore().open() : null;
                // One plan for the whole table: the LOB mode and normalizer decision are
                // functions of the column, and re-deriving them per row cost ~9% of a
                // single-worker full load.
                RowReadPlan readPlan = RowReadPlan.of(
                        columns, jdbcTypes, typeNames, lobPolicy, skippedReadColumns, table,
                        ctx.resolveTargetFamily() == DatabaseType.DialectFamily.SQLSERVER);
                // Streamed columns no longer disqualify COPY: the writer materializes a
                // replayable value from its spill file, or a one-shot value from the live
                // stream up to sync.pg-copy-stream-lob-max-bytes, and spills anything larger
                // for the batched fallback. The LOB policy stays as before.
                // Binary COPY encoding follows the TARGET column shape, not the source bind
                // type: PG-family products share the family but not every text/binary mapping
                // (jsonb carries a version byte while text does not; a source uuid into a
                // varchar column must stay text). The catalog snapshot is cached per table.
                Map<String, Integer> binaryTypeByColumn = typeByColumn;
                Map<String, String> binaryTypeNameByColumn = typeNameByColumn;
                if (properties.isPgCopyBaseline() && ctx.getTargetConfig() != null
                        && PgCopyBridge.familySupported(ctx.getTargetConfig().getType())) {
                    Map<String, TargetTableVerifier.TargetColumnSnapshot> targetColumns =
                            targetColumnSnapshot(targetConn, ctx, targetTable);
                    if (!targetColumns.isEmpty()) {
                        Map<String, Integer> targetTypes = new HashMap<>();
                        Map<String, String> targetTypeNames = new HashMap<>();
                        boolean complete = true;
                        for (String column : sqlColumns) {
                            TargetTableVerifier.TargetColumnSnapshot snapshot =
                                    targetColumns.get(column.toUpperCase(java.util.Locale.ROOT));
                            if (snapshot == null) {
                                complete = false;
                                break;
                            }
                            targetTypes.put(column, PgCopyBinaryRenderer.targetJdbcType(snapshot.jdbcType(),
                                    snapshot.typeName()));
                            targetTypeNames.put(column, snapshot.typeName());
                        }
                        if (complete) {
                            binaryTypeByColumn = targetTypes;
                            binaryTypeNameByColumn = targetTypeNames;
                        }
                    }
                }
                boolean pgBinaryCopy = properties.isPgCopyBaseline()
                        && ctx.getTargetConfig() != null
                        && PgCopyBridge.availableForBinaryCopy(targetConn,
                                ctx.getTargetConfig().getType())
                        && PgCopyBinaryRenderer.supportsAll(binaryTypeByColumn,
                                binaryTypeNameByColumn, sqlColumns);
                String baseCopyStatement = properties.isPgCopyBaseline() && insertFirstWrite
                        && !emulated && commitEachBatch && blobColumns.isEmpty()
                        // A table whose streamed values cannot be materialized (the knob is
                        // 0) must keep the native writer: buffering its one-shot streams and
                        // binding them after the cursor moved is invalid by LobReadPolicy.
                        && (properties.getPgCopyStreamLobMaxBytes() > 0
                                || !readPlan.mayStreamLobValue())
                        // A table whose latch broke earlier in this pass (or within the
                        // 5-minute TTL) must not re-enter the COPY writer either.
                        && !copyLatch(ctx, targetTable).broken()
                        && ctx.getTargetConfig() != null
                        && PgCopyBridge.familySupported(ctx.getTargetConfig().getType())
                        && (ctx.getTargetConfig().effectiveType() == DatabaseType.POSTGRESQL
                                || pgBinaryCopy || !PgCopyBridge.hasBinaryType(jdbcTypes))
                        && (PgCopyBridge.available(targetConn, ctx.getTargetConfig().getType())
                                || pgBinaryCopy)
                        ? PgCopyBridge.copyInSqlWithFormat(targetDialect.getCopyInSql(
                                ctx.getTargetSchema(), writeTable, sqlColumns), pgBinaryCopy)
                        : null;
                String copyStatement = baseCopyStatement;
                try {
                    // The same comparability rule the native guard follows: a target column
                    // whose values cannot be compared would make the conditioned UPDATE fail
                    // on every row, so such a table keeps the plain update-then-insert (and
                    // its extra log line for a replayed row) instead.
                    boolean guardEmulated = guardReplayedRows && canGuard;
                    // COPY 快路径的条件：首趟 INSERT 捷径、非模拟 upsert、有主键、无二进制
                    // LOB 绑定列、原生 PG/Kingbase 驱动。流式大字段不再排除——渲染时按上限
                    // 物化（可重放值读落盘文件，一次性值直接读源流）；超过上限的值落盘后让
                    // 该表余下行走批量 upsert，而不是把大值整块读进堆内存。段失败回落批量
                    // upsert，块级重试仍走原生 upsert 吸收重复。
                    String copySql = copyStatement;
                    boolean pgCopy = copySql != null;
                    // Carried past the writer assignment below: a fresh WriteStats replaces
                    // `total`, so the reason has to be attached to whatever the writer returns.
                    String copySkipNotice = !pgCopy && insertFirst
                            ? pgCopySkipNotice(emulated, !pkColumns.isEmpty(), blobColumns,
                                    jdbcTypes, targetConn, copyStatement, ctx)
                            : null;
                // SQL Server 的批量拷贝协议（mssql-jdbc 自带，6.x 起稳定）：与 PG COPY 同
                // 一套门槛与回落语义；两个快路径互斥（族不同，自然只有一个成立）。
                // SQL Server 的批量拷贝协议与 PG COPY 同口径。流式大字段不再排除：
                // writeWithSqlServerBulk 会像 COPY 一样按上限物化，超限值落盘后该段
                // 直接走批量 upsert；不再为 BulkCopy 把大值整块读进堆内存。
                boolean mssqlBulk = !pgCopy
                        && properties.isMssqlBulkBaseline() && insertFirstWrite && !emulated
                        && commitEachBatch
                        // The bulk fallback is a plain batched upsert with no immediate-
                        // execution path for a live stream, so a table with streamed columns
                        // may enter this writer only when materialization is enabled.
                        && (properties.getMssqlBulkStreamLobMaxBytes() > 0
                                || !readPlan.mayStreamLobValue())
                        && ctx.getTargetConfig() != null
                        && ctx.getTargetConfig().effectiveType() == DatabaseType.SQLSERVER
                        // mssql-jdbc's writeTypeInfo has no CLOB/BLOB/OTHER/ARRAY case:
                        // such a bind type throws R_BulkTypeNotSupported for every segment
                        // (after materializing its LOBs), so the fast path must not engage.
                        && bulkCopyEncodable(typeByColumn)
                        && !copyLatch(ctx, targetTable).broken()
                        && SqlServerBulkCopyBridge.available(targetConn);
                String bulkSkipNotice = !mssqlBulk && insertFirst
                        ? mssqlBulkSkipNotice(emulated, !pkColumns.isEmpty(), targetConn, ctx)
                        : null;
                // MySQL has no COPY/BulkCopy protocol. LOAD DATA LOCAL INFILE is its bulk
                // path: rows go to a local TSV and the server parses it in one statement.
                // It is used only for an empty write target (the real table on a first load,
                // or the staging table); binary/temporal-with-zone values stay on the
                // batched path because the text format cannot carry them faithfully.
                // The server's local_infile is probed once per target: OFF means the
                // statement can only fail (error 3948), so the batched path is chosen
                // without rendering a doomed segment.
                boolean mysqlLoadData = properties.isMysqlLoadDataBaseline()
                        && !pgCopy && !mssqlBulk && !emulated
                        && ctx.resolveTargetFamily() == DatabaseType.DialectFamily.MYSQL
                        && insertFirstWrite
                        && commitEachBatch
                        // Binary values are rendered as hex and loaded through a per-column
                        // user variable + UNHEX(...); they no longer disqualify the table.
                        && blobColumns.isEmpty()
                        // Same contract as COPY/BulkCopy: streamed values are materialized
                        // up to the cap, so an ordinary TEXT column no longer disqualifies
                        // the whole table. A cap of 0 keeps the old "batch only" behavior.
                        && (properties.getMysqlLoadDataStreamLobMaxBytes() > 0
                                || !readPlan.mayStreamLobValue())
                        && !hasTemporalWithZone(jdbcTypes, typeNames)
                        && !copyLatch(ctx, targetTable).broken()
                        // A server with local_infile=OFF rejects every LOAD DATA with
                        // error 3948. Ask once per target instead: the old blind attempt
                        // rendered a whole segment to disk and logged a WARN per table on
                        // every full load only to fall back anyway.
                        && mysqlLocalInfileEnabled(targetConn, ctx);
                // Oracle 直接路径：装饰首趟 INSERT 捷径语句为 APPEND_VALUES（提示是建议
                // 性的，不适用时优化器自动忽略）。目标表带 INSERT 触发器的部署应关闭
                // sync.oracle-direct-path-baseline——直接路径按设计跳过触发器。达梦同族
                // 方言但语义不同，类型闸只放原生 Oracle。
                boolean oracleDirectPath = stagingTable == null
                        && properties.isOracleDirectPathBaseline()
                        && insertFirst && !emulated
                        && commitEachBatch
                        && ctx.getTargetConfig() != null
                        && (ctx.getTargetConfig().effectiveType() == DatabaseType.ORACLE
                            || ctx.getTargetConfig().effectiveType()
                                    == DatabaseType.YASHANDB);
                if (oracleDirectPath) {
                    // The native writer consumes writeUpsertSql (upsertSql only feeds the
                    // PG COPY fallback), so decorating upsertSql here was a dead
                    // assignment: Oracle's empty-target shortcut never actually ran with
                    // APPEND_VALUES. The staging insert was already decorated above.
                    writeUpsertSql = ctx.getTargetDialect().directPathInsertSql(writeUpsertSql);
                }
                String standardWriter = stagingTable != null ? "staging-merge"
                        : pgCopy ? (pgBinaryCopy ? "pg-copy-binary" : "pg-copy-csv")
                        : mssqlBulk ? "sqlserver-bulkcopy"
                        : mysqlLoadData ? "mysql-load-data"
                        : oracleDirectPath ? "oracle-direct-path"
                        : emulated ? "emulated-upsert" : "jdbc-batch";
                pathChoice.hit(FullLoadPathStats.Path.JDBC_COPY, standardWriter);
                int bulkRows = Math.max(batchSize, properties.getBulkSegmentRows());
                try {
                    total = pgCopy
                            // 渲染顺序与 COPY 列清单同源（sqlColumns），不跟 bindOrder 走：
                            // 今天 PG 的两者相同，但未来某个方言覆写 bindOrder 时 COPY 不能静默错位。
                            // The fallback statement must target the same table the COPY
                            // writes: the staging insert when staging, so a failed COPY can
                            // still fill staging in batches and keep the set-based merge.
                            ? writeWithPgCopy(targetConn, copySql, writeUpsertSql, sqlColumns,
                                    bindOrder,
                                    pgBinaryCopy ? binaryTypeByColumn : typeByColumn,
                                    pgBinaryCopy ? binaryTypeNameByColumn : typeNameByColumn,
                                    rs, readPlan,
                                    ctx, cleanser, pkTrack, sink, throughput, bulkRows,
                                    spillSession, commitEachBatch,
                                    copyLatch(ctx, targetTable), pgBinaryCopy)
                            : mssqlBulk
                                ? writeWithSqlServerBulk(targetConn, sqlColumns, bindOrder, sqlPkColumns,
                                        typeByColumn, precisionScaleByColumn, rs, readPlan, ctx,
                                        cleanser, pkTrack, sink,
                                        throughput, bulkRows, spillSession, commitEachBatch,
                                        writeTable, copyLatch(ctx, targetTable),
                                        stagingTable != null)
                                : mysqlLoadData
                                ? writeWithMySqlLoadData(targetConn, writeTable, sqlColumns,
                                        bindOrder, typeByColumn, rs, readPlan, ctx, cleanser,
                                        pkTrack, sink, throughput, bulkRows, spillSession,
                                        commitEachBatch, copyLatch(ctx, targetTable))
                                : emulated
                                ? writeWithEmulatedUpsert(targetConn, targetTable, sqlColumns, sqlPkColumns,
                                        typeByColumn, blobColumns, rs, readPlan, ctx, cleanser, pkTrack,
                                        sink, throughput, batchSize, spillSession, guardEmulated)
                                : writeWithNativeUpsert(targetConn, writeUpsertSql, bindOrder,
                                        typeByColumn, blobColumns, rs, readPlan, ctx, cleanser,
                                        pkTrack, sink, throughput, batchSize, spillSession,
                                        commitEachBatch);
                } catch (SQLException | RuntimeException e) {
                    if (e instanceof StopRequestedException || e instanceof LockLostException
                            || e instanceof PoolContentionException) {
                        throw e;
                    }
                    if (stagingTable != null) {
                        // Any failure while writing the staging table means the chunk retry
                        // must not pick staging again. The protocol latch is broken too, so
                        // the retry's batched path does not re-probe the same broken COPY/
                        // LOAD DATA.
                        stagingLatch(ctx, targetTable).breakCopy(
                                "staging load failed: " + e.getMessage());
                        if (!(e instanceof StagingFallbackException)) {
                            copyLatch(ctx, targetTable).breakCopy(
                                    "staging load failed: " + e.getMessage());
                            throw new StagingFallbackException(
                                    "staging load failed: " + e.getMessage(), e);
                        }
                    }
                    if (e instanceof SQLException sql) {
                        throw sql;
                    }
                    throw (RuntimeException) e;
                }
                    // The writer's own notice (COPY/bulk failed or was disabled at runtime)
                    // wins; otherwise explain why the fast path never engaged.
                    if (total.notice == null) {
                        total.notice = copySkipNotice != null ? copySkipNotice : bulkSkipNotice;
                    }
                    if (stagingTable != null) {
                        // The staging COPY segments have committed; one set-based merge now
                        // moves the chunk into the real target. The following DROP rides in
                        // the same transaction, committed by the pass's final commit.
                        try {
                            boolean guardStagingMerge = guardReplayedRows && !fullLoad && canGuard;
                            int mergedRows = mergeStagingTable(targetConn, ctx, targetTable,
                                    stagingTable, sqlColumns, sqlPkColumns, guardStagingMerge);
                            if (!fullLoad) {
                                total.inserted = 0;
                                total.updated = 0;
                                total.unclassified = Math.min(total.read,
                                        Math.max(0L, mergedRows));
                            }
                        } catch (SQLException | RuntimeException e) {
                            // A stop/lease loss after the merge must propagate as control flow,
                            // not be mistaken for a staging failure and replayed.
                            if (e instanceof StopRequestedException
                                    || e instanceof LockLostException
                                    || e instanceof PoolContentionException) {
                                throw e;
                            }
                            // A merge the target refuses (an Oracle-mode Kingbase rejecting
                            // ON CONFLICT, a data/unique conflict) must not trap the chunk
                            // in a staging retry loop: break the latch so the retry uses
                            // the established batched path and reports its own error.
                            // Connector/J closes the connection and then throws an unchecked
                            // NativeSession.getCancelTimer NPE on a lost target connection;
                            // catching only SQLException bypassed this fallback and replayed
                            // the same failing merge until the whole baseline failed.
                            stagingLatch(ctx, targetTable).breakCopy(
                                    "staging merge failed: " + e.getMessage());
                            copyLatch(ctx, targetTable).breakCopy(
                                    "staging merge failed: " + e.getMessage());
                            throw new StagingFallbackException(
                                    "staging merge failed: " + e.getMessage(), e);
                        }
                        // Full-load chunks keep the table for the next chunk on this thread;
                        // the next copyRows TRUNCATEs it and the load's finally drops it.
                        // Incremental windows are one pass and drop it below.
                        keepStaging = fullLoad;
                    }
                } finally {
                    if (spillSession != null) {
                        spillSession.close();
                    }
                    if (stagingTable != null && !keepStaging) {
                        // A failed pass leaves the staging table behind only if the drop
                        // cannot run on an aborted transaction; the next full load's
                        // cleanup removes it.
                        dropStagingTableQuietly(targetConn, ctx, stagingTable);
                        if (stagingKeyForCleanup != null) {
                            reusableStagingTables.remove(stagingKeyForCleanup);
                        }
                    }
                }
                // INSERT-first has no upsert key, so the driver's affected count cannot be
                // classified as insert vs update. Every row of this pass was an insert.
                if (insertFirst && total.unclassified > 0) {
                    total.inserted += total.unclassified;
                    total.unclassified = 0;
                }
                if (stagingTable == null
                        && ("pg-copy-csv".equals(pathChoice.writer)
                            || "pg-copy-binary".equals(pathChoice.writer)
                            || "sqlserver-bulkcopy".equals(pathChoice.writer)
                            || "mysql-load-data".equals(pathChoice.writer))
                        && copyLatch(ctx, targetTable).broken()) {
                    pathChoice.fallback = true;
                    pathChoice.reason = FullLoadPathStats.Reason.COPY_PRE_COMMIT_FALLBACK;
                    pathChoice.writer = "jdbc-batch";
                }
                recordFullLoadPath(ctx, table, pathChoice, fullLoad);
                throughput.logSummary(total.changedRows());
            }
            // The read is over before the target commits: the source transaction holds no
            // locks the target needs, and ending it here keeps it as short as the copy.
            sourceRead.commit();
            targetConn.commit();
        } catch (LockLostException e) {
            // Discard the uncommitted tail before autocommit is restored (which would otherwise
            // commit it). The committed batches are idempotent and replay to a no-op.
            try {
                targetConn.rollback();
            } catch (SQLException rollbackError) {
                log.error("Rollback after lost lease failed for {}: {}",
                        targetTable, rollbackError.getMessage());
            }
            throw e;
        } catch (SQLException e) {
            invalidateColumnSpellingsOnCaseError(ctx, targetTable, e);
            try {
                targetConn.rollback();
            } catch (SQLException rollbackError) {
                log.error("Rollback failed for {}: {}", targetTable, rollbackError.getMessage());
            }
            throw e;
        } catch (RuntimeException e) {
            // Covers a stop request and any unchecked defect in the row mapping or in a driver
            // that throws past its declared contract. Without this, the finally block's
            // setAutoCommit(true) makes the driver commit whatever the failing batch applied.
            try {
                targetConn.rollback();
            } catch (SQLException rollbackError) {
                log.error("Rollback after an unchecked failure failed for {}: {}",
                        targetTable, rollbackError.getMessage());
            }
            throw e;
        } finally {
            if (sourceRead != null) {
                // Rolls back a read that never reached its commit and restores autocommit.
                // A broken driver can throw unchecked from close(); it must not escape after
                // the target commit, because the keyless full-load retry would then replay
                // the already-committed rows as plain INSERT duplicates.
                try {
                    sourceRead.close();
                } catch (RuntimeException e) {
                    log.debug("Could not close the source read session: {}", e.getMessage());
                }
            }
            if (identityArmed) {
                String identityOff = targetDialect.getSetIdentityInsertSql(
                        ctx.getTargetSchema(), targetTable, false);
                if (identityOff != null) {
                    try (Statement idStmt = targetConn.createStatement()) {
                        idStmt.execute(identityOff);
                    } catch (SQLException | RuntimeException e) {
                        // Session-scoped: a connection returned to the pool could otherwise
                        // stay armed, but the pool hands this connection out per table; log.
                        log.debug("Could not switch IDENTITY_INSERT off for {}: {}",
                                targetTable, e.getMessage());
                    }
                }
            }
            try {
                targetConn.setAutoCommit(originalAutoCommit);
            } catch (SQLException | RuntimeException e) {
                // Same post-commit rule: cleanup failure must not look like a failed copy.
                log.debug("Could not restore autocommit: {}", e.getMessage());
            }
        }
        return total;
    }

    /**
     * A Vastbase upsert that still cannot resolve a column may have a stale cached spelling
     * (the table was recreated with a different case while the process kept running). Drop
     * the entry so the next cycle reads the catalog again instead of failing forever.
     */
    private void invalidateColumnSpellingsOnCaseError(SyncContext ctx, String targetTable,
                                                      SQLException error) {
        if (!(ctx.getTargetDialect() instanceof VastbaseDialect)) {
            return;
        }
        String message = error.getMessage();
        if (message == null
                || !message.contains("not found in upsert attrno state initialization")) {
            return;
        }
        String prefix = cacheProjectId(ctx) + "|" + ctx.getTargetSchema() + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT) + "|";
        int before = targetColumnSpellings.size();
        targetColumnSpellings.keySet().removeIf(key -> key.startsWith(prefix));
        guardVerdicts.keySet().removeIf(key -> key.startsWith(prefix));
        cursorScales.keySet().removeIf(key -> key.startsWith(prefix));
        targetColumnsByTable.keySet().removeIf(key -> key.startsWith(prefix));
        if (targetColumnSpellings.size() != before) {
            log.info("Dropped the cached column spellings of {} after the target rejected them;"
                    + " the next cycle re-reads the catalog", targetTable);
        }
    }

    /**
     * A schema may quote two columns that differ only by case ("id" and "ID"). A
     * case-insensitive spelling map cannot represent both, and rewriting them would emit
     * the same target column twice; such tables keep their source spellings.
     */
    private static boolean hasCaseOnlyDuplicates(List<String> names) {
        java.util.Set<String> seen = new java.util.HashSet<>();
        for (String name : names) {
            if (!seen.add(name.toUpperCase(java.util.Locale.ROOT))) {
                return true;
            }
        }
        return false;
    }

    /** Maps source column names to the target's configured and physical spelling. */
    private List<String> targetSpellings(Connection targetConn, SyncContext ctx,
                                         String targetTable, List<String> names) {
        List<String> configured = new ArrayList<>(names.size());
        for (String name : names) {
            String target = ctx.getConfig() == null ? name : ctx.getConfig().targetColumnName(name);
            configured.add(target == null ? name : target);
        }
        if (!(ctx.getTargetDialect() instanceof VastbaseDialect) || names.isEmpty()
                || hasCaseOnlyDuplicates(names)) {
            return configured;
        }
        Map<String, String> spellings = targetColumnSpellings(targetConn, ctx, targetTable, names);
        if (spellings.isEmpty()) {
            return configured;
        }
        List<String> resolved = new ArrayList<>(names.size());
        for (int i = 0; i < names.size(); i++) {
            String actual = spellings.get(names.get(i).toUpperCase(java.util.Locale.ROOT));
            resolved.add(actual == null ? configured.get(i) : actual);
        }
        return resolved;
    }

    /** One source column's target spelling, applying both the case policy and catalog. */
    private String targetColumn(Connection targetConn, SyncContext ctx,
                                String targetTable, String sourceColumn) {
        List<String> mapped = targetSpellings(targetConn, ctx, targetTable,
                List.of(sourceColumn));
        return mapped.isEmpty() ? sourceColumn : mapped.get(0);
    }

    /**
     * The target table's actual column spellings, keyed by upper-cased source name. Cached
     * per project/schema/table/source column list; an unreadable dictionary returns an empty
     * map and leaves the source spellings untouched.
     */
    private Map<String, String> targetColumnSpellings(Connection targetConn, SyncContext ctx,
                                                      String targetTable,
                                                      List<String> sourceColumns) {
        String key = cacheProjectId(ctx) + "|" + ctx.getTargetSchema() + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT) + "|"
                + String.join("|", sourceColumns);
        Map<String, String> cached = targetColumnSpellings.get(key);
        if (cached != null) {
            return cached;
        }
        try {
            Map<String, String> actual = TargetTableVerifier.actualColumnNames(targetConn,
                    ctx.getTargetSchema(), targetTable, ctx.effectiveTargetType(),
                    ctx.targetPreservesIdentifierCase(targetTable));
            targetColumnSpellings.put(key, actual);
            return actual;
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not read the target column spellings of {}.{}: {}",
                    ctx.getTargetSchema(), targetTable, e.getMessage());
            return Map.of();
        }
    }

    /**
     * Whether the target's own column types allow the upsert to carry a "something really
     * differs" condition, i.e. every non-key column's values can be compared with {@code =}.
     *
     * <p>This is what stops an idle polling project from logging a fake update every cycle:
     * the cursor's safety margin replays the same second, the target rewrites those rows, and
     * a target that cannot say "the values were already there" (Oracle, SQL Server, DB2,
     * PostgreSQL — everyone but MySQL) books each replay as a change. Deciding it here, from
     * live target metadata, is deliberate: the bind-type map beside it carries the source's
     * types, and a VARCHAR source landing in a CLOB target is a shape this sync supports.
     *
     * <p>A target the dictionary cannot be read from is treated as unguardable — an extra log
     * line beats a statement that fails on every row.
     */
    private boolean canGuardUnchangedRows(Connection targetConn, SyncContext ctx,
                                          String targetTable, List<String> columns,
                                          List<String> pkColumns) {
        List<String> nonKey = new ArrayList<>();
        for (String column : columns) {
            if (!CollectionUtil.containsIgnoreCase(pkColumns, column)) {
                nonKey.add(column);
            }
        }
        if (nonKey.isEmpty()) {
            return false;
        }
        StringBuilder keyBuilder = new StringBuilder()
                .append(ctx.getProject() == null ? "-" : ctx.projectId()).append('|')
                .append(ctx.getTargetSchema()).append('|')
                .append(targetTable.toUpperCase(java.util.Locale.ROOT)).append('|');
        for (String column : nonKey) {
            keyBuilder.append(column.toUpperCase(java.util.Locale.ROOT)).append(',');
        }
        // The target connection is part of the identity: switching a project to another
        // target with the same schema/table names must not reuse the old target's verdict.
        keyBuilder.append("|target=")
                .append(ctx.getTargetConfig() == null || ctx.getTargetConfig().getId() == null
                        ? "-" : ctx.getTargetConfig().getId())
                .append(':').append(ctx.effectiveTargetType());
        String key = keyBuilder.toString();
        long now = System.currentTimeMillis();
        CachedGuardVerdict cached = guardVerdicts.get(key);
        if (cached != null && now - cached.at() <= GUARD_VERDICT_TTL_MS) {
            return cached.guardable();
        }
        try {
            List<String> uncomparable = TargetTableVerifier.uncomparableColumns(targetConn,
                    ctx.getTargetSchema(), targetTable, ctx.effectiveTargetType(), nonKey,
                    ctx.targetPreservesIdentifierCase(targetTable));
            if (!uncomparable.isEmpty()) {
                log.debug("Target table {} column(s) {} cannot be compared, so Jync rewrites a"
                        + " replayed row even when nothing changed", targetTable, uncomparable);
                guardVerdicts.put(key, new CachedGuardVerdict(false, now));
                return false;
            }
            guardVerdicts.put(key, new CachedGuardVerdict(true, now));
            return true;
        } catch (SQLException e) {
            log.debug("Could not read {}.{} column types ({}), leaving the upsert unguarded",
                    ctx.getTargetSchema(), targetTable, e.getMessage());
            // Cache the safe answer briefly too: a metadata failure otherwise repeats this
            // catalog query for every table on every cycle while the target is unhealthy.
            guardVerdicts.put(key, new CachedGuardVerdict(false, now));
            return false;
        }
    }

    /**
     * JDBC type of the TARGET column for a source result column. The source metadata types
     * usually coincide with the built target types, except the columns the converter remaps
     * by database-specific name/width: MySQL YEAR (reported DATE) lands on SMALLINT,
     * MySQL BIT(n>1) lands on a width-band integer, and MySQL BIGINT UNSIGNED lands on
     * DECIMAL (its 2^64-1 top value overflows signed BIGINT). Binds and null-typing must
     * use the target type.
     */
    private static int effectiveTargetType(DatabaseType sourceType, int sourceJdbcType,
                                           String sourceTypeName, int precision) {
        return VendorTypeMap.effectiveBindType(sourceType, sourceJdbcType, sourceTypeName,
                precision);
    }

    /**
     * The {@code [precision, scale]} the SQL Server bulk stream advertises for a column.
     * mssql-jdbc writes them verbatim into the TDS column metadata and rounds every value
     * to that scale, so an "unconstrained" numeric (Oracle {@code NUMBER} reports precision
     * 0 / scale -127, PostgreSQL {@code numeric} 0/0) cannot be passed through: the stream
     * is rejected or the fractions are dropped. Use the shape the target DDL actually has.
     */
    static int[] bulkPrecisionScale(SqlDialect dialect, ColumnMeta column,
                                    DatabaseType sourceType, int effectiveType,
                                    int precision, int scale) {
        if (effectiveType != Types.NUMERIC && effectiveType != Types.DECIMAL) {
            return new int[]{precision, scale};
        }
        // 38 is SQL Server's TDS ceiling. PostgreSQL reports an unconstrained numeric
        // as precision 131089 / scale 0, so "positive" is not enough.
        if (precision > 0 && precision <= 38 && scale >= 0 && scale <= precision) {
            return new int[]{precision, scale};
        }
        if (dialect != null && column != null) {
            int[] fromDdl = decimalSpec(dialect.mapType(column, sourceType));
            if (fromDdl != null) {
                return fromDdl;
            }
        }
        return new int[]{38, Math.max(0, Math.min(scale, 38))};
    }

    /** {@code DECIMAL(38,10)}-style target declaration to {@code [precision, scale]}. */
    private static int[] decimalSpec(String mapped) {
        if (mapped == null) {
            return null;
        }
        String text = mapped.trim().toUpperCase(java.util.Locale.ROOT);
        int open = text.indexOf('(');
        int close = text.indexOf(')', open + 1);
        if (open < 0 || close < 0) {
            return null;
        }
        String head = text.substring(0, open).trim();
        if (!head.endsWith("DECIMAL") && !head.endsWith("NUMERIC")
                && !head.endsWith("NUMBER")) {
            return null;
        }
        String[] parts = text.substring(open + 1, close).split(",");
        try {
            int precision = Integer.parseInt(parts[0].trim());
            int scale = parts.length > 1 ? Integer.parseInt(parts[1].trim()) : 0;
            if (precision <= 0 || scale < 0 || scale > precision) {
                return null;
            }
            return new int[]{precision, scale};
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * Bind type for one result column. A source vendor code is not a type every target
     * driver accepts: SQL Server reports -157 for {@code geometry} and -156 for
     * {@code sql_variant}, and Oracle's {@code getInternalType} throws ORA-17004 for any
     * code outside its internal table, so one NULL in such a column failed the table on
     * every cycle. Canonicalize first, then let the target dialect map it (Oracle turns a
     * LONGVARCHAR/CLOB bind into a CLOB bind, and so on).
     */
    static int bindTypeFor(SqlDialect targetDialect, ColumnMeta columnMeta,
                           DatabaseType sourceType, int effectiveType, String sourceTypeName) {
        return targetDialect.bindJdbcType(columnMeta, sourceType,
                VendorTypeMap.bindType(sourceType, effectiveType, sourceTypeName));
    }

    /**
     * Target columns declared as the A-compatibility {@code blob} type, upper-cased.
     *
     * <p>Only the catalog distinguishes {@code blob} from {@code bytea} — both are binary in
     * JDBC terms, but the driver binds a different parameter type for each, and binding bytes
     * as {@code bytea} into a {@code blob} column makes the server reject the payload with
     * "incorrect binary data format in bind parameter N". A table Jync created has
     * {@code bytea}; a table an external migration tool created usually has {@code blob}, so
     * the write plan asks the target rather than assuming either.
     *
     * <p>Unreadable metadata (or a dialect without the blob/bytea split) yields an empty set:
     * every binary value then keeps the bytea bind, which is what previous releases did.
     */
    private Set<String> blobColumnNames(Connection targetConn, SyncContext ctx,
                                        String targetTable, SqlDialect targetDialect,
                                        List<Integer> jdbcTypes) {
        if (!targetDialect.bindsACompatibilityBlobColumns()
                || !hasBinaryColumn(jdbcTypes)) {
            return Set.of();
        }
        Set<String> names = new java.util.TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (Map.Entry<String, TargetTableVerifier.TargetColumnSnapshot> entry
                : targetColumnSnapshot(targetConn, ctx, targetTable).entrySet()) {
            String type = entry.getValue().typeName();
            if (type != null && "blob".equalsIgnoreCase(type.trim())) {
                names.add(entry.getKey());
            }
        }
        return names;
    }

    /**
     * Target columns the catalog marks generated/computed. Empty on any metadata failure:
     * the column then stays in the write list and the target's own error surfaces, exactly
     * as before this filter existed.
     */
    private Set<String> generatedTargetColumns(Connection targetConn, SyncContext ctx,
                                               String targetTable) {
        if (ctx.getTargetConfig() == null) {
            return Set.of();
        }
        if (ctx.resolveTargetFamily() == DatabaseType.DialectFamily.MYSQL) {
            // Connector/J's IS_GENERATEDCOLUMN also matches DEFAULT_GENERATED; ask
            // information_schema instead (and cache that answer).
            String key = cacheProjectId(ctx) + "|" + ctx.getTargetSchema() + "|"
                    + targetTable.toUpperCase(java.util.Locale.ROOT) + "|" + targetDbId(ctx);
            long now = System.currentTimeMillis();
            CachedBlobColumns cached = generatedColumnsByTable.get(key);
            if (cached != null && now - cached.at() < GUARD_VERDICT_TTL_MS) {
                return cached.names();
            }
            Set<String> names;
            try {
                names = TargetTableVerifier.generatedColumnsByUpperName(targetConn,
                        ctx.getTargetSchema(), targetTable,
                        ctx.effectiveTargetType(), ctx.targetPreservesIdentifierCase(targetTable));
            } catch (SQLException | RuntimeException e) {
                log.debug("Could not read the target generated columns of {} ({}); they stay"
                        + " in the write list", targetTable, e.toString());
                names = Set.of();
            }
            generatedColumnsByTable.put(key, new CachedBlobColumns(names, now));
            return names;
        }
        Set<String> names = new HashSet<>();
        for (Map.Entry<String, TargetTableVerifier.TargetColumnSnapshot> entry
                : targetColumnSnapshot(targetConn, ctx, targetTable).entrySet()) {
            if (entry.getValue().generated()) {
                names.add(entry.getKey());
            }
        }
        return names;
    }

    /** Target NVARCHAR/NCHAR columns, from the shared per-table snapshot. */
    private Set<String> unicodeTextColumns(Connection targetConn, SyncContext ctx,
                                           String targetTable) {
        Set<String> names = new HashSet<>();
        for (Map.Entry<String, TargetTableVerifier.TargetColumnSnapshot> entry
                : targetColumnSnapshot(targetConn, ctx, targetTable).entrySet()) {
            int type = entry.getValue().jdbcType();
            if (type == Types.NCHAR || type == Types.NVARCHAR
                    || type == Types.LONGNVARCHAR || type == Types.NCLOB) {
                names.add(entry.getKey());
            }
        }
        return names;
    }

    /**
     * One target dictionary read per table per 60 s window, shared by the generated /
     * NVARCHAR / blob decisions. Empty on any failure: every caller then keeps its
     * previous behaviour (the column stays in the write list / source bind type / bytea).
     */
    private Map<String, TargetTableVerifier.TargetColumnSnapshot> targetColumnSnapshot(
            Connection targetConn, SyncContext ctx, String targetTable) {
        if (ctx.getTargetConfig() == null) {
            return Map.of();
        }
        String key = cacheProjectId(ctx) + "|" + ctx.getTargetSchema() + "|"
                + targetTable.toUpperCase(java.util.Locale.ROOT) + "|" + targetDbId(ctx);
        long now = System.currentTimeMillis();
        CachedTargetColumns cached = targetColumnsByTable.get(key);
        if (cached != null && now - cached.at() < GUARD_VERDICT_TTL_MS) {
            return cached.columns();
        }
        Map<String, TargetTableVerifier.TargetColumnSnapshot> columns;
        try {
            columns = TargetTableVerifier.columnsSnapshot(targetConn,
                    ctx.getTargetSchema(), targetTable,
                    ctx.effectiveTargetType(), ctx.targetPreservesIdentifierCase(targetTable));
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not snapshot the target columns of {} ({}); keeping the"
                    + " previous write decisions", targetTable, e.toString());
            columns = Map.of();
        }
        targetColumnsByTable.put(key, new CachedTargetColumns(columns, now));
        return columns;
    }

    /** Character bind types a SQL Server NVARCHAR/NCHAR target must receive as Unicode. */
    private static boolean isTextBindType(Integer type) {
        return type != null && (type == Types.CHAR || type == Types.VARCHAR
                || type == Types.LONGVARCHAR || type == Types.CLOB
                || type == Types.NCHAR || type == Types.NVARCHAR
                || type == Types.LONGNVARCHAR || type == Types.NCLOB);
    }

    /**
     * Whether any result column is binary at all. A table without one cannot have a binary
     * bind to mis-type, so the target catalog read — one query per table per copy pass, and
     * a copy pass runs every polling cycle — is skipped for it.
     */
    private static boolean hasBinaryColumn(List<Integer> jdbcTypes) {
        for (Integer type : jdbcTypes) {
            if (type != null && (type == Types.BLOB || type == Types.BINARY
                    || type == Types.VARBINARY || type == Types.LONGVARBINARY)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Builds the per-table read policy: every PK/cursor/cleansed column stays inline, and
     * declared sizes come from the result-set metadata. An emulated-upsert target spills
     * large values so the row can be bound repeatedly, and a source driver that invalidates
     * a stream once the next column is read ({@code drainEagerly}) spills them because no
     * reader may stay open across columns; a native target otherwise keeps them one-shot
     * and the writer executes those rows immediately.
     */
    private LobReadPolicy buildLobPolicy(SqlDialect sourceDialect, TableMeta table,
                                         List<String> columns, ResultSetMetaData md,
                                         List<String> pkColumns,
                                         List<String> pkTrack, ColumnCleanser cleanser,
                                         boolean emulatedUpsert, boolean drainEagerly,
                                         boolean mysqlTarget)
            throws SQLException {
        SyncProperties.Lob config = properties.getLob();
        if (config == null || !config.isStreamingEnabled()
                || (sourceDialect != null && sourceDialect.lobStreamingUnsupported())) {
            return LobReadPolicy.disabled();
        }
        List<String> forceInline = new ArrayList<>();
        forceInline.addAll(pkColumns);
        if (pkTrack != null) {
            forceInline.addAll(pkTrack);
        }
        forceInline.addAll(cleanser.columns());

        Map<String, Long> declaredSizes = new HashMap<>();
        List<String> jsonColumns = new ArrayList<>();
        List<String> inlineTextColumns = new ArrayList<>();
        boolean materializedText = sourceDialect != null
                && sourceDialect.materializesTextStreams();
        for (int i = 0; i < columns.size(); i++) {
            long precision = md.getPrecision(i + 1);
            if (precision > 0) {
                declaredSizes.put(columns.get(i), precision);
            }
            int jdbcType = md.getColumnType(i + 1);
            if (materializedText && isTextBindType(jdbcType)) {
                // pgjdbc / Kingbase getCharacterStream() already calls getString() and copies
                // to a char[]; streaming a text column adds two more copies plus per-char
                // byte bookkeeping. Read it inline as a plain String instead.
                inlineTextColumns.add(columns.get(i));
            }
            if (mysqlTarget && VendorTypeMap.isJsonTypeName(md.getColumnTypeName(i + 1))) {
                // MySQL's driver rejects a streamed JSON parameter ("binary" charset), so the
                // document has to be materialized before it is bound.
                jsonColumns.add(columns.get(i));
            }
        }
        return LobReadPolicy.forTable(table.getName(),
                        emulatedUpsert || drainEagerly ? LobReadPolicy.Mode.SPILL
                                : LobReadPolicy.Mode.ONE_SHOT,
                        config.getInlineMaxBytes(), config.getForceInlineMaxBytes(), forceInline)
                .withJsonColumns(jsonColumns)
                .withInlineColumns(inlineTextColumns)
                .withDeclaredSizes(declaredSizes);
    }

    /**
     * Whether the source copy should run inside an explicit read transaction. Only the
     * narrow {@code enable-source-streaming} escape hatch and the dialect gate it: the LOB
     * master switch ({@code streaming-enabled}) is about how LOB values are read, and
     * gating the read transaction on it as well meant the documented 1.7.7-compat knob
     * silently turned off PostgreSQL result-set streaming — pgjdbc then buffers the whole
     * table in driver heap regardless of the fetch size. Row streaming and inline LOB reads
     * are independent concerns; the hatch remains for sources where the long read
     * transaction itself costs too much.
     */
    private boolean needsSourceTransaction(SyncContext ctx) {
        SyncProperties.Lob lob = properties.getLob();
        SqlDialect sourceDialect = ctx.getSourceDialect();
        return lob != null && lob.isEnableSourceStreaming()
                && sourceDialect != null
                && sourceDialect.requiresTransactionalSourceForStreaming();
    }

    private LobSpillStore spillStore() {
        LobSpillStore store = lobSpillStore;
        if (store == null) {
            synchronized (this) {
                store = lobSpillStore;
                if (store == null) {
                    store = LobSpillStore.from(properties);
                    lobSpillStore = store;
                }
            }
        }
        return store;
    }

    /** Releases every {@code LobValue} in a row after it has been executed. */
    private static void releaseRowLobs(Map<String, Object> row) {
        for (Object value : row.values()) {
            LobValues.release(value);
        }
    }

    private static void releaseAll(List<Object> lobs) {
        for (Object lob : lobs) {
            LobValues.release(lob);
        }
        lobs.clear();
    }

    /** Adds the row's LOB values to the batch-owned list so a failure can free them. */
    private static void trackRowLobs(Map<String, Object> row, List<Object> pending) {
        for (Object value : row.values()) {
            if (LobValues.isLob(value)) {
                pending.add(value);
            }
        }
    }

    /** The normal path: one idempotent statement per row, executed in JDBC batches. */
    private WriteStats writeWithNativeUpsert(Connection targetConn, String upsertSql,
                                             List<String> bindOrder,
                                             Map<String, Integer> typeByColumn,
                                             Set<String> blobColumns,
                                             ResultSet rs,
                                             RowReadPlan readPlan,
                                             SyncContext ctx, ColumnCleanser cleanser,
                                             List<String> pkTrack, PkCursor sink,
                                             ThroughputMeter throughput, int batchSize,
                                             LobSpillSession spillSession,
                                             boolean commitEachBatch)
            throws SQLException {
        WriteStats stats = new WriteStats();
        boolean applyCleanser = !cleanser.isNoOp();
        int inBatch = 0;
        // A one-shot row is executed alone — its stream dies with the cursor — but it does
        // not have to be committed alone. Rows accumulate until the batch cadence or the
        // byte budget closes the transaction, so a table of oversized LOBs pays one commit
        // per batch instead of one per row.
        int oneShotRows = 0;
        long oneShotBytes = 0L;
        long oneShotCommitBytes = properties.getLob() == null ? 0L
                : properties.getLob().getBatchMaxBytes();
        // Row count alone cannot bound a batch of LOBs; the budget flushes by size too.
        com.qqmu.jync.service.lob.BatchByteBudget byteBudget =
                new com.qqmu.jync.service.lob.BatchByteBudget(
                        properties.getLob() == null ? 0L
                                : properties.getLob().getBatchMaxBytes());
        // Temporary LOBs bound into the batch stay alive until it executes, then are freed.
        com.qqmu.jync.service.lob.LobBinder.Tracker lobTracker =
                com.qqmu.jync.service.lob.LobBinder.newTracker();
        // Spilled values must survive until their batch executes; a failure frees them here.
        List<Object> pendingLobs = new ArrayList<>();
        try (PreparedStatement upsert = targetConn.prepareStatement(upsertSql)) {
            JdbcUtil.applyQueryTimeout(upsert, properties.getQueryTimeoutSeconds());
            // `mark` sits at the end of the previous row's write, so the gap it opens with is
            // the source's blocking rs.next() — the read the meter is meant to expose.
            long mark = System.nanoTime();
            // One map for every row: a million-row load would otherwise allocate a million.
            Map<String, Object> row = new java.util.LinkedHashMap<>();
            while (rs.next()) {
                try {
                    JdbcRowMapper.readRowInto(rs, readPlan, ctx.effectiveSourceType(), row,
                            spillSession);
                    if (sink != null) {
                        // The keyset boundary is bound against the RAW source keys on the next
                        // page, so it must be captured before the cleanser rewrites them.
                        extractPkInto(row, pkTrack, sink.values);
                    }
                    long read = System.nanoTime();
                    throughput.recordRead(read - mark);

                    if (applyCleanser) {
                        cleanser.apply(row);
                    }
                    boolean immediate = false;
                    boolean rowHasLob = false;
                    boolean trackBytes = byteBudget.maxBytes() > 0 || oneShotCommitBytes > 0;
                    long rowBytes = 0L;
                    for (Object value : row.values()) {
                        if (value instanceof com.qqmu.jync.service.lob.LobValue lob) {
                            rowHasLob = true;
                            if (!lob.replayable()) {
                                immediate = true;
                                if (lob.length() < 0) {
                                    // A one-shot stream whose length is unknown used to be
                                    // charged 0, so a table of large values could accumulate a
                                    // multi-GB transaction. Charge a conservative floor: it
                                    // still batches ordinary values, but bounds the transaction
                                    // to the configured byte budget instead of the row count.
                                    // length() == 0 is a known empty value and is not charged.
                                    rowBytes += 1L << 20;
                                }
                            }
                            if (trackBytes) {
                                rowBytes += com.qqmu.jync.service.lob.BatchByteBudget.sizeOf(value);
                            }
                        } else if (trackBytes) {
                            rowBytes += com.qqmu.jync.service.lob.BatchByteBudget.sizeOf(value);
                        }
                    }
                    boolean budgetFlush = !immediate && byteBudget.wouldExceed(rowBytes);
                    if ((immediate || budgetFlush) && inBatch > 0) {
                        // The stream is valid only until the cursor moves, and an oversized row
                        // must not be added to a batch that is already over budget.
                        executeBatch(upsert, targetConn, stats, ctx, throughput, commitEachBatch);
                        releaseAll(pendingLobs);
                        lobTracker.releaseAll();
                        inBatch = 0;
                        byteBudget.reset();
                        // That commit carried whatever one-shot rows were still open.
                        oneShotRows = 0;
                        oneShotBytes = 0L;
                    }
                    JdbcRowMapper.bind(upsert, row, bindOrder, typeByColumn,
                            ctx.getTargetDialect(), lobTracker, blobColumns);
                    if (immediate) {
                        executeSingle(upsert, stats, ctx, throughput);
                        lobTracker.releaseAll();
                        releaseRowLobs(row);
                        oneShotRows++;
                        oneShotBytes += rowBytes;
                        if (oneShotRows >= batchSize
                                || (oneShotCommitBytes > 0
                                    && oneShotBytes >= oneShotCommitBytes)) {
                            if (commitEachBatch) {
                                commitAndRecord(targetConn, throughput);
                            }
                            ctx.requireLease();
                            oneShotRows = 0;
                            oneShotBytes = 0L;
                        }
                    } else {
                        upsert.addBatch();
                        inBatch++;
                        byteBudget.add(rowBytes);
                        if (rowHasLob) {
                            trackRowLobs(row, pendingLobs);
                        }
                        if (inBatch >= batchSize) {
                            executeBatch(upsert, targetConn, stats, ctx, throughput, commitEachBatch);
                            releaseAll(pendingLobs);
                            lobTracker.releaseAll();
                            inBatch = 0;
                            byteBudget.reset();
                            // The batch commit also covers uncommitted one-shot rows.
                            oneShotRows = 0;
                            oneShotBytes = 0L;
                        }
                    }
                    stats.rowRead();

                    throughput.recordWrite(System.nanoTime() - read);
                    mark = System.nanoTime();
                } catch (SQLException | RuntimeException e) {
                    // Only batched rows are tracked in pendingLobs; the row being written is
                    // not. Without this its streamed readers would stay open on the shared
                    // source connection until it closes. Release is idempotent, so a row that
                    // was already tracked is safe to release twice.
                    releaseRowLobs(row);
                    throw e;
                }
            }
            if (inBatch > 0) {
                long tailStart = System.nanoTime();
                executeBatch(upsert, targetConn, stats, ctx, throughput, commitEachBatch);
                releaseAll(pendingLobs);
                throughput.recordWrite(System.nanoTime() - tailStart);
            }
        } finally {
            releaseAll(pendingLobs);
            lobTracker.releaseAll();
        }
        return stats;
    }

    private static Map<String, Object> newRow(List<Map<String, Object>> spare) {
        return spare.isEmpty() ? new java.util.LinkedHashMap<>() : spare.remove(spare.size() - 1);
    }

    /** Returns a flushed segment's row maps to the spare pool, emptied for the next row. */
    private static void recycle(List<Map<String, Object>> buffered,
                                List<Map<String, Object>> spare) {
        for (Map<String, Object> map : buffered) {
            // The segment is committed (COPY succeeded or the batched fallback ran): any
            // spilled value it carried — including the temp file the COPY LOB materializer
            // created for an over-cap one-shot — can go now.
            releaseRowLobs(map);
            map.clear();
            spare.add(map);
        }
        buffered.clear();
    }

    /**
     * SQL Server 基线快路径：缓冲段经 SQLServerBulkCopy 落库；段失败回滚后按批量 upsert
     * 重放缓冲行（与 PG COPY 完全同口径）。
     */
    private WriteStats writeWithSqlServerBulk(Connection targetConn, List<String> sqlColumns,
                                              List<String> bindOrder, List<String> pkColumns,
                                              Map<String, Integer> typeByColumn,
                                              Map<String, int[]> precisionScaleByColumn,
                                              ResultSet rs, RowReadPlan readPlan, SyncContext ctx,
                                              ColumnCleanser cleanser, List<String> pkTrack,
                                              PkCursor sink, ThroughputMeter throughput,
                                              int batchSize, LobSpillSession spillSession,
                                              boolean commitEachBatch, String targetTable,
                                              CopyLatch copyLatch, boolean stagingMode)
            throws SQLException {
        WriteStats stats = new WriteStats();
        boolean applyCleanser = !cleanser.isNoOp();
        List<Map<String, Object>> buffered = new ArrayList<>(batchSize);
        List<Map<String, Object>> spare = new ArrayList<>(batchSize);
        Map<String, Object> row = newRow(spare);
        boolean streamedColumns = readPlan.mayStreamLobValue();
        long lobMaxBytes = properties.getMssqlBulkStreamLobMaxBytes();
        long segmentBytes = properties.getMssqlBulkSegmentBytes();
        boolean bulkDisabled = false;
        long bufferedBytes = 0L;
        long mark = System.nanoTime();
        while (rs.next()) {
            JdbcRowMapper.readRowInto(rs, readPlan, ctx.effectiveSourceType(), row, spillSession);
            if (sink != null) {
                extractPkInto(row, pkTrack, sink.values);
            }
            long read = System.nanoTime();
            throughput.recordRead(read - mark);
            if (applyCleanser) {
                cleanser.apply(row);
            }
            if (streamedColumns) {
                // The bulk row source needs plain values, and the plain batched fallback
                // below has no immediate-execution path: materialize what fits the cap (a
                // live one-shot is read exactly once), spill the rest so it stays replayable,
                // and stop attempting bulk copy for the table. The eligibility gate
                // guarantees lobMaxBytes > 0 whenever a column can stream.
                if (!materializeCopyLobs(row, sqlColumns, lobMaxBytes,
                        spillStore().directory())) {
                    if (!bulkDisabled) {
                        bulkDisabled = true;
                        // Table-scoped like the PG COPY latch: the next chunk takes the
                        // native writer, which streams one-shot values without spilling them.
                        copyLatch.breakCopy("a streamed LOB value exceeds"
                                + " sync.mssql-bulk-stream-lob-max-bytes or is not replayable");
                        if (stagingMode) {
                            throw new StagingFallbackException("staging bulk copy could not"
                                    + " materialize a streamed value: "
                                    + copyLatch.breakReason());
                        }
                        stats.notice = "SQL Server bulk copy was disabled for the rest of"
                                + " this table (" + copyLatch.breakReason() + "); rows fall"
                                + " back to batched upsert";
                        log.warn("SQL Server bulk copy disabled for project {}: {}",
                                ctx.projectId(), copyLatch.breakReason());
                    }
                }
            }
            buffered.add(row);
            if (segmentBytes > 0) {
                bufferedBytes += rowBytes(row);
            }
            row = newRow(spare);
            stats.rowRead();
            if (buffered.size() >= batchSize
                    || (segmentBytes > 0 && bufferedBytes >= segmentBytes)
                    || heapPressure(buffered.size())) {
                flushBulkSegment(targetConn, sqlColumns, bindOrder, pkColumns, typeByColumn,
                        precisionScaleByColumn, buffered, spare,
                        stats, ctx, throughput, commitEachBatch, targetTable, bulkDisabled,
                        copyLatch, stagingMode);
                bufferedBytes = 0L;
            }
            throughput.recordWrite(System.nanoTime() - read);
            mark = System.nanoTime();
        }
        if (!buffered.isEmpty()) {
            flushBulkSegment(targetConn, sqlColumns, bindOrder, pkColumns, typeByColumn,
                    precisionScaleByColumn, buffered, spare,
                    stats, ctx, throughput, commitEachBatch, targetTable, bulkDisabled,
                    copyLatch, stagingMode);
        }
        return stats;
    }

    /**
     * Exposes the internal buffer so a COPY segment can be streamed to the driver without
     * the full-size copy {@code toByteArray()} allocates (reset() keeps the capacity, so
     * the next segment reuses it).
     */
    private static final class ReusableByteArrayOutputStream
            extends java.io.ByteArrayOutputStream {
        ReusableByteArrayOutputStream(int size) {
            super(size);
        }

        byte[] rawBuffer() {
            return buf;
        }

        int length() {
            return count;
        }
    }

    /** Approximate heap bytes a buffered row carries for a byte-budget segment flush. */
    private static long rowBytes(Map<String, Object> row) {
        long bytes = 0L;
        // The row map holds exactly the columns read for this load; iterating values avoids
        // a hash lookup by column name for every cell.
        for (Object value : row.values()) {
            if (value instanceof String text) {
                bytes += text.length();
            } else if (value instanceof byte[] binary) {
                bytes += binary.length;
            }
        }
        return bytes;
    }

    /**
     * How many buffered rows are worth flushing early when the heap nears its ceiling.
     * A handful of rows is not worth an extra commit; once a segment is real work, ending
     * it lets the spare-pool refill drop the buffered values and avoids letting several
     * concurrent workers push the JVM into a long GC or OOM.
     */
    private static final int HEAP_PRESSURE_MIN_ROWS = 256;

    /**
     * Whether the current bulk segment should be committed early because the JVM heap is
     * close to its ceiling. Healthy heaps never reach this threshold, so the normal path
     * (batch rows / configured segment bytes) and its throughput are unchanged; only a
     * run that is already under memory pressure trades one extra commit for headroom.
     */
    private static boolean heapPressure(int bufferedRows) {
        if (bufferedRows < HEAP_PRESSURE_MIN_ROWS) {
            return false;
        }
        Runtime runtime = Runtime.getRuntime();
        long max = runtime.maxMemory();
        if (max <= 0) {
            return false;
        }
        long used = runtime.totalMemory() - runtime.freeMemory();
        return used > max - max / 8L;
    }

    private void flushBulkSegment(Connection targetConn, List<String> sqlColumns,
                                  List<String> bindOrder, List<String> pkColumns,
                                  Map<String, Integer> typeByColumn,
                                  Map<String, int[]> precisionScaleByColumn,
                                  List<Map<String, Object>> buffered,
                                  List<Map<String, Object>> spare, WriteStats stats,
                                  SyncContext ctx, ThroughputMeter throughput,
                                  boolean commitEachBatch, String targetTable,
                                  boolean bulkDisabled, CopyLatch copyLatch,
                                  boolean stagingMode)
            throws SQLException {
        long start = System.nanoTime();
        if (bulkDisabled) {
            // Bulk copy was disabled for the table because a streamed value exceeded the
            // cap. The rows are still buffered and must be written: falling through to the
            // commit below silently dropped the whole segment.
            writeBufferedUpsert(targetConn, sqlColumns, bindOrder, pkColumns, typeByColumn, buffered,
                    stats, ctx, throughput, commitEachBatch, targetTable);
            recycle(buffered, spare);
            return;
        }
        try {
            List<String> destinationColumns = ctx.getTargetDialect() == null
                    ? sqlColumns
                    : sqlColumns.stream()
                            .map(c -> ctx.getTargetDialect().resolveTargetIdentifier(c))
                            .toList();
            SqlServerBulkCopyBridge.bulkCopyRows(targetConn,
                    mssqlQualified(ctx, targetTable), sqlColumns, destinationColumns,
                    typeByColumn, precisionScaleByColumn, buffered,
                    properties.getCopyTimeoutSeconds(), true, true);
            stats.inserted += buffered.size();
        } catch (Exception e) {
            if (!targetConn.getAutoCommit()) {
                targetConn.rollback();
            }
            if (stagingMode) {
                // A staging write has no meaningful upsert fallback; break the table
                // latch so the chunk retry takes the established batched path.
                String cause = e instanceof java.lang.reflect.InvocationTargetException ite
                        && ite.getCause() != null ? ite.getCause().toString() : e.toString();
                copyLatch.breakCopy("staging bulk segment failed: " + cause);
                throw new StagingFallbackException(
                        "staging bulk segment failed: " + cause, e);
            }
            log.warn("SQL Server bulk-copy segment failed for project {}; falling back to "
                    + "batched upsert for {} buffered row(s): {}", ctx.projectId(),
                    buffered.size(), e.toString());
            writeBufferedUpsert(targetConn, sqlColumns, bindOrder, pkColumns, typeByColumn, buffered,
                    stats, ctx, throughput, commitEachBatch, targetTable);
            recycle(buffered, spare);
            return;
        }
        if (commitEachBatch) {
            commitAndRecord(targetConn, throughput);
        }
        ctx.requireLease();
        throughput.recordWrite(System.nanoTime() - start);
        recycle(buffered, spare);
    }

    /** Writes one buffered bulk segment through the dialect's batched upsert statement. */
    private void writeBufferedUpsert(Connection targetConn, List<String> sqlColumns,
                                     List<String> bindOrder, List<String> pkColumns,
                                     Map<String, Integer> typeByColumn,
                                     List<Map<String, Object>> buffered, WriteStats stats,
                                     SyncContext ctx, ThroughputMeter throughput,
                                     boolean commitEachBatch, String targetTable)
            throws SQLException {
        String upsertSql = ctx.getTargetDialect().getUpsertSql(ctx.getTargetSchema(),
                targetTable, sqlColumns, pkColumns, typeByColumn, false, null);
        try (PreparedStatement upsert = targetConn.prepareStatement(upsertSql)) {
            JdbcUtil.applyQueryTimeout(upsert, properties.getQueryTimeoutSeconds());
            // The bulk segment may hold many more rows than the row-wise apply batch;
            // execute it in apply-sized chunks (SQL Server's 2100-parameter limit).
            int applyBatch = Math.max(1, fullLoadBatchSize(ctx, targetTable));
            int inBatch = 0;
            for (Map<String, Object> bufferedRow : buffered) {
                JdbcRowMapper.bind(upsert, bufferedRow, bindOrder, typeByColumn,
                        ctx.getTargetDialect());
                upsert.addBatch();
                if (++inBatch >= applyBatch) {
                    executeBatch(upsert, targetConn, stats, ctx, throughput, commitEachBatch);
                    inBatch = 0;
                }
            }
            if (inBatch > 0) {
                executeBatch(upsert, targetConn, stats, ctx, throughput, commitEachBatch);
            }
        }
    }

    /**
     * MySQL bulk path: render the buffered rows as a local TSV and let the server parse it
     * with one {@code LOAD DATA LOCAL INFILE}. Used only for an empty write target (real
     * table first load or staging table). A failure breaks the table latch and the buffered
     * segment falls back to the ordinary batched INSERT, so a driver without local-infile
     * permission (or a server with {@code local_infile=OFF}) still works.
     */
    private WriteStats writeWithMySqlLoadData(Connection targetConn, String targetTable,
                                              List<String> sqlColumns, List<String> bindOrder,
                                              Map<String, Integer> typeByColumn,
                                              ResultSet rs, RowReadPlan readPlan,
                                              SyncContext ctx, ColumnCleanser cleanser,
                                              List<String> pkTrack, PkCursor sink,
                                              ThroughputMeter throughput, int batchSize,
                                              LobSpillSession spillSession,
                                              boolean commitEachBatch, CopyLatch copyLatch)
            throws SQLException {
        WriteStats stats = new WriteStats();
        boolean applyCleanser = !cleanser.isNoOp();
        List<Map<String, Object>> buffered = new ArrayList<>(batchSize);
        List<Map<String, Object>> spare = new ArrayList<>(batchSize);
        Map<String, Object> row = newRow(spare);
        boolean loadDataBroken = false;
        boolean streamedColumns = readPlan.mayStreamLobValue();
        long lobMaxBytes = properties.getMysqlLoadDataStreamLobMaxBytes();
        long bufferedBytes = 0L;
        // The row count alone cannot bound wide inline rows: a 2000-row buffer of
        // VARCHAR(65000) columns is hundreds of MB before the TSV is even rendered.
        long segmentBytes = properties.getMysqlLoadDataSegmentBytes();
        long mark = System.nanoTime();
        while (rs.next()) {
            JdbcRowMapper.readRowInto(rs, readPlan, ctx.effectiveSourceType(), row, spillSession);
            if (sink != null) {
                extractPkInto(row, pkTrack, sink.values);
            }
            long read = System.nanoTime();
            throughput.recordRead(read - mark);
            if (applyCleanser) {
                cleanser.apply(row);
            }
            if (streamedColumns) {
                // The TSV needs plain values, and the batched fallback has no immediate-
                // execution path: materialize what fits the cap (a one-shot is read
                // exactly once) and spill the rest so it stays replayable BEFORE the
                // cursor moves. Once a value overflows, LOAD DATA is disabled for the
                // table — but the remaining rows must still be materialized, because they
                // will be bound by the batched writer after rs.next().
                if (!materializeCopyLobs(row, sqlColumns, lobMaxBytes,
                        spillStore().directory()) && !loadDataBroken) {
                    loadDataBroken = true;
                    copyLatch.breakCopy("a streamed LOB value exceeds"
                            + " sync.mysql-load-data-stream-lob-max-bytes or is not"
                            + " replayable");
                    stats.notice = "MySQL LOAD DATA was disabled for the rest of this table ("
                            + copyLatch.breakReason() + "); rows fall back to batched INSERT";
                    log.warn("MySQL LOAD DATA disabled for project {}: {}",
                            ctx.projectId(), copyLatch.breakReason());
                }
            }
            buffered.add(row);
            if (segmentBytes > 0) {
                bufferedBytes += rowBytes(row);
            }
            row = newRow(spare);
            stats.rowRead();
            if (buffered.size() >= batchSize
                    || (segmentBytes > 0 && bufferedBytes >= segmentBytes)
                    || heapPressure(buffered.size())) {
                loadDataBroken = flushMySqlLoadData(targetConn, targetTable, sqlColumns,
                        bindOrder, typeByColumn, buffered, spare, stats, ctx, throughput,
                        commitEachBatch, copyLatch, loadDataBroken);
                bufferedBytes = 0L;
            }
            throughput.recordWrite(System.nanoTime() - read);
            mark = System.nanoTime();
        }
        if (!buffered.isEmpty()) {
            flushMySqlLoadData(targetConn, targetTable, sqlColumns, bindOrder, typeByColumn,
                    buffered, spare, stats, ctx, throughput, commitEachBatch, copyLatch,
                    loadDataBroken);
        }
        return stats;
    }

    private boolean flushMySqlLoadData(Connection targetConn, String targetTable,
                                       List<String> sqlColumns, List<String> bindOrder,
                                       Map<String, Integer> typeByColumn,
                                       List<Map<String, Object>> buffered,
                                       List<Map<String, Object>> spare, WriteStats stats,
                                       SyncContext ctx, ThroughputMeter throughput,
                                       boolean commitEachBatch, CopyLatch copyLatch,
                                       boolean loadDataBroken) throws SQLException {
        if (!loadDataBroken) {
            Path file = null;
            boolean loaded = false;
            try {
                file = Files.createTempFile(spillStore().directory(), "jync-mysql-load-",
                        ".tsv");
                // Resolve the bind type once per column instead of once per field per row.
                Integer[] fieldTypes = new Integer[bindOrder.size()];
                boolean[] binaryColumns = new boolean[bindOrder.size()];
                for (int i = 0; i < bindOrder.size(); i++) {
                    fieldTypes[i] = typeByColumn.get(bindOrder.get(i));
                    binaryColumns[i] = fieldTypes[i] != null && isBinaryBindType(fieldTypes[i]);
                }
                try (Writer out = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
                    // Render each row into one StringBuilder and write its chars once: the
                    // old per-character Writer calls took the BufferedWriter lock per
                    // character, and String.toString() allocated a copy per row.
                    StringBuilder line = new StringBuilder(256);
                    char[] chars = new char[512];
                    for (Map<String, Object> bufferedRow : buffered) {
                        line.setLength(0);
                        Map<String, Object> folded = null;
                        for (int i = 0; i < bindOrder.size(); i++) {
                            if (i > 0) {
                                line.append('\t');
                            }
                            String column = bindOrder.get(i);
                            Object cell = bufferedRow.get(column);
                            if (cell == null && !bufferedRow.containsKey(column)) {
                                if (folded == null) {
                                    folded = JdbcRowMapper.foldedColumns(bufferedRow);
                                }
                                cell = folded.get(column == null ? null
                                        : column.toUpperCase(java.util.Locale.ROOT));
                            }
                            appendMySqlField(line, cell, fieldTypes[i]);
                        }
                        line.append('\n');
                        int length = line.length();
                        if (chars.length < length) {
                            chars = new char[Math.max(length, chars.length * 2)];
                        }
                        line.getChars(0, length, chars, 0);
                        out.write(chars, 0, length);
                    }
                }
                String sql = mySqlLoadDataSql(ctx, targetTable, bindOrder, file, binaryColumns);
                try (Statement st = targetConn.createStatement()) {
                    JdbcUtil.applyQueryTimeout(st, properties.getCopyTimeoutSeconds());
                    int loadedRows = st.executeUpdate(sql);
                    stats.inserted += loadedRows > 0 ? loadedRows : buffered.size();
                }
                loaded = true;
            } catch (SQLException | RuntimeException | java.io.IOException e) {
                if (!(e instanceof java.io.IOException) && isConnectionLoss(e)) {
                    // The LOAD DATA failure was the connection itself (idle timeout, proxy
                    // reset, server kill). The pooled handle is already evicted/closed, so a
                    // batched fallback on it can only fail with a secondary "Connection is
                    // closed" error; propagate so the chunk retry borrows fresh connections.
                    if (e instanceof SQLException sql) {
                        throw sql;
                    }
                    throw (RuntimeException) e;
                }
                if (!targetConn.getAutoCommit()) {
                    try {
                        targetConn.rollback();
                    } catch (SQLException rollbackError) {
                        log.warn("Rollback after a failed MySQL LOAD DATA failed: {}",
                                rollbackError.getMessage());
                    }
                }
                copyLatch.breakCopy("LOAD DATA failed: " + e.getMessage());
                log.warn("MySQL LOAD DATA failed for project {}; using batched INSERT for"
                        + " the rest of this table: {}", ctx.projectId(), e.toString());
                loadDataBroken = true;
            } finally {
                if (file != null) {
                    try {
                        Files.deleteIfExists(file);
                    } catch (java.io.IOException ignored) {
                        // The temp directory's retention sweep handles a stuck file.
                    }
                }
            }
            if (loaded) {
                // The commit stays outside the catch, like the PG COPY segment: a commit
                // that fails after the server already committed is not a LOAD DATA
                // failure, and routing it through the plain INSERT fallback would re-send
                // rows the server kept (duplicate key, or duplicates on a keyless table).
                // It must propagate to the chunk retry instead.
                if (commitEachBatch) {
                    commitAndRecord(targetConn, throughput);
                }
                // Lease/stop checks are control flow, not LOAD DATA failures. Keeping this
                // outside the catch means a stop after the batch committed propagates
                // (clean stop) instead of re-sending the committed rows through the plain
                // INSERT fallback and colliding on the primary key.
                ctx.requireLease();
                recycle(buffered, spare);
                return false;
            }
        }
        writeMySqlBufferedInsert(targetConn, targetTable, sqlColumns, bindOrder, typeByColumn,
                buffered, stats, ctx, throughput, commitEachBatch);
        recycle(buffered, spare);
        return loadDataBroken;
    }

    /** The fallback for a failed/disabled LOAD DATA: a plain batched INSERT. */
    private void writeMySqlBufferedInsert(Connection targetConn, String targetTable,
                                          List<String> sqlColumns, List<String> bindOrder,
                                          Map<String, Integer> typeByColumn,
                                          List<Map<String, Object>> buffered, WriteStats stats,
                                          SyncContext ctx, ThroughputMeter throughput,
                                          boolean commitEachBatch) throws SQLException {
        String insertSql = ctx.getTargetDialect().getUpsertSql(ctx.getTargetSchema(),
                targetTable, sqlColumns, List.of());
        try (PreparedStatement ps = targetConn.prepareStatement(insertSql)) {
            JdbcUtil.applyQueryTimeout(ps, properties.getQueryTimeoutSeconds());
            int applyBatch = Math.max(1, fullLoadBatchSize(ctx, targetTable));
            int inBatch = 0;
            for (Map<String, Object> row : buffered) {
                JdbcRowMapper.bind(ps, row, bindOrder, typeByColumn, ctx.getTargetDialect());
                ps.addBatch();
                if (++inBatch >= applyBatch) {
                    executeBatch(ps, targetConn, stats, ctx, throughput, commitEachBatch);
                    inBatch = 0;
                }
            }
            if (inBatch > 0) {
                executeBatch(ps, targetConn, stats, ctx, throughput, commitEachBatch);
            }
        }
    }

    private String mySqlLoadDataSql(SyncContext ctx, String targetTable, List<String> columns,
                                    Path file, boolean[] binaryColumns) {
        SqlDialect dialect = ctx.getTargetDialect();
        String path = file.toAbsolutePath().toString()
                .replace("\\", "\\\\").replace("'", "''");
        StringBuilder columnList = new StringBuilder();
        StringBuilder binarySets = new StringBuilder();
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                columnList.append(", ");
            }
            String column = dialect.quoteIdentifier(columns.get(i));
            if (binaryColumns[i]) {
                // The TSV is UTF-8 text; a binary cell is rendered as hex and decoded by
                // the server. LOAD DATA's SET clause can apply UNHEX to a user variable.
                String variable = "@jync_" + i;
                columnList.append(variable);
                if (binarySets.length() > 0) {
                    binarySets.append(", ");
                }
                binarySets.append(column).append(" = UNHEX(").append(variable).append(')');
            } else {
                columnList.append(column);
            }
        }
        return "LOAD DATA LOCAL INFILE '" + path + "' INTO TABLE "
                + dialect.qualify(ctx.getTargetSchema(), targetTable)
                + " CHARACTER SET utf8mb4 FIELDS TERMINATED BY '\\t' ESCAPED BY '\\\\'"
                + " LINES TERMINATED BY '\\n' (" + columnList + ")"
                + (binarySets.length() == 0 ? "" : " SET " + binarySets);
    }

    /** MySQL LOAD DATA text field: NULL is {@code \N}; text is backslash-escaped. */
    private static void appendMySqlField(StringBuilder out, Object value, Integer targetType)
            throws java.io.IOException {
        if (value == null) {
            out.append("\\N");
            return;
        }
        if (value instanceof byte[] bytes) {
            // MySQL BIT(n>1) reads as a big-endian byte array but is built onto an
            // integer target (see JdbcRowMapper.bindValue). Rendering byte[].toString()
            // would store "[B@1a2b" (or roll the segment back); a genuine binary value
            // cannot be represented in the text file at all, so fail the fast path and
            // let the caller fall back to binds rather than write wrong data.
            if (targetType != null && isBinaryBindType(targetType)) {
                // UNHEX in the LOAD DATA SET clause decodes this hex cell to the exact bytes.
                out.append(HEX_FORMAT.formatHex(bytes));
                return;
            }
            if (targetType != null && isNumericBindType(targetType)) {
                out.append(new java.math.BigInteger(1, bytes));
                return;
            }
            if ((targetType != null && (targetType == Types.BIT
                    || targetType == Types.BOOLEAN)) && bytes.length == 1) {
                out.append(bytes[0] != 0 ? "1" : "0");
                return;
            }
            throw new java.io.IOException(
                    "binary value cannot be represented in a LOAD DATA text file");
        }
        if (value instanceof Boolean flag) {
            out.append(flag ? "1" : "0");
            return;
        }
        if (value instanceof Number || value instanceof java.sql.Timestamp
                || value instanceof java.sql.Date || value instanceof java.sql.Time) {
            out.append(value);
            return;
        }
        if (value instanceof java.time.LocalDateTime dateTime) {
            out.append(dateTime.toString().replace('T', ' '));
            return;
        }
        if (value instanceof java.time.LocalDate || value instanceof java.time.LocalTime) {
            out.append(value);
            return;
        }
        appendMySqlEscaped(out, value.toString());
    }

    private static void appendMySqlEscaped(StringBuilder out, String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '\\' -> out.append("\\\\");
                case '\t' -> out.append("\\t");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\0' -> out.append("\\0");
                case '\b' -> out.append("\\b");
                case '\u001A' -> out.append("\\Z");
                default -> out.append(c);
            }
        }
    }

    /**
     * The SQL Server parameter type for a text/binary LOB bind. The target column is
     * NVARCHAR(MAX)/VARBINARY(MAX) (SQL Server has no CLOB), and the bulk stream encodes
     * NVARCHAR/VARBINARY but not CLOB/BLOB.
     */
    static int sqlServerBulkBindType(int type) {
        if (type == Types.CLOB || type == Types.NCLOB) {
            return Types.NVARCHAR;
        }
        if (type == Types.BLOB) {
            return Types.VARBINARY;
        }
        return type;
    }

    /** Whether every bind type is one mssql-jdbc's bulk stream can encode. */
    static boolean bulkCopyEncodable(Map<String, Integer> typeByColumn) {
        for (int type : typeByColumn.values()) {
            switch (type) {
                case Types.CLOB:
                case Types.NCLOB:
                case Types.BLOB:
                case Types.OTHER:
                case Types.ARRAY:
                case Types.SQLXML:
                case Types.STRUCT:
                case Types.JAVA_OBJECT:
                case Types.DATALINK:
                case Types.ROWID:
                // mssql-jdbc has no BOOLEAN/NULL/DISTINCT/REF encoder in writeTypeInfo
                // either; such a bind type would fail every segment after materializing.
                case Types.BOOLEAN:
                case Types.NULL:
                case Types.DISTINCT:
                case Types.REF:
                    return false;
                default:
                    break;
            }
        }
        return true;
    }

    /** Target bind types whose value is a raw byte array (hex-transported by LOAD DATA). */
    private static boolean isBinaryBindType(int type) {
        return type == Types.BINARY || type == Types.VARBINARY
                || type == Types.LONGVARBINARY || type == Types.BLOB;
    }

    private static boolean isNumericBindType(int type) {
        switch (type) {
            case Types.TINYINT:
            case Types.SMALLINT:
            case Types.INTEGER:
            case Types.BIGINT:
            case Types.FLOAT:
            case Types.REAL:
            case Types.DOUBLE:
            case Types.NUMERIC:
            case Types.DECIMAL:
                return true;
            default:
                return false;
        }
    }

    private static boolean hasTemporalWithZone(List<Integer> jdbcTypes,
                                               List<String> typeNames) {
        for (int type : jdbcTypes) {
            if (type == Types.TIMESTAMP_WITH_TIMEZONE || type == Types.TIME_WITH_TIMEZONE
                    || type == -155 || type == -101 || type == -102) {
                return true;
            }
        }
        if (typeNames != null) {
            for (String raw : typeNames) {
                if (raw == null) {
                    continue;
                }
                String name = raw.trim().toUpperCase(java.util.Locale.ROOT);
                if (name.contains("TIMESTAMPTZ") || name.contains("TIMETZ")
                        || name.contains("TIMESTAMP WITH TIME ZONE")
                        || name.contains("TIMESTAMP WITH LOCAL TIME ZONE")
                        || name.contains("DATETIMEOFFSET")) {
                    return true;
                }
            }
        }
        return false;
    }

    /** SQL Server 的多段名称：[schema].[table]，按目标大小写策略解析 table，] 转义为 ]]。 */
    private static String mssqlQualified(SyncContext ctx, String table) {
        String schema = ctx == null ? null : ctx.getTargetSchema();
        String resolved = table;
        if (ctx != null && ctx.getTargetDialect() != null && table != null) {
            resolved = ctx.getTargetDialect().resolveTargetIdentifier(table);
        }
        StringBuilder sb = new StringBuilder();
        if (schema != null && !schema.isBlank()) {
            sb.append('[').append(schema.replace("]", "]]")).append("].");
        }
        return sb.append('[').append((resolved == null ? "" : resolved).replace("]", "]]"))
                .append(']').toString();
    }

    /**
     * The first page of a fresh table/worker is small on purpose: the status panel says
     * "waiting for the first checkpoint" until the first chunk commits, and a full
     * 100k-row/64MB first chunk can take a long time on wide tables. One small page costs
     * almost nothing over a multi-chunk table and turns the bar live within seconds.
     */
    private static final int FIRST_PAGE_ROWS = 1000;

    /**
     * Window-function boundary sampling over a very large table sorts the whole key set; cap
     * it so an unsplittable random text/UUID key does not hold the load for the full statement
     * timeout before the cheap fallback can run.
     */
    private static final int SAMPLED_SPLIT_TIMEOUT_SECONDS = 30;

    /**
     * When sampled boundary splitting fails for a large table whose key is not an integral
     * leading column (for example random UUID varchar keys), indexing each keyset chunk in key
     * order turns the full scan into random heap reads. For a large load on a non-MySQL source
     * use one sequential scan instead: PostgreSQL-family sources with TID range scans can split
     * it by heap block and resume per range; otherwise it loses mid-table resume but lets the
     * database stream the table in physical order. MySQL-family sources are excluded because
     * InnoDB stores rows clustered by the primary key, so keyset chunks walk the table in heap
     * order and keep checkpoints, resume, and live progress (see {@code mysqlFamilySource}).
     */
    private static final long SAMPLED_SPLIT_STREAM_FALLBACK_ROWS = 1_000_000L;

    /** pg_stats correlation below this means index order is poorly aligned with heap order. */
    private static final double PG_LOW_HEAP_CORRELATION = 0.5d;

    /** Default heap-order / plan-probe timeout for advisory metadata queries. */
    private static final int METADATA_PROBE_TIMEOUT_SECONDS = 30;

    /** Target bytes buffered per full-load source fetch; caps wide-row fetch sizes. */
    private static final long FETCH_BUFFER_TARGET_BYTES = 8L * 1024 * 1024;

    /**
     * Marker stored in {@code last_pk_json} of a physical-range completion checkpoint. Such
     * rows reuse {@link ChunkCheckpoint#STATUS_RANGE_DONE} but their numeric bounds are heap
     * block numbers, not key values, so keyed resume must not interpret them as a key layout.
     */
    private static final String PHYSICAL_CHECKPOINT_MARKER = "PHYSICAL_CTID";


    /**
     * Replaces streamed LOB values with heap values so {@link PgCopyRenderer} can put them
     * on a CSV line.
     *
     * <p>A replayable value (already spilled by the LOB policy) is read from its file. A
     * one-shot value is read straight from the live source stream — the common case, with
     * no disk round trip — but only up to {@code sync.pg-copy-stream-lob-max-bytes}. Once
     * that cap is crossed the already-read prefix and the rest of the stream are written to
     * a spill file, so the batched fallback can still bind the value after this method
     * disables COPY for the table; the source stream is consumed exactly once either way.
     *
     * @return true when the row is ready to render (no streamed value left), false when the
     *     caller must stop using COPY for this table
     */
    static boolean materializeCopyLobs(Map<String, Object> row, List<String> columns,
                                       long maxBytes, Path spillDir) throws SQLException {
        boolean allMaterialized = true;
        Map<String, String> actualKeys = null;
        for (String column : columns) {
            String actualKey = column;
            Object value = row.get(column);
            if (value == null && !row.containsKey(column)) {
                if (actualKeys == null) {
                    actualKeys = new java.util.HashMap<>(Math.max(16, row.size() * 2));
                    for (String key : row.keySet()) {
                        if (key != null) {
                            actualKeys.putIfAbsent(
                                    key.toUpperCase(java.util.Locale.ROOT), key);
                        }
                    }
                }
                actualKey = actualKeys.get(column == null ? null
                        : column.toUpperCase(java.util.Locale.ROOT));
                if (actualKey == null) {
                    continue;
                }
                value = row.get(actualKey);
            }
            if (!(value instanceof LobValue lob)) {
                continue;
            }
            if (maxBytes <= 0) {
                // Materialization is switched off: leave even a one-shot stream unconsumed
                // so the batched path can bind it directly. The COPY gate keeps streamed
                // tables out of this path when the knob is 0.
                return false;
            }
            try {
                if (lob.replayable()) {
                    if (lob.length() < 0 || lob.length() > maxBytes) {
                        // Replayable and over the cap: safe to bind later, but the CSV line
                        // cannot carry it. Keep scanning: a one-shot value in a later column
                        // must still be spilled before the cursor moves.
                        allMaterialized = false;
                        continue;
                    }
                    Object materialized = readLobFully(lob);
                    lob.release();
                    row.put(actualKey, materialized);
                } else {
                    Object materialized = readOrSpillLob(lob, maxBytes, spillDir);
                    row.put(actualKey, materialized);
                    if (materialized instanceof LobValue) {
                        allMaterialized = false;
                    }
                }
            } catch (IOException e) {
                throw new SQLException("Failed to materialize a streamed value of " + column
                        + " for the bulk writer", e);
            }
        }
        return allMaterialized;
    }

    /** Reads a replayable value whose size is already known to be within the cap. */
    private static Object readLobFully(LobValue lob) throws IOException {
        if (lob.kind() == LobValue.Kind.TEXT) {
            StringBuilder text = new StringBuilder((int) Math.min(lob.length(), 1L << 20));
            try (Reader reader = lob.openReader()) {
                char[] buffer = new char[8192];
                int n;
                while ((n = reader.read(buffer)) != -1) {
                    text.append(buffer, 0, n);
                }
            }
            return text.toString();
        }
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(
                (int) Math.min(lob.length(), 1L << 20));
        try (InputStream in = lob.openStream()) {
            byte[] buffer = new byte[8192];
            int n;
            while ((n = in.read(buffer)) != -1) {
                bytes.write(buffer, 0, n);
            }
        }
        return bytes.toByteArray();
    }

    /**
     * Reads a one-shot value up to {@code maxBytes}. Within the cap it returns a String or
     * byte[]; beyond it the prefix plus the remaining stream land in a spill file and a
     * replayable {@link LobValue} is returned instead.
     */
    private static Object readOrSpillLob(LobValue lob, long maxBytes, Path spillDir)
            throws IOException {
        if (lob.kind() == LobValue.Kind.TEXT) {
            StringBuilder prefix = new StringBuilder();
            char[] buffer = new char[8192];
            long chars = 0;
            boolean overflow = false;
            try (Reader reader = lob.openReader()) {
                int n;
                while ((n = reader.read(buffer)) != -1) {
                    prefix.append(buffer, 0, n);
                    chars += n;
                    if (chars > maxBytes) {
                        overflow = true;
                        break;
                    }
                }
                if (!overflow) {
                    return prefix.toString();
                }
                Path file = Files.createTempFile(spillDir, LobSpillSession.FILE_PREFIX, ".lob");
                try (Writer out = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
                    out.write(prefix.toString());
                    int m;
                    while ((m = reader.read(buffer)) != -1) {
                        out.write(buffer, 0, m);
                        chars += m;
                    }
                } catch (IOException | RuntimeException e) {
                    Files.deleteIfExists(file);
                    throw e;
                }
                return LobValues.spilled(file, LobValue.Kind.TEXT, chars);
            }
        }
        ByteArrayOutputStream prefix = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        boolean overflow = false;
        try (InputStream in = lob.openStream()) {
            int n;
            while ((n = in.read(buffer)) != -1) {
                prefix.write(buffer, 0, n);
                if (prefix.size() > maxBytes) {
                    overflow = true;
                    break;
                }
            }
            if (!overflow) {
                return prefix.toByteArray();
            }
            Path file = Files.createTempFile(spillDir, LobSpillSession.FILE_PREFIX, ".lob");
            long bytes = prefix.size();
            try (OutputStream out = Files.newOutputStream(file)) {
                prefix.writeTo(out);
                int m;
                while ((m = in.read(buffer)) != -1) {
                    out.write(buffer, 0, m);
                    bytes += m;
                }
            } catch (IOException | RuntimeException e) {
                Files.deleteIfExists(file);
                throw e;
            }
            return LobValues.spilled(file, LobValue.Kind.BINARY, bytes);
        }
    }

    /**
     * PG 基线快路径：整段行渲染成 CSV 行后经 COPY 协议流入，段大小即批量大小。
     * 段失败（类型渲染/约束/连接）时该段尚未提交，缓冲行原样回落批量 upsert，
     * 逐行错误粒度与现有路径一致；已提交的段由块级重试的 upsert 语义吸收。
     */
    private WriteStats writeWithPgCopy(Connection targetConn, String copySql, String upsertSql,
                                       List<String> copyColumns, List<String> bindOrder,
                                       Map<String, Integer> typeByColumn,
                                       Map<String, String> typeNameByColumn,
                                       ResultSet rs, RowReadPlan readPlan, SyncContext ctx,
                                       ColumnCleanser cleanser, List<String> pkTrack,
                                       PkCursor sink, ThroughputMeter throughput, int batchSize,
                                       LobSpillSession spillSession, boolean commitEachBatch,
                                       CopyLatch copyLatch, boolean binaryCopy)
            throws SQLException {
        WriteStats stats = new WriteStats();
        boolean applyCleanser = !cleanser.isNoOp();
        // One segment buffer instead of a per-row byte[] list; the UTF-8 encoder writes
        // directly into it from a reusable char[].
        ReusableByteArrayOutputStream rendered = new ReusableByteArrayOutputStream(64 * 1024);
        java.io.OutputStreamWriter renderedWriter = binaryCopy ? null
                : new java.io.OutputStreamWriter(rendered,
                        java.nio.charset.StandardCharsets.UTF_8);
        if (binaryCopy) {
            rendered.write(PgCopyBinaryRenderer.HEADER, 0, PgCopyBinaryRenderer.HEADER.length);
        }
        StringBuilder line = new StringBuilder(256);
        char[] lineChars = new char[512];
        List<Map<String, Object>> buffered = new ArrayList<>(batchSize);
        // Row maps are recycled through the segment flush: a 10M-row baseline otherwise
        // allocates and discards 10M short-lived LinkedHashMaps for no reason.
        List<Map<String, Object>> spare = new ArrayList<>(batchSize);
        Map<String, Object> row = newRow(spare);
        long mark = System.nanoTime();
        // Two consecutive failures (with no success between) mean this driver does not speak
        // COPY the way pgjdbc does. The latch is table-scoped, not call-scoped: the chunked
        // load invokes this writer once per page, and a per-call latch re-probed the same
        // doomed COPY twice on every page.
        CopyLatch latch = copyLatch;
        long renderedBytes = 0L;
        // After the latch breaks nothing is rendered, so the CSV byte count stops moving.
        // Count the buffered (materialized/spilled) row bytes instead, or the now-20000-row
        // segment cap would hold thousands of large values in heap before flushing.
        long bufferedBytes = 0L;
        long lobMaxBytes = properties.getPgCopyStreamLobMaxBytes();
        long segmentBytes = properties.getPgCopySegmentBytes();
        // Resolve the render type once per segment instead of per cell.
        Integer[] copyTypes = new Integer[copyColumns.size()];
        String[] copyTypeNames = new String[copyColumns.size()];
        for (int i = 0; i < copyColumns.size(); i++) {
            String column = copyColumns.get(i);
            copyTypes[i] = typeByColumn.get(column);
            copyTypeNames[i] = typeNameByColumn == null ? null : typeNameByColumn.get(column);
        }
        // Only a streamed column can hand the renderer a LobValue. Skipping the scan on
        // ordinary tables keeps the per-row cost of the fast path unchanged.
        boolean streamedColumns = readPlan.mayStreamLobValue();
        while (rs.next()) {
            JdbcRowMapper.readRowInto(rs, readPlan, ctx.effectiveSourceType(), row, spillSession);
            if (sink != null) {
                extractPkInto(row, pkTrack, sink.values);
            }
            long read = System.nanoTime();
            throughput.recordRead(read - mark);
            if (applyCleanser) {
                cleanser.apply(row);
            }
            // Materialize/spill BEFORE the cursor moves, even when COPY is already broken:
            // the fallback binds these values only at the next segment boundary, and a
            // one-shot stream is invalid by then. A replayable over-cap value needs no
            // action; a one-shot over-cap value is spilled by this call.
            boolean materialized = !streamedColumns
                    || materializeCopyLobs(row, copyColumns, lobMaxBytes,
                            spillStore().directory());
            // The rows stay referenced in `buffered` for the COPY-failure fallback while
            // their CSV also accumulates in `rendered`; count both toward the segment
            // budget so a wide table cannot hold 64MB of CSV plus several times that in
            // row maps before flushing. Ordinary rows still hit the batch-size cap first.
            if (segmentBytes > 0) {
                bufferedBytes += rowBytes(row);
            }
            if (!latch.broken()) {
                if (materialized) {
                    long rowBytes;
                    if (binaryCopy) {
                        try {
                            rowBytes = PgCopyBinaryRenderer.writeRow(rendered, row,
                                    copyColumns, copyTypes, copyTypeNames);
                        } catch (SQLException e) {
                            latch.breakCopy("binary COPY row could not be encoded: "
                                    + e.getMessage());
                            renderedBytes = 0L;
                            stats.notice = "PG COPY was disabled for the rest of this table ("
                                    + latch.breakReason() + "); rows fall back to batched upsert";
                            log.warn("PG COPY disabled for project {}: {}", ctx.projectId(),
                                    latch.breakReason());
                            rowBytes = 0L;
                        }
                    } else {
                        rowBytes = PgCopyRenderer.renderRow(row, copyColumns, copyTypes, line);
                        int length = line.length();
                        if (lineChars.length < length) {
                            lineChars = new char[Math.max(length, lineChars.length * 2)];
                        }
                        line.getChars(0, length, lineChars, 0);
                        try {
                            renderedWriter.write(lineChars, 0, length);
                        } catch (java.io.IOException e) {
                            throw new SQLException("Failed to render a PG COPY row", e);
                        }
                    }
                    // The budget is bytes on the wire; the renderer counts UTF-8 bytes in
                    // the same pass that builds/quote-checks the line (a second full-line
                    // scan per row was pure CPU on large baselines).
                    if (segmentBytes > 0) {
                        renderedBytes += rowBytes;
                    }
                } else {
                    // A value the CSV line cannot carry (over the configured cap or not
                    // replayable). Stop rendering for this table: the rows already buffered
                    // are flushed through the batched upsert at the next segment boundary,
                    // where the spilled value still binds normally.
                    latch.breakCopy("a streamed LOB value exceeds"
                            + " sync.pg-copy-stream-lob-max-bytes or is not replayable");
                    renderedBytes = 0L;
                    // In staging mode the fallback statement targets the (empty) staging
                    // table, so the spilled value simply binds there and the chunk still
                    // ends with the set-based merge. No reason to abandon staging.
                    stats.notice = "PG COPY was disabled for the rest of this table ("
                            + latch.breakReason() + "); rows fall back to batched upsert";
                    log.warn("PG COPY disabled for project {}: {}", ctx.projectId(),
                            latch.breakReason());
                }
            }
            buffered.add(row);
            row = newRow(spare);
            stats.rowRead();
            if (buffered.size() >= batchSize
                    || (segmentBytes > 0 && renderedBytes + bufferedBytes >= segmentBytes)
                    || heapPressure(buffered.size())) {
                if (binaryCopy) {
                    if (!latch.broken()) {
                        rendered.write(PgCopyBinaryRenderer.TRAILER, 0,
                                PgCopyBinaryRenderer.TRAILER.length);
                    }
                } else {
                    try {
                        renderedWriter.flush();
                    } catch (java.io.IOException e) {
                        throw new SQLException("Failed to flush a PG COPY segment", e);
                    }
                }
                boolean attempted = !latch.broken();
                boolean ok = flushCopySegment(targetConn, copySql, upsertSql,
                        rendered.rawBuffer(), rendered.length(), buffered,
                        spare, bindOrder, typeByColumn, stats, ctx, throughput, commitEachBatch,
                        latch.broken());
                rendered.reset();
                if (binaryCopy) {
                    rendered.write(PgCopyBinaryRenderer.HEADER, 0,
                            PgCopyBinaryRenderer.HEADER.length);
                }
                renderedBytes = 0L;
                bufferedBytes = 0L;
                if (attempted) {
                    if (ok) {
                        latch.recordSuccess();
                    } else if (latch.recordFailure()) {
                        stats.notice = "PG COPY failed twice for this table; the rest of the"
                                + " rows use batched upsert";
                        log.warn("PG COPY failed twice for project {}; keeping the batched "
                                + "upsert path for the rest of this table", ctx.projectId());
                    }
                }
            }
            throughput.recordWrite(System.nanoTime() - read);
            mark = System.nanoTime();
        }
        if (!buffered.isEmpty()) {
            if (binaryCopy) {
                if (!latch.broken()) {
                    rendered.write(PgCopyBinaryRenderer.TRAILER, 0,
                            PgCopyBinaryRenderer.TRAILER.length);
                }
            } else {
                try {
                    renderedWriter.flush();
                } catch (java.io.IOException e) {
                    throw new SQLException("Failed to flush a PG COPY segment", e);
                }
            }
            boolean attempted = !latch.broken();
            boolean ok = flushCopySegment(targetConn, copySql, upsertSql,
                    rendered.rawBuffer(), rendered.length(), buffered, spare,
                    bindOrder, typeByColumn, stats, ctx, throughput, commitEachBatch,
                    latch.broken());
            if (attempted) {
                if (ok) {
                    latch.recordSuccess();
                } else if (latch.recordFailure()) {
                    stats.notice = "PG COPY failed twice for this table; the rest of the rows"
                            + " use batched upsert";
                    log.warn("PG COPY failed twice for project {}; keeping the batched upsert"
                            + " path for the rest of this table", ctx.projectId());
                }
            }
        }
        return stats;
    }

    /**
     * @param copyBroken the pass already decided this driver cannot take COPY: skip the
     *     attempt and write the buffered rows through the upsert statement
     * @return true when the segment was copied (or the caller should keep the COPY path);
     *     false when a COPY attempt failed and the segment fell back
     */
    private boolean flushCopySegment(Connection targetConn, String copySql, String upsertSql,
                                  byte[] renderedData, int renderedLength,
                                  List<Map<String, Object>> buffered,
                                  List<Map<String, Object>> spare,
                                  List<String> bindOrder, Map<String, Integer> typeByColumn,
                                  WriteStats stats, SyncContext ctx, ThroughputMeter throughput,
                                  boolean commitEachBatch, boolean copyBroken)
            throws SQLException {
        long start = System.nanoTime();
        if (!copyBroken) {
            // The catch covers the COPY statement only. Putting the commit or the lease check
            // inside it would treat "committed, then the lease was lost" as a failed segment
            // and replay already-committed rows through the insert path (duplicates, or a
            // unique-key abort on an insert-first table). Their exceptions must keep
            // propagating to the chunk retry, exactly as on the batched path.
            boolean copied;
            try {
                stats.inserted += PgCopyBridge.copyInCsv(targetConn, copySql, renderedData,
                        renderedLength);
                copied = true;
            } catch (Exception e) {
                log.warn("PG COPY segment failed for project {}; falling back to batched upsert "
                        + "for {} buffered row(s): {}", ctx.projectId(), buffered.size(), e.toString());
                // A failed COPY aborts the whole transaction: without this rollback the fallback
                // batch would die on 25P02. Committed earlier segments survive it; only the
                // failed (never committed) segment is rewound — exactly what the buffer re-binds.
                if (!targetConn.getAutoCommit()) {
                    targetConn.rollback();
                }
                // The fallback statement targets the same table COPY was writing (the
                // staging table in staging mode), so a failed COPY only degrades this
                // chunk's write to batched INSERT; the set-based merge still runs below.
                copied = false;
            }
            if (copied) {
                if (commitEachBatch) {
                    commitAndRecord(targetConn, throughput);
                }
                ctx.requireLease();
                throughput.recordWrite(System.nanoTime() - start);
                recycle(buffered, spare);
                return true;
            }
        }
        try (PreparedStatement upsert = targetConn.prepareStatement(upsertSql)) {
            JdbcUtil.applyQueryTimeout(upsert, properties.getQueryTimeoutSeconds());
            // PG COPY is never the MySQL packet-cap target, so the one-argument size is exact.
            int applyBatch = Math.max(1, fullLoadBatchSize(ctx));
            int inBatch = 0;
            for (Map<String, Object> bufferedRow : buffered) {
                JdbcRowMapper.bind(upsert, bufferedRow, bindOrder, typeByColumn,
                        ctx.getTargetDialect());
                upsert.addBatch();
                if (++inBatch >= applyBatch) {
                    executeBatch(upsert, targetConn, stats, ctx, throughput, commitEachBatch);
                    inBatch = 0;
                }
            }
            if (inBatch > 0) {
                executeBatch(upsert, targetConn, stats, ctx, throughput, commitEachBatch);
            }
        }
        recycle(buffered, spare);
        return false;
    }

    /**
     * Executes one row outside the batch, for values whose stream ends when the cursor moves.
     *
     * <p>The row must run before the next {@code rs.next()}, but it does not have to be
     * committed that early: the caller commits on the same cadence the batched rows use.
     * Committing here made an oversized-LOB table pay one network round trip and one redo
     * flush per row instead of per batch.
     */
    private void executeSingle(PreparedStatement ps, WriteStats stats,
                               SyncContext ctx, ThroughputMeter throughput) throws SQLException {
        int count;
        try {
            count = ps.executeUpdate();
        } catch (SQLException e) {
            throw new SQLException("Row write failed: " + e.getMessage()
                    + DbErrorHints.spaceSuffix(e),
                    e.getSQLState(), e.getErrorCode(), e);
        }
        throughput.recordBatch();
        ctx.requireLease();
        if (count == 0) {
            return;
        }
        boolean classify = ctx.upsertCountsDistinguishInsertFromUpdate();
        if (!classify) {
            stats.unclassified++;
        } else if (count == 1) {
            stats.inserted++;
        } else {
            stats.updated++;
        }
    }

    /**
     * Fallback for targets without a native upsert: try UPDATE by key, and INSERT only when
     * the update matched nothing. Two statements per row, but still idempotent.
     */
    private WriteStats writeWithEmulatedUpsert(Connection targetConn, String targetTable,
                                               List<String> columns, List<String> pkColumns,
                                               Map<String, Integer> typeByColumn,
                                               Set<String> blobColumns, ResultSet rs,
                                               RowReadPlan readPlan,
                                               SyncContext ctx, ColumnCleanser cleanser,
                                               List<String> pkTrack, PkCursor sink,
                                               ThroughputMeter throughput, int batchSize,
                                               LobSpillSession spillSession,
                                               boolean guardUnchanged)
            throws SQLException {
        SqlDialect dialect = ctx.getTargetDialect();

        String updateSql = dialect.getUpdateByPkSql(ctx.getTargetSchema(), targetTable, columns,
                pkColumns, guardUnchanged);
        String insertSql = dialect.getUpsertSql(ctx.getTargetSchema(), targetTable, columns,
                List.of(), typeByColumn);

        List<String> updateBindOrder = new ArrayList<>();
        if (updateSql != null) {
            // SET clause values first, then the WHERE key values.
            List<String> updatable = new ArrayList<>();
            for (String c : columns) {
                if (!CollectionUtil.containsIgnoreCase(pkColumns, c)) {
                    updatable.add(c);
                }
            }
            updateBindOrder.addAll(updatable);
            // The key precedes the condition in the statement ("WHERE key = ? AND (differs)"),
            // so it binds before the condition's placeholders, not after.
            updateBindOrder.addAll(pkColumns);
            if (guardUnchanged) {
                // The "really differs" condition compares each incoming value three times
                // (see GenericSqlDialect#getUpdateByPkSql), so each column binds three times.
                for (String c : updatable) {
                    updateBindOrder.add(c);
                    updateBindOrder.add(c);
                    updateBindOrder.add(c);
                }
            }
        }

        WriteStats stats = new WriteStats();
        boolean applyCleanser = !cleanser.isNoOp();
        // The existence probe is reached from the guarded replay path and from every
        // key-only conflict, and it is prepared once per copy pass rather than per row.
        // A keyless table has neither a key predicate nor a key conflict to resolve.
        String existsSql = pkColumns.isEmpty() ? null
                : dialect.getSelectByPkSql(ctx.getTargetSchema(), targetTable, pkColumns);
        try (PreparedStatement insert = targetConn.prepareStatement(insertSql);
             PreparedStatement update = updateSql == null ? null
                     : targetConn.prepareStatement(updateSql);
             PreparedStatement exists = existsSql == null ? null
                     : targetConn.prepareStatement(existsSql)) {
            JdbcUtil.applyQueryTimeout(insert, properties.getQueryTimeoutSeconds());
            JdbcUtil.applyQueryTimeout(update, properties.getQueryTimeoutSeconds());
            JdbcUtil.applyQueryTimeout(exists, properties.getQueryTimeoutSeconds());
            int sinceCommit = 0;
            long mark = System.nanoTime();
            // Same reuse as the native writer: one row map for the whole pass.
            Map<String, Object> row = new java.util.LinkedHashMap<>();
            while (rs.next()) {
                long read;
                try {
                    JdbcRowMapper.readRowInto(rs, readPlan, ctx.effectiveSourceType(), row,
                            spillSession);
                    if (sink != null) {
                        // Same rule as the native writer: the boundary must stay a raw source
                        // key.
                        extractPkInto(row, pkTrack, sink.values);
                    }
                    read = System.nanoTime();
                    throughput.recordRead(read - mark);
                    if (applyCleanser) {
                        cleanser.apply(row);
                    }
                    // A row may bind twice (update then insert, or update again after a unique
                    // violation), so a streamed value must be replayable. The read policy
                    // spills for this path; this is a guard against a future policy
                    // regression, and it fails before the first bind rather than midway
                    // through the row.
                    for (Object value : row.values()) {
                        if (!LobValues.isReplayable(value)) {
                            throw new SQLException("Table " + targetTable + " is written through"
                                    + " an emulated upsert, which binds each row more than once;"
                                    + " its large values must be replayable. Enable"
                                    + " sync.lob.streaming-enabled (spill mode) or exclude the"
                                    + " column.");
                        }
                    }
                } catch (SQLException | RuntimeException e) {
                    // A failure before the bind leaves the row's streamed values untracked;
                    // release them here so the source connection does not carry the readers
                    // (or spill files) into the next table. Release is idempotent.
                    releaseRowLobs(row);
                    throw e;
                }
                // A row may bind twice (update then insert, or update again after a unique
                // violation); each bind gets its own temporary LOBs, freed at row end.
                com.qqmu.jync.service.lob.LobBinder.Tracker lobTracker =
                        com.qqmu.jync.service.lob.LobBinder.newTracker();
                try {
                    EmulatedUpsert.Outcome outcome = EmulatedUpsert.apply(
                            insert, update, exists, guardUnchanged, guardUnchanged,
                            (statement, kind) -> {
                                switch (kind) {
                                    case EXISTS -> JdbcRowMapper.bind(statement, row, pkColumns,
                                            typeByColumn, ctx.getTargetDialect(), null,
                                            blobColumns);
                                    case UPDATE -> JdbcRowMapper.bind(statement, row,
                                            updateBindOrder, typeByColumn,
                                            ctx.getTargetDialect(), lobTracker, blobColumns);
                                    case INSERT -> JdbcRowMapper.bind(statement, row, columns,
                                            typeByColumn, ctx.getTargetDialect(), lobTracker,
                                            blobColumns);
                                }
                            });
                    if (outcome == EmulatedUpsert.Outcome.INSERTED) {
                        stats.inserted++;
                    } else if (outcome == EmulatedUpsert.Outcome.UPDATED) {
                        stats.updated++;
                    }
                } finally {
                    lobTracker.releaseAll();
                    releaseRowLobs(row);
                }
                stats.rowRead();
                if (++sinceCommit >= batchSize) {
                    commitAndRecord(targetConn, throughput);
                    throughput.recordBatch();
                    // Same renewal point as the native-batch path: abort before more rows once
                    // the lease is lost. The committed tail stays; the rest replays next time.
                    ctx.requireLease();
                    sinceCommit = 0;
                }
                throughput.recordWrite(System.nanoTime() - read);
                mark = System.nanoTime();
            }
        }
        return stats;
    }

    /** Mutable single-slot holder: primary-key values of the last row a copy pass read. */
    private static final class PkCursor {
        // Reused across the whole chunk: a 10M-row keyset load would otherwise allocate one
        // list per row just to keep the last boundary. Only the final contents are read,
        // after the copy pass returns.
        private final List<Object> values = new ArrayList<>(4);
    }

    /**
     * Pulls the tracked key columns out of one mapped row. Column names may differ in case
     * between the result set and the metadata-derived PK list (Oracle reports upper case),
     * so the lookup falls back to a case-insensitive scan.
     */
    private static void extractPkInto(Map<String, Object> row, List<String> pkColumns,
                                      List<Object> out) {
        out.clear();
        for (String pk : pkColumns) {
            Object value = row.get(pk);
            if (value == null && !row.containsKey(pk)) {
                for (Map.Entry<String, Object> e : row.entrySet()) {
                    if (e.getKey().equalsIgnoreCase(pk)) {
                        value = e.getValue();
                        break;
                    }
                }
            }
            out.add(value);
        }
    }

    /**
     * Keyset-chunked initial full load with an intra-table resume point.
     *
     * <p>Instead of one table-long streamed read, the table is walked as a chain of short
     * bounded pages ({@code WHERE pk > last ORDER BY pk LIMIT chunkSize}). Each page is copied
     * through {@link #copyRows}, which commits it on the target, and only then is the page's
     * boundary persisted to {@code chunk_checkpoint}. A crash therefore costs at most one page
     * of re-read work: the restarted load resumes after the last checkpointed boundary, and
     * the replayed partial page is absorbed by the idempotent upserts.
     *
     * <p>Skips itself (returns false, caller keeps the classic path) when chunking is switched
     * off, no checkpoint repository is wired, or the table has no primary key. On success it
     * fills the result exactly like the classic full load does — row counts, the safety-lagged
     * cursor for keyed incremental strategies, the {@code fc:} fingerprint for FULL_COMPARE —
     * and clears the table's checkpoints, which only ever describe an in-flight load. Note
     * that after a resumed load {@code rowsWritten} counts this pass's rows, not the whole
     * table's; {@code rowsCopied} also carries the resumed prefix.
     */
    private boolean chunkedInitialLoad(Connection sourceConn, Connection targetConn,
                                       TableMeta table, String targetTable,
                                       CursorStrategy strategy, String watermark,
                                       Object upperBound, SyncContext ctx,
                                       TableSyncResult result) throws SQLException {
        FullLoadRoute route = FullLoadRoute.route(table);
        if (checkpoints == null || properties.getChunkSize() <= 0) {
            return false;
        }
        if (route == FullLoadRoute.STREAMING_FALLBACK) {
            // Keyless tables deliberately use ONE streamed SELECT, not OFFSET pages. OFFSET
            // has no stable total order and concurrent inserts shift every later page, which
            // could duplicate or skip rows with no key to absorb the error. A single statement
            // is a consistent statement snapshot and the target transaction rolls back as a
            // whole on failure; it is not resumable, but it cannot silently lose rows.
            result.resumableLoad = false;
            result.resumeUnsupportedReason = "KEYLESS";
            return false;
        }
        List<ChunkCheckpoint> saved = checkpoints
                .findByProjectIdAndTableName(ctx.projectId(), table.getName());
        long fastPathMax = properties.getSmallTableFastPathRows();
        Long approximateRows = table.getApproximateRowCount();
        if (fastPathMax > 0 && saved.isEmpty()
                && approximateRows != null && approximateRows <= fastPathMax
                && smallTableFitsFastPathBytes(table, sourceConn, ctx, approximateRows)) {
            // Small-table fast path: one streamed read instead of sample + keyset pages +
            // per-chunk checkpoints. Not resumable mid-table, but a whole-table replay of a
            // <=50k-row table is cheaper than the checkpoint bookkeeping it replaces.
            result.resumableLoad = false;
            result.resumeUnsupportedReason = "SMALL_TABLE";
            return false;
        }
        int parallelism = resolveParallelism(route, table, ctx);
        if (parallelism <= 1 && saved.isEmpty() && shouldStreamInsteadOfKeysetFallback(table)
                && pgFamilySource(ctx)) {
            Double correlation = readPgCorrelation(sourceConn, table, ctx);
            if (isLowCorrelation(correlation)) {
                return streamFullScanFallback(sourceConn, table, ctx,
                        "pg_stats correlation " + correlation
                                + " is low (index order does not match heap order)");
            }
        }
        // Asked once per table load, never per chunk: from the second chunk on the table holds
        // the first chunk's rows and would answer "not empty", quietly dropping every later
        // chunk back to the upsert. The ranges of a parallel load are disjoint, so a table that
        // was empty at this point is a safe INSERT target for every worker as well.
        boolean insertFirst = useInsertFirst(targetConn, ctx, targetTable,
                table.getPrimaryKeys());
        int chunkSize = chunkSizeFor(table, sourceConn, ctx);
        if (sameInstancePageCapApplies(table, targetTable, ctx)) {
            long rowBytes = actualRowBytes(table, sourceConn, ctx);
            if (rowBytes <= 0) {
                rowBytes = estimatedRowBytes(table);
            }
            chunkSize = serverSideChunkSize(chunkSize, rowBytes);
        }
        boolean done = parallelism > 1
                ? parallelChunkedLoad(sourceConn, targetConn, table, targetTable, strategy,
                        watermark, upperBound, ctx, chunkSize, result, saved, parallelism,
                        insertFirst)
                : sequentialChunkedLoad(sourceConn, targetConn, table, targetTable, strategy,
                        watermark, upperBound, ctx, chunkSize, result, saved, insertFirst);
        if (done && result.resumeUnsupportedReason == null) {
            result.resumableLoad = true;
        }
        return done;
    }

    /**
     * The small-table fast path is an optimisation for cheap tables. A table whose declared
     * row width is large is not cheap even at 50k rows: it is chunked/parallelized instead.
     */
    boolean smallTableFitsFastPathBytes(TableMeta table, Connection sourceConn,
                                        SyncContext ctx, long rows) {
        long maxBytes = properties.getSmallTableFastPathMaxBytes();
        if (maxBytes <= 0 || rows <= 0) {
            return true;
        }
        long rowBytes = actualRowBytes(table, sourceConn, ctx);
        if (rowBytes <= 0) {
            rowBytes = estimatedRowBytes(table);
        }
        return rowBytes <= 0 || rowBytes <= maxBytes / rows;
    }

    /**
     * One worker walking the whole key span: each page starts where the previous page's
     * checkpoint ended, so a resume never re-reads more than the one interrupted page.
     */
    private boolean sequentialChunkedLoad(Connection sourceConn, Connection targetConn,
                                          TableMeta table, String targetTable,
                                          CursorStrategy strategy, String watermark,
                                          Object upperBound, SyncContext ctx, int chunkSize,
                                          TableSyncResult result, List<ChunkCheckpoint> saved,
                                          boolean insertFirst)
            throws SQLException {
        // Checkpoints left by an earlier parallel run are organized into key ranges this path
        // does not walk; dropping them and reloading is safe (idempotent upserts) and keeps the
        // sequential resume model single-valued. Range 0 of a parallel split is a slice of the
        // span, not the whole table, so its non-null bounds also mark it foreign.
        boolean foreignModel = saved.stream().anyMatch(c ->
                (c.getRangeIndex() != null && c.getRangeIndex() != 0)
                        || ChunkCheckpoint.STATUS_RANGE_DONE.equals(c.getStatus())
                        || ChunkCheckpoint.STATUS_KEYLESS_CHUNK.equals(c.getStatus())
                        || c.getRangeLower() != null || c.getRangeUpper() != null
                        || c.getRangeLowerKey() != null || c.getRangeUpperKey() != null);
        if (foreignModel) {
            log.info("Discarding parallel-range checkpoints for {}: reloading sequentially",
                    table.getName());
            checkpoints.deleteByProjectIdAndTableName(ctx.projectId(), table.getName());
            saved = List.of();
        }
        List<String> pk = table.getPrimaryKeys();
        List<String> pkTypeNames = pkTypeNames(table, pk);
        // The resume prefix was already copied (and committed) by an earlier attempt. Count it
        // in the load's total so the lifetime figure does not fall when the tail completes.
        long alreadyCopied = copiedRows(saved);
        // A production context can borrow a fresh pair per chunk. That keeps a connection
        // that a previous chunk retired from poisoning every later attempt; hand-built test
        // contexts without a provider keep using the cycle's connections.
        Connection chunkSource = ctx.getConnectionProvider() == null ? sourceConn : null;
        Connection chunkTarget = ctx.getConnectionProvider() == null ? targetConn : null;

        RangeResume resume = resumePoint(saved, 0, table);
        List<Object> lastPk = resume.boundary;
        int chunkIndex = resume.nextChunkIndex;
        if (lastPk != null) {
            log.info("Resuming chunked full load of {} from chunk {} (keyset boundary kept)",
                    table.getName(), chunkIndex);
            // The checkpoint says "everything at or below this key boundary was copied" (a
            // composite/text key uses the same row-comparison OR-chain as the page query).
            // If the source now holds a different count below that boundary — a truncate,
            // rebuild or key rewrite between attempts — resuming would silently skip the
            // changed prefix. Validate every key shape and every cursor strategy, not only
            // the single-numeric-PK shortcut.
            long expected = alreadyCopied;
            long actual;
            try {
                // Count keys in the copied prefix without a cursor-time bound: an UPDATE
                // below the boundary may move its cursor past the first attempt's watermark
                // (that change belongs to the next incremental window and must not force a
                // reload), while a truncate/reseed/re-key changes the row count. Comparison
                // of the boundary key itself catches a re-seeded table with the same count.
                actual = countSourceKeyRange(sourceConn, table, null, lastPk, null, null, ctx);
            } catch (SQLException e) {
                // The check is protective, not required: a transient count failure must
                // not fail a table whose checkpoint is still usable.
                log.warn("Could not validate the resume boundary of {} ({}); resuming"
                        + " from the kept checkpoint", table.getName(), e.getMessage());
                actual = expected;
            }
            if (actual != expected) {
                log.warn("Chunked full load of {} resumes at key {} but the source holds"
                                + " {} row(s) at or below it (checkpointed {}); reloading"
                                + " the table from the start",
                        table.getName(), lastPk, actual, expected);
                checkpoints.deleteByProjectIdAndTableName(ctx.projectId(), table.getName());
                saved = List.of();
                lastPk = null;
                chunkIndex = 0;
                alreadyCopied = 0;
            }
        }

        long totalRead = 0;
        while (true) {
            // Stop-requested abort (final review FIX 2): a CDC disable/rebaseline/shutdown
            // whose join budget expired INTERRUPTS this thread; without this check the load
            // kept writing to the target for hours after "stopped" (the per-batch
            // ctx.requireLease() never fires — the lease is the consumer's own and stays
            // fresh). A chunk boundary is a safe abort point: the previous chunk is
            // committed AND checkpointed, so the load resumes exactly here and a CDC
            // baseline stays not-done (baseline_done only flips after the last chunk). The
            // interrupt flag is deliberately left SET — CdcBaselineService and CdcConsumer
            // read it to tell this abort from a real failure (no ERROR hat on a legitimate
            // stop). Blast radius: this is the shared polling engine, but in production
            // only CdcConsumerManager ever interrupts, and only CDC consumer threads —
            // polling cycles (Quartz fires, sync-now) are never interrupted mid-run, so
            // polling behavior is unchanged; at shutdown an interrupt-abort is the desired
            // behavior for both modes.
            if (Thread.currentThread().isInterrupted()) {
                throw new StopRequestedException("Full load of " + table.getName()
                        + " aborted at chunk " + chunkIndex
                        + ": stop requested (thread interrupted)");
            }
            // First page ramps up: a fresh table's first checkpoint should land in seconds,
            // not after a full chunk on a wide table.
            int pageSize = chunkIndex == 0 && lastPk == null
                    ? Math.min(chunkSize, FIRST_PAGE_ROWS) : chunkSize;
            List<Object> params = new ArrayList<>();
            String pageSql = KeysetChunker.pageSql(ctx.getSourceDialect(), ctx.getSourceSchema(),
                    table.getName(), pk, lastPk, null, strategy, upperBound, pageSize, params,
                    pkTypeNames);
            ChunkCopy copy = copyFullLoadChunk(chunkSource, chunkTarget, pageSql, params,
                    table, targetTable, ctx, pk, insertFirst, null,
                    new PageKeyScope(lastPk, null));
            WriteStats stats = copy.stats();
            if (stats.read == 0) {
                break;
            }
            totalRead += stats.read;
            result.rowsInserted += stats.inserted;
            result.rowsUpdated += stats.updated;
            result.rowsChangedUnclassified += stats.unclassified;
            if (result.notice == null) {
                result.notice = stats.notice;
            }
            // Checkpoint only after the page's rows are committed on the target: a page that
            // died mid-write leaves no boundary behind and is simply re-read next time. The
            // attempt's watermark rides along so a later resume rewinds the cursor to it.
            ChunkCheckpoint checkpoint = new ChunkCheckpoint(ctx.projectId(), table.getName(), 0,
                    chunkIndex, KeysetChunker.encodePk(copy.sink().values),
                    (int) Math.min(stats.read, Integer.MAX_VALUE), ChunkCheckpoint.STATUS_CHUNK);
            checkpoint.setWatermark(watermark);
            checkpoints.save(checkpoint);
            FullLoadActivity.recordRangeRows(ctx.projectId(), table.getName(), 0,
                    alreadyCopied + totalRead);
            lastPk = copy.sink().values;
            chunkIndex++;
            if (stats.read < pageSize) {
                break;
            }
            ctx.requireLease();
        }

        // The load finished (or the table turned out empty): resume points served their purpose.
        checkpoints.deleteByProjectIdAndTableName(ctx.projectId(), table.getName());
        result.rowsWritten = totalRead;
        result.rowsCopied = alreadyCopied + totalRead;
        result.newCursorValue = fullLoadCursorTail(table, strategy,
                resumeWatermark(saved, watermark), alreadyCopied + totalRead);
        return true;
    }

    /**
     * Plans the NULL-cursor part of an incremental window.
     *
     * <p>Re-reading every NULL-cursor row every poll is unbounded, but a row whose cursor is
     * NULL can never enter a time/key window and its later updates keep it NULL. The plan
     * combines two bounds:
     * <ul>
     *   <li>a full {@code cursor IS NULL} rescan at most once per
     *       {@code sync.null-cursor-refresh-ms} (updates to already-delivered rows and
     *       inserts with a non-monotonic key are picked up there);</li>
     *   <li>between rescans, only NULL rows with a primary key above the last covered key,
     *       so newly inserted NULL rows are delivered on the next poll. A single comparable
     *       primary key is required; anything else keeps the full rescan every cycle.</li>
     * </ul>
     * Returns null when the table is empty (no NULL rows to add); on a metadata failure it
     * falls back to the unbounded full rescan, never to skipping.
     */
    private NullCursorPlan planNullCursor(Connection sourceConn, TableMeta table,
                                          CursorStrategy strategy, SyncContext ctx,
                                          String cursorCol) {
        long refreshMs = properties.getNullCursorRefreshMs();
        String key = cacheProjectId(ctx) + "|"
                + (ctx.getSourceSchema() == null ? "" : ctx.getSourceSchema()) + "|"
                + table.getName() + "|" + strategy.getColumn();
        long now = System.currentTimeMillis();
        // When the table has no NULL-cursor rows at all, every poll used to pay MAX(pk) and
        // an OR-cursor-IS-NULL predicate (and for composite/binary PKs a full NULL scan).
        // Probe with a one-row query at most once per refresh interval; a new NULL row is
        // still discovered within that interval, never silently skipped.
        if (refreshMs > 0) {
            NullCursorPresence presence = nullCursorPresence.get(key);
            if (presence == null || now - presence.checkedAt() >= refreshMs) {
                Boolean hasNull = probeNullCursorPresence(sourceConn, table, strategy, ctx,
                        cursorCol);
                if (hasNull != null) {
                    presence = new NullCursorPresence(hasNull, now);
                    nullCursorPresence.put(key, presence);
                }
            }
            if (presence != null && !presence.hasNull()) {
                return new NullCursorPlan("", java.util.List.of(), null);
            }
        }
        String pk = singleComparablePk(table);
        if (pk == null) {
            // Composite / non-comparable PK: a PK-range bound cannot be expressed in the
            // single predicate, so do one full NULL scan per refresh interval instead of
            // re-reading every NULL row on every poll. First poll and every expiry scan.
            NullCursorState state = nullCursorStates.get(key);
            boolean fullScan = refreshMs <= 0 || state == null || state.fullScanAt == 0
                    || now - state.fullScanAt >= refreshMs;
            if (!fullScan) {
                return new NullCursorPlan("", java.util.List.of(), null);
            }
            return new NullCursorPlan(" OR " + cursorCol + " IS NULL", java.util.List.of(),
                    new PendingNullScan(key, null, true));
        }
        if (refreshMs <= 0) {
            return new NullCursorPlan(" OR " + cursorCol + " IS NULL", java.util.List.of(),
                    null);
        }
        Object maxPk;
        try {
            maxPk = maxPrimaryKey(sourceConn, table, pk, ctx);
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not read MAX({}) of {} ({}); re-reading every NULL row this"
                    + " cycle", pk, table.getName(), e.toString());
            return new NullCursorPlan(" OR " + cursorCol + " IS NULL", java.util.List.of(),
                    null);
        }
        if (maxPk == null) {
            return null;              // empty table: no NULL row can exist
        }
        NullCursorState state = nullCursorStates.get(key);
        boolean fullScan = state == null || state.pk == null
                || now - state.fullScanAt >= refreshMs;
        if (fullScan) {
            return new NullCursorPlan(" OR " + cursorCol + " IS NULL", java.util.List.of(),
                    new PendingNullScan(key, maxPk, true));
        }
        SqlDialect dialect = ctx.getSourceDialect();
        ColumnMeta pkColumn = table.column(pk).orElse(null);
        int pkType = pkColumn == null ? Types.VARCHAR : pkColumn.getJdbcType();
        String pkRef = dialect.quoteIdentifier(pk);
        String low = dialect.comparisonPlaceholder(pkType, state.pk);
        String high = dialect.comparisonPlaceholder(pkType, maxPk);
        String clause = " OR (" + cursorCol + " IS NULL AND " + pkRef + " > " + low
                + " AND " + pkRef + " <= " + high + ")";
        return new NullCursorPlan(clause, java.util.List.of(state.pk, maxPk),
                new PendingNullScan(key, maxPk, false));
    }

    /** One-row existence probe for NULL-cursor rows; null when the probe itself fails. */
    private Boolean probeNullCursorPresence(Connection sourceConn, TableMeta table,
                                            CursorStrategy strategy, SyncContext ctx,
                                            String cursorCol) {
        SqlDialect dialect = ctx.getSourceDialect();
        String base = "SELECT 1 FROM " + dialect.qualify(ctx.getSourceSchema(), table.getName())
                + " WHERE " + dialect.quoteIdentifier(strategy.getColumn()) + " IS NULL";
        String sql = dialect.getPaginationSql(base, 0, 1);
        try (Statement st = sourceConn.createStatement()) {
            JdbcUtil.applyQueryTimeout(st, properties.getMetadataQueryTimeoutSeconds());
            try (ResultSet rs = st.executeQuery(sql)) {
                return rs.next();
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not probe NULL cursor rows of {} ({}); keeping the old window",
                    table.getName(), e.toString());
            return null;
        }
    }

    /** The greatest primary-key value currently in the table, or null when it holds no rows. */
    private Object maxPrimaryKey(Connection sourceConn, TableMeta table, String pk,
                                 SyncContext ctx) throws SQLException {
        SqlDialect dialect = ctx.getSourceDialect();
        String sql = "SELECT MAX(" + dialect.quoteIdentifier(pk) + ") FROM "
                + dialect.qualify(ctx.getSourceSchema(), table.getName());
        try (Statement st = sourceConn.createStatement()) {
            JdbcUtil.applyQueryTimeout(st, properties.getMetadataQueryTimeoutSeconds());
            try (ResultSet rs = st.executeQuery(sql)) {
                return rs.next() ? rs.getObject(1) : null;
            }
        }
    }

    /** Records a successful NULL-cursor scan; a failed window leaves the state untouched. */
    private void recordNullScan(PendingNullScan pending) {
        if (pending == null || (pending.nextPk() == null && !pending.fullScan())) {
            return;
        }
        NullCursorState state = nullCursorStates.computeIfAbsent(pending.key(),
                k -> new NullCursorState());
        if (pending.nextPk() != null) {
            state.pk = pending.nextPk();
        }
        if (pending.fullScan()) {
            state.fullScanAt = System.currentTimeMillis();
        }
    }

    /** A single primary key whose type supports {@code >} in every supported source. */
    private static String singleComparablePk(TableMeta table) {
        java.util.List<String> keys = table.getPrimaryKeys();
        if (keys == null || keys.size() != 1) {
            return null;
        }
        ColumnMeta column = table.column(keys.get(0)).orElse(null);
        if (column == null || !isComparablePkType(column.getJdbcType())) {
            return null;
        }
        return column.getName();
    }

    private static boolean isComparablePkType(int type) {
        switch (type) {
            case Types.TINYINT:
            case Types.SMALLINT:
            case Types.INTEGER:
            case Types.BIGINT:
            case Types.NUMERIC:
            case Types.DECIMAL:
            case Types.CHAR:
            case Types.VARCHAR:
            case Types.LONGVARCHAR:
            case Types.NCHAR:
            case Types.NVARCHAR:
            case Types.DATE:
            case Types.TIME:
            case Types.TIMESTAMP:
            case Types.TIMESTAMP_WITH_TIMEZONE:
                return true;
            default:
                return false;
        }
    }

    /**
     * One-time probe (cached per project/table/column) of how many rows carry a NULL cursor.
     * Over the cap the OR IS NULL branch is dropped with a warning; those rows were delivered
     * when written, and re-reading them every poll is unbounded. Unknown metadata keeps the
     * old behavior.
     */
    private boolean nullCursorWithinCap(Connection sourceConn, TableMeta table,
                                        CursorStrategy strategy, SyncContext ctx) {
        long cap = properties.getNullCursorMaxRows();
        if (cap <= 0) {
            return true;
        }
        String key = cacheProjectId(ctx) + "|"
                + table.getName().toUpperCase(java.util.Locale.ROOT) + "|"
                + strategy.getColumn().toUpperCase(java.util.Locale.ROOT);
        Boolean over = nullCursorOverCap.get(key);
        if (over != null) {
            return !over;
        }
        SqlDialect dialect = ctx.getSourceDialect();
        String sql = "SELECT COUNT(*) FROM "
                + dialect.qualify(ctx.getSourceSchema(), table.getName())
                + " WHERE " + dialect.quoteIdentifier(strategy.getColumn()) + " IS NULL";
        try (PreparedStatement ps = sourceConn.prepareStatement(sql)) {
            JdbcUtil.applyQueryTimeout(ps, properties.getMetadataQueryTimeoutSeconds());
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                long nulls = rs.getLong(1);
                boolean exceeds = nulls > cap;
                nullCursorOverCap.put(key, exceeds);
                if (exceeds) {
                    log.warn("{} has {} row(s) with a NULL cursor column {} (cap {}); the"
                                    + " incremental window no longer re-reads them. New rows"
                                    + " with a NULL cursor need a full reload to be delivered",
                            table.getName(), nulls, strategy.getColumn(), cap);
                }
                return !exceeds;
            }
        } catch (SQLException e) {
            log.debug("Could not count NULL cursor rows of {} ({}); keeping the old window",
                    table.getName(), e.getMessage());
            return true;
        }
    }

    /** Whether the chunk boundary and the incremental cursor are the same single key. */
    /**
     * Drops the checkpoints of any parallel range whose source rows below its resume boundary
     * no longer match what was copied (a truncate/rebuild between attempts). Only the case
     * the range count can express exactly is checked: a single-column primary key used as
     * the cursor, so the range is numeric and the count is one index range. A failure to
     * count leaves the checkpoints alone (best-effort, like the sequential check).
     */
    private List<ChunkCheckpoint> validateParallelResume(Connection sourceConn, TableMeta table,
                                                         CursorStrategy strategy,
                                                         List<KeyRange> ranges,
                                                         List<ChunkCheckpoint> usable,
                                                         SyncContext ctx) {
        if (usable.isEmpty()) {
            return usable;
        }
        java.util.Map<Integer, List<ChunkCheckpoint>> byRange = new java.util.HashMap<>();
        for (ChunkCheckpoint checkpoint : usable) {
            if (checkpoint.getRangeIndex() != null) {
                byRange.computeIfAbsent(checkpoint.getRangeIndex(), k -> new ArrayList<>())
                        .add(checkpoint);
            }
        }
        java.util.Set<Integer> invalid = new java.util.HashSet<>();
        for (Map.Entry<Integer, List<ChunkCheckpoint>> entry : byRange.entrySet()) {
            int rangeIndex = entry.getKey();
            if (rangeIndex < 0 || rangeIndex >= ranges.size()) {
                invalid.add(rangeIndex);
                continue;
            }
            List<ChunkCheckpoint> rangeCheckpoints = entry.getValue();
            KeyRange range = ranges.get(rangeIndex);
            boolean done = false;
            ChunkCheckpoint doneMarker = null;
            List<ChunkCheckpoint> chunks = new ArrayList<>();
            for (ChunkCheckpoint checkpoint : rangeCheckpoints) {
                if (ChunkCheckpoint.STATUS_RANGE_DONE.equals(checkpoint.getStatus())) {
                    done = true;
                    doneMarker = checkpoint;
                    continue;
                }
                if (checkpoint.getChunkIndex() == null
                        || !ChunkCheckpoint.STATUS_CHUNK.equals(checkpoint.getStatus())) {
                    continue;
                }
                chunks.add(checkpoint);
            }
            if (chunks.isEmpty()) {
                // A freshly finished empty range stores RANGE_DONE at chunk 0 with no chunk
                // rows. Re-count the source window at its watermark: rows inserted into the
                // gap after the first attempt (at or below that watermark) would otherwise
                // be skipped forever. Old/synthetic RANGE_DONE rows (chunk > 0) carry no
                // recorded row count and stay trusted for compatibility.
                if (done && doneMarker != null
                        && Integer.valueOf(0).equals(doneMarker.getChunkIndex())) {
                    Object doneBound = doneMarker.getWatermark() == null || strategy == null
                            ? null : parseCursor(doneMarker.getWatermark(), strategy);
                    validateResumeSegment(sourceConn, table, rangeIndex, range.lower, range.upper,
                            strategy, doneBound, 0L, invalid, ctx);
                }
                continue;
            }
            chunks.sort(java.util.Comparator.comparingInt(ChunkCheckpoint::getChunkIndex));
            ChunkCheckpoint latest = chunks.get(chunks.size() - 1);
            if (latest.getLastPkJson() == null) {
                if (!done) {
                    continue;
                }
            }
            List<Object> latestBoundary = latest.getLastPkJson() == null ? null
                    : KeysetChunker.decodePk(latest.getLastPkJson(), pkJdbcTypes(table));
            if (latestBoundary == null || latestBoundary.isEmpty()) {
                invalid.add(rangeIndex);
                log.warn("Parallel full load of {} range {} has an unreadable resume boundary;"
                        + " reloading the range", table.getName(), rangeIndex);
                continue;
            }
            if (!done && !boundaryStillExists(sourceConn, table, latestBoundary, ctx)) {
                // A surviving boundary is cheap, but the range count below is the real
                // check; keep this probe for the diagnostic when the count query fails.
                invalid.add(rangeIndex);
                log.warn("Parallel full load of {} resumes range {} at a key the source no"
                                + " longer has; reloading the range from its start",
                        table.getName(), rangeIndex);
                continue;
            }
            List<Object> segLower = range.lower;
            List<Object> segPrevUpper = null;
            long segExpected = 0L;
            boolean segActive = false;
            CursorStrategy segStrategy = null;
            Object segBound = null;
            boolean countFailed = false;
            for (int i = 0; i < chunks.size(); i++) {
                ChunkCheckpoint checkpoint = chunks.get(i);
                List<Object> chunkUpper = checkpoint.getLastPkJson() == null
                        || checkpoint.getLastPkJson().isEmpty() ? null
                        : KeysetChunker.decodePk(checkpoint.getLastPkJson(), pkJdbcTypes(table));
                if (chunkUpper == null || chunkUpper.isEmpty()) {
                    invalid.add(rangeIndex);
                    log.warn("Parallel full load of {} range {} has an unreadable chunk"
                                    + " boundary; reloading the range", table.getName(),
                            rangeIndex);
                    countFailed = true;
                    break;
                }
                // A completed range claims the whole slice up to its original upper edge;
                // a partial range only claims rows up to its newest copied boundary.
                List<Object> effectiveUpper = done && i == chunks.size() - 1
                        ? range.upper : chunkUpper;
                Object bound = checkpoint.getWatermark() == null || strategy == null ? null
                        : parseCursor(checkpoint.getWatermark(), strategy);
                CursorStrategy boundStrategy = bound == null ? null : strategy;
                if (segActive && (!java.util.Objects.equals(segBound, bound)
                        || segStrategy != boundStrategy)) {
                    if (!validateResumeSegment(sourceConn, table, rangeIndex, segLower,
                            segPrevUpper, segStrategy, segBound, segExpected, invalid, ctx)) {
                        countFailed = true;
                        break;
                    }
                    segLower = segPrevUpper;
                    segExpected = 0L;
                    segActive = false;
                }
                if (!segActive) {
                    segActive = true;
                    segStrategy = boundStrategy;
                    segBound = bound;
                }
                segExpected += checkpoint.getRowsCopied() == null
                        ? 0 : checkpoint.getRowsCopied();
                segPrevUpper = effectiveUpper;
            }
            if (!countFailed && segActive) {
                validateResumeSegment(sourceConn, table, rangeIndex, segLower, segPrevUpper,
                        segStrategy, segBound, segExpected, invalid, ctx);
            }
        }
        if (invalid.isEmpty()) {
            return usable;
        }
        // The invalidated ranges restart at chunk 0. Their old rows must go first: a stale
        // (rangeIndex, 0) row makes the new checkpoint INSERT collide on the unique key, and
        // a stale later chunk would otherwise seed a resume that skips the reloaded prefix.
        boolean deleted = true;
        for (int rangeIndex : invalid) {
            try {
                checkpoints.deleteByProjectIdAndTableNameAndRangeIndex(
                        ctx.projectId(), table.getName(), rangeIndex);
            } catch (RuntimeException e) {
                deleted = false;
                log.warn("Could not drop the stale checkpoints of range {} for {} ({});"
                                + " restarting the whole table load instead", rangeIndex,
                        table.getName(), e.getMessage());
                break;
            }
        }
        if (!deleted) {
            // Reload every range from its start rather than resume from in-memory rows whose
            // database counterparts may be gone.
            checkpoints.deleteByProjectIdAndTableName(ctx.projectId(), table.getName());
            return List.of();
        }
        return usable.stream()
                .filter(c -> c.getRangeIndex() == null || !invalid.contains(c.getRangeIndex()))
                .toList();
    }

    /**
     * Counts one resume-validation segment at the checkpoint's own watermark. Returns false
     * when the count statement failed (best effort: keep the checkpoint).
     */
    private boolean validateResumeSegment(Connection sourceConn, TableMeta table, int rangeIndex,
                                          List<Object> lower, List<Object> upper,
                                          CursorStrategy strategy, Object bound, long expected,
                                          Set<Integer> invalid, SyncContext ctx) {
        try {
            long actual = countSourceKeyRange(sourceConn, table, lower, upper, strategy, bound,
                    ctx);
            if (actual != expected) {
                invalid.add(rangeIndex);
                log.warn("Parallel full load of {} range {} range count changed"
                                + " (source {} vs checkpointed {}); reloading the range",
                        table.getName(), rangeIndex, actual, expected);
            }
            return true;
        } catch (SQLException e) {
            log.warn("Could not validate the resume range {} of {} ({}); keeping the"
                            + " checkpoint", rangeIndex, table.getName(), e.getMessage());
            return false;
        }
    }

    /**
     * Counts rows in one primary-key range on the source for resume validation. Both edges
     * are full key tuples or leading-column prefixes (null means unbounded); the same
     * OR-chain predicate the pager uses handles composite/text keys and the saved attempt's
     * cursor watermark so rows outside that attempt's window do not create false mismatches.
     */
    private long countSourceKeyRange(Connection sourceConn, TableMeta table,
                                     List<Object> lowerExclusive, List<Object> upperInclusive,
                                     CursorStrategy strategy, Object upperBound,
                                     SyncContext ctx) throws SQLException {
        List<Object> params = new ArrayList<>();
        List<String> pkColumns = table.getPrimaryKeys();
        String sql = KeysetChunker.rangeCountSql(ctx.getSourceDialect(), ctx.getSourceSchema(),
                table.getName(), pkColumns, lowerExclusive, upperInclusive,
                strategy, upperBound, params, pkTypeNames(table, pkColumns));
        try (PreparedStatement ps = sourceConn.prepareStatement(sql)) {
            JdbcUtil.applyQueryTimeout(ps, properties.getCopyTimeoutSeconds());
            SqlDialect dialect = ctx.getSourceDialect();
            for (int i = 0; i < params.size(); i++) {
                JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), dialect);
            }
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    /**
     * Point lookup on the checkpoint's boundary primary key. Best-effort: an unreadable
     * source keeps the checkpoint (the count check/best-effort contract).
     */
    private boolean boundaryStillExists(Connection sourceConn, TableMeta table,
                                        List<Object> boundary, SyncContext ctx) {
        List<String> pk = table.getPrimaryKeys();
        if (pk.size() != boundary.size()) {
            return true;                // unexpected shape: do not invalidate on a guess
        }
        SqlDialect dialect = ctx.getSourceDialect();
        List<String> pkTypeNames = pkTypeNames(table, pk);
        StringBuilder where = new StringBuilder();
        for (int i = 0; i < pk.size(); i++) {
            if (i > 0) {
                where.append(" AND ");
            }
            where.append(dialect.quoteIdentifier(pk.get(i))).append(" = ")
                    .append(KeysetChunker.placeholder(dialect, pkTypeNames.get(i)));
        }
        String sql = "SELECT 1 FROM "
                + dialect.qualify(ctx.getSourceSchema(), table.getName())
                + " WHERE " + where;
        try (PreparedStatement ps = sourceConn.prepareStatement(sql)) {
            JdbcUtil.applyQueryTimeout(ps, properties.getQueryTimeoutSeconds());
            for (int i = 0; i < boundary.size(); i++) {
                JdbcRowMapper.bindParameter(ps, i + 1, boundary.get(i), dialect);
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        } catch (SQLException e) {
            log.warn("Could not check the resume boundary of {} ({}); keeping the checkpoint",
                    table.getName(), e.getMessage());
            return true;
        }
    }

    /**
     * The watermark a chunked load that resumed from stored checkpoints must end at.
     *
     * <p>The prefix below the resume boundary was copied from the <em>earliest</em> attempt's
     * view of the source. A row there that changed while the load was interrupted was never
     * re-read, and ending at this cycle's watermark would cover it up: the next incremental
     * window starts after the change and never delivers it. The earliest attempt's watermark
     * is therefore the tail, so that whole interval is re-read next cycle (upserts absorb it).
     *
     * <p>A checked-out list that was discarded on this attempt is not passed here: its rows
     * were reloaded, so the current watermark covers them. Rows written before the column
     * existed carry no value and keep the old behavior.
     */
    private static String resumeWatermark(List<ChunkCheckpoint> checkpoints, String watermark) {
        String earliest = null;
        Instant earliestAt = null;
        for (ChunkCheckpoint checkpoint : checkpoints) {
            if (checkpoint.getWatermark() == null) {
                continue;
            }
            Instant at = checkpoint.getUpdatedAt() == null
                    ? Instant.EPOCH : checkpoint.getUpdatedAt();
            if (earliestAt == null || at.isBefore(earliestAt)) {
                earliestAt = at;
                earliest = checkpoint.getWatermark();
            }
        }
        return earliest == null ? watermark : earliest;
    }

    /** Same cursor semantics as the classic full load, computed over the chunks' totals. */
    private String fullLoadCursorTail(TableMeta table, CursorStrategy strategy,
                                      String watermark, long totalRead) {
        return strategy.getKind() == CursorStrategy.Kind.FULL_COMPARE
                ? CursorStrategy.FULL_COMPARE_ROWCOUNT_PREFIX + totalRead
                : (watermark == null ? null : applySafetyLagIfKeyed(table, watermark));
    }

    /**
     * How many workers one table's chunked load may use. Stays at 1 (fully sequential, the
     * pre-parallelism behavior) unless the operator asked for more, the context can open extra
     * connections, and the key is a single integer column whose span can be split into
     * disjoint ranges. Clamped to 8 per the capacity plan.
     */
    int resolveParallelism(FullLoadRoute route, TableMeta table, SyncContext ctx) {
        // The factory already capped the project's value against the pool; a hand-built
        // context (tests, calls that bypass the factory) falls back to the global knob.
        int configured = ctx.getFullLoadParallelism() > 0
                ? ctx.getFullLoadParallelism() : properties.getFullLoadParallelism();
        if (configured <= 1) {
            return 1;
        }
        if (ctx.getConnectionProvider() == null || ctx.getSourceConfig() == null
                || ctx.getTargetConfig() == null) {
            return 1;
        }
        // Any keyed table is splittable: an integral leading column splits arithmetically on
        // its span, and every other shape (text/UUID keys, composite keys with a text lead)
        // splits on boundaries sampled from the source's own key order. Sampling can still
        // fail on a product without window functions; the load then falls back to the
        // sequential model at runtime, which is why the gate no longer rejects it here.
        if (route == FullLoadRoute.STREAMING_FALLBACK) {
            log.info("Parallel full load needs a primary key to split;"
                    + " loading {} sequentially in chunks", table.getName());
            return 1;
        }
        return Math.min(configured, 8);
    }

    /**
     * True when the leading PK column carries an integer domain, so its span can be split.
     * For a composite key the remaining columns ride along inside each leading-column slice.
     *
     * <p>NUMERIC/DECIMAL is included regardless of the catalog precision: Oracle's default
     * {@code NUMBER} reports precision 38, yet its actual values almost always fit a long.
     * The decision that matters is made from the real MIN/MAX ({@link #readPkSpan}): a
     * fractional or out-of-long value falls back to boundary sampling instead of being
     * truncated (a truncated bound would drop rows beyond it).
     */
    private static boolean hasIntegralLeadingKey(TableMeta table) {
        return table.column(table.getPrimaryKeys().get(0)).map(c -> {
            int t = c.getJdbcType();
            return t == Types.INTEGER || t == Types.BIGINT
                    || t == Types.SMALLINT || t == Types.TINYINT
                    || t == Types.NUMERIC || t == Types.DECIMAL;
        }).orElse(false);
    }

    /**
     * Parallel variant: the key order is cut into disjoint ranges and one worker per range
     * walks its slice with the same chunk-and-checkpoint rhythm as the sequential path.
     * Ranges complete independently and out of order — correctness rests on the ranges being
     * disjoint and every write being an idempotent upsert, never on completion order.
     *
     * <p>How the cut is made depends on the key: an integral leading column is split
     * arithmetically over its {@code [MIN, MAX]} span (cheap, no extra scan), while any other
     * key shape samples boundaries from the source's ordered key set. Sampling can be
     * unsupported (a product without window functions), in which case the load keeps the
     * sequential model instead of failing.
     */
    private boolean parallelChunkedLoad(Connection sourceConn, Connection targetConn,
                                        TableMeta table, String targetTable,
                                        CursorStrategy strategy, String watermark,
                                        Object upperBound, SyncContext ctx, int chunkSize,
                                        TableSyncResult result, List<ChunkCheckpoint> saved,
                                        int parallelism, boolean insertFirst) throws SQLException {
        // Physical-range checkpoints store heap block bounds in the same columns as numeric
        // key bounds. Separate them before any key-layout resume inspects the list.
        List<ChunkCheckpoint> physicalSaved = new ArrayList<>();
        if (!saved.isEmpty()) {
            List<ChunkCheckpoint> keySaved = new ArrayList<>(saved.size());
            for (ChunkCheckpoint checkpoint : saved) {
                if (isPhysicalCheckpoint(checkpoint)) {
                    physicalSaved.add(checkpoint);
                } else {
                    keySaved.add(checkpoint);
                }
            }
            saved = keySaved;
        }
        // pg_stats correlation is read for every PostgreSQL/Kingbase primary-key shape, not
        // only text keys: a random bigint / composite leading key has the same random-heap
        // read problem when paged by keyset, and a big JSON row makes each random read worse.
        // Existing checkpoints are preserved; only a fresh large load takes this shortcut.
        if (saved.isEmpty() && shouldStreamInsteadOfKeysetFallback(table)
                && pgFamilySource(ctx)) {
            Double correlation = readPgCorrelation(sourceConn, table, ctx);
            if (isLowCorrelation(correlation)) {
                if (tidRangeScanSupported(sourceConn, table, ctx)) {
                    return parallelPhysicalLoad(sourceConn, targetConn, table, targetTable,
                            strategy, watermark, upperBound, ctx, result, parallelism,
                            insertFirst, physicalSaved);
                }
                return streamFullScanFallback(sourceConn, table, ctx,
                        "pg_stats correlation " + correlation
                                + " is low (index order does not match heap order)");
            }
        }
        List<KeyRange> ranges = null;
        String split = null;
        List<ChunkCheckpoint> usable = null;
        if (hasIntegralLeadingKey(table)) {
            discardPhysicalCheckpoints(ctx, table, physicalSaved);
            String pk = table.getPrimaryKeys().get(0);
            PkSpan span;
            try {
                span = readPkSpan(sourceConn, table, pk, strategy, upperBound, ctx);
            } catch (SQLException e) {
                // A bound read can time out on an unindexed cursor column. Sequential
                // chunking needs no pre-scan; falling back is strictly better than failing
                // the table after the scan already cost its time.
                log.warn("Could not read key bounds for {} ({}); falling back to sequential"
                        + " chunking", table.getName(), e.getMessage());
                return sequentialChunkedLoad(sourceConn, targetConn, table, targetTable,
                        strategy, watermark, upperBound, ctx, chunkSize, result, saved,
                        insertFirst);
            }
            if (span != null && span.empty()) {
                // Empty table (within the watermark bound): finalize like the sequential
                // path, preserving any prefix an interrupted attempt already copied.
                return finalizeEmptyLoad(table, strategy, watermark, ctx, result,
                        copiedRows(saved));
            }
            // A null span means the actual MIN/MAX is fractional or outside a long (for
            // example Oracle's default NUMBER(38) holds a decimal or a huge key). Sampling
            // can still split the table; truncating such a bound would drop rows past it.
            if (span != null) {
                List<KeyRange> resumed = resumeRangeLayout(saved, table, span.max());
                if (resumed != null) {
                    ranges = resumed;
                    usable = saved;
                    split = "resumed layout";
                } else {
                    List<long[]> splitRanges = splitRanges(span.min(), span.max(), parallelism);
                    if (splitRanges == null) {
                        // Key span too wide to split without overflow; sequential chunking
                        // handles any span.
                        return sequentialChunkedLoad(sourceConn, targetConn, table, targetTable,
                                strategy, watermark, upperBound, ctx, chunkSize, result, saved,
                                insertFirst);
                    }
                    ranges = new ArrayList<>(splitRanges.size());
                    for (long[] r : splitRanges) {
                        ranges.add(KeyRange.numeric(r[0], r[1]));
                    }
                    usable = validRangeCheckpoints(saved, ranges, table, ctx);
                    split = "key span [" + span.min() + ", " + span.max() + "]";
                }
            }
        }
        if (ranges == null) {
            // The recorded layout is consulted before sampling: re-sampling is an extra scan
            // and would move every boundary anyway.
            List<KeyRange> resumed = resumeRangeLayout(saved, table, null);
            if (resumed != null) {
                ranges = resumed;
                usable = saved;
                split = "resumed layout";
            } else {
                PgKeyStats pgStats = pgTextSingleKey(table, ctx)
                        ? readPgKeyStats(sourceConn, table, ctx) : null;
                boolean lowCorrelation = isLowHeapCorrelation(pgStats);
                if (lowCorrelation && shouldStreamInsteadOfKeysetFallback(table)) {
                    if (tidRangeScanSupported(sourceConn, table, ctx)) {
                        if (!saved.isEmpty()) {
                            // Invalid keyed-checkpoint leftovers would collide with the
                            // physical range (0, 0) checkpoint or mislead the next retry.
                            checkpoints.deleteByProjectIdAndTableName(ctx.projectId(),
                                    table.getName());
                            physicalSaved.clear();
                        }
                        return parallelPhysicalLoad(sourceConn, targetConn, table, targetTable,
                                strategy, watermark, upperBound, ctx, result, parallelism,
                                insertFirst, physicalSaved);
                    }
                    // streamFullScanFallback clears every checkpoint for the table.
                    return streamFullScanFallback(sourceConn, table, ctx,
                            "pg_stats correlation " + pgStats.correlation()
                                    + " is low (index order does not match heap order)");
                }
                // A stale physical checkpoint must not collide with the fresh keyed layout
                // about to be written (range 0 / chunk 0 share the unique key).
                discardPhysicalCheckpoints(ctx, table, physicalSaved);
                if (pgStats != null) {
                    List<List<Object>> cuts = histogramCuts(pgStats.bounds(), parallelism);
                    List<KeyRange> histogramRanges = rangesFromCuts(cuts);
                    if (histogramRanges.size() > 1) {
                        ranges = histogramRanges;
                        usable = validRangeCheckpoints(saved, ranges, table, ctx);
                        split = "pg_stats histogram (" + cuts.size() + " cuts)";
                    }
                }
                if (ranges == null) {
                    SampledBoundaries sampled = sampleKeyBoundariesOutcome(sourceConn, table,
                            strategy, upperBound, ctx, parallelism);
                    List<List<Object>> boundaries = sampled.boundaries();
                    if (boundaries == null) {
                        if (sampled.failed()
                                && shouldStreamInsteadOfKeysetFallback(table)
                                && !mysqlFamilySource(ctx)) {
                            return streamFullScanFallback(sourceConn, table, ctx,
                                    "sampled key boundary query failed");
                        }
                        if (sampled.failed()) {
                            log.info("Sampled split of {} unavailable; loading it sequentially in"
                                    + " chunks", table.getName());
                        }
                        return sequentialChunkedLoad(sourceConn, targetConn, table, targetTable,
                                strategy, watermark, upperBound, ctx, chunkSize, result, saved,
                                insertFirst);
                    }
                    if (boundaries.isEmpty()) {
                        return finalizeEmptyLoad(table, strategy, watermark, ctx, result,
                                copiedRows(saved));
                    }
                    ranges = sampledRanges(boundaries);
                    if (ranges.size() <= 1) {
                        // One row, or every sampled row landing in the same slice: nothing to split.
                        return sequentialChunkedLoad(sourceConn, targetConn, table, targetTable,
                                strategy, watermark, upperBound, ctx, chunkSize, result, saved,
                                insertFirst);
                    }
                    usable = validRangeCheckpoints(saved, ranges, table, ctx);
                    split = "sampled " + boundaries.size() + " key buckets";
                }
            }
        }
        discardPhysicalCheckpoints(ctx, table, physicalSaved);
        usable = validateParallelResume(sourceConn, table, strategy, ranges, usable, ctx);
        if (!usable.isEmpty()) {
            log.info("Resuming the {}-range split recorded for {} by an earlier attempt;"
                    + " {} checkpoint(s) kept", ranges.size(), table.getName(), usable.size());
        }
        long alreadyCopied = copiedRows(usable);
        // One worker per range, so the range count is the worker count: a key span narrower
        // than the split yields fewer ranges than the configured parallelism, and naming the
        // configured value would claim workers that never ran. The requested value is still
        // worth printing exactly when it differed — that is why fewer ran.
        log.info("Parallel full load of {}: {} split into {} ranges ({} workers{})",
                table.getName(), split, ranges.size(), ranges.size(),
                ranges.size() < parallelism
                        ? "; parallelism " + parallelism + " requested" : "");

        final List<ChunkCheckpoint> resumeUsable = usable;
        ExecutorService pool = Executors.newFixedThreadPool(ranges.size(), r -> {
            Thread t = new Thread(r, "full-load-" + table.getName());
            t.setDaemon(true);
            return t;
        });
        WriteStats total = new WriteStats();
        try {
            List<Future<WriteStats>> futures = new ArrayList<>(ranges.size());
            for (int i = 0; i < ranges.size(); i++) {
                final int rangeIndex = i;
                final KeyRange range = ranges.get(i);
                futures.add(pool.submit(() -> {
                    // One thread per range, named after it: the throughput line reports its
                    // thread, and a shared name made concurrent workers of one table
                    // indistinguishable exactly when one range was the one lagging.
                    Thread.currentThread().setName(
                            "full-load-" + table.getName() + "-" + (rangeIndex + 1));
                    return copyRange(table, targetTable, strategy, watermark, upperBound, ctx,
                            chunkSize, range, rangeIndex, resumePoint(resumeUsable, rangeIndex, table),
                            insertFirst);
                }));
            }
            total = awaitWorkerStats(futures, pool);
        } finally {
            pool.shutdown();
        }

        checkpoints.deleteByProjectIdAndTableName(ctx.projectId(), table.getName());
        result.rowsWritten = total.read;
        result.rowsCopied = alreadyCopied + total.read;
        result.rowsInserted += total.inserted;
        result.rowsUpdated += total.updated;
        result.rowsChangedUnclassified += total.unclassified;
        if (result.notice == null) {
            result.notice = total.notice;
        }
        // Same rewind as the sequential path: only the ranges kept from an earlier attempt
        // describe rows copied under that attempt's watermark.
        result.newCursorValue = fullLoadCursorTail(table, strategy,
                resumeWatermark(usable, watermark), alreadyCopied + total.read);
        return true;
    }

    /**
     * Waits for every range worker and aggregates its stats.
     *
     * <p>An interrupt on the coordinating thread is a <em>stop request</em> (the CDC
     * consumer manager interrupts the thread it is stopping). It must reach the workers:
     * returning while they keep writing leaves the target changing after the cycle ended,
     * and the lease may already have been released. Workers are therefore interrupted and
     * given a bounded join, and the stop is rethrown as {@link StopRequestedException} with
     * the interrupt flag left set — the same contract the sequential load uses, so callers
     * can tell a legitimate stop from a failure.
     */
    private WriteStats awaitWorkerStats(List<Future<WriteStats>> futures, ExecutorService pool)
            throws SQLException {
        WriteStats total = new WriteStats();
        LockLostException leaseLost = null;
        SQLException failure = null;
        StopRequestedException stopped = null;
        PoolContentionException deferred = null;
        for (Future<WriteStats> future : futures) {
            try {
                WriteStats w = future.get();
                total.read += w.read;
                total.inserted += w.inserted;
                total.updated += w.updated;
                total.unclassified += w.unclassified;
                if (total.notice == null) {
                    total.notice = w.notice;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                if (stopped == null) {
                    stopped = new StopRequestedException(
                            "Parallel full load interrupted: stop requested");
                }
                // Every remaining get() would throw immediately on the set flag, and the
                // workers have not been told anything yet — stop them below.
                break;
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof LockLostException) {
                    if (leaseLost == null) {
                        leaseLost = (LockLostException) cause;
                    }
                } else if (cause instanceof StopRequestedException) {
                    if (stopped == null) {
                        stopped = (StopRequestedException) cause;
                    }
                } else if (cause instanceof PoolContentionException) {
                    // A worker that could not get a seat defers the whole run; folding it
                    // into a SQLException would mark this table failed instead.
                    if (deferred == null) {
                        deferred = (PoolContentionException) cause;
                    }
                } else if (failure == null) {
                    failure = cause instanceof SQLException ? (SQLException) cause
                            : new SQLException("Parallel full load failed: "
                                    + cause.getMessage(), cause);
                }
                // A terminal range failure means the load is over: stop the sibling workers
                // now instead of finishing every remaining chunk before surfacing it.
                stopWorkers(pool);
                break;
            }
        }
        if (stopped != null) {
            stopWorkers(pool);
            throw stopped;
        }
        if (leaseLost != null) {
            // Checkpoints stay: every committed chunk survives, and whoever holds the
            // lock next resumes instead of reloading the whole table.
            throw leaseLost;
        }
        if (failure != null) {
            // Same contract as a failed sequential load: checkpoints stay, the cursor is
            // not advanced, and the next cycle resumes where the ranges left off. A real
            // failure outranks a sibling's deferral: it must be reported, not queued.
            throw failure;
        }
        if (deferred != null) {
            // Every range whose worker could get a seat finished; the ones that could not
            // defer the whole cycle (no failure row, retried on the next fire). Finished
            // checkpoints stay and are skipped by the retry.
            throw deferred;
        }
        return total;
    }

    /** Interrupts running range workers and waits a bounded time for them to unwind. */
    static void stopWorkers(ExecutorService pool) {
        List<Runnable> dropped = pool.shutdownNow();
        // The stop is delivered by interrupting this thread, so the flag is already set and
        // awaitTermination would throw on entry — skipping the join exactly when it matters
        // and letting workers keep committing after the load returned. Wait with the flag
        // cleared, then restore it so callers still see the stop.
        boolean interrupted = Thread.interrupted();
        boolean terminated = false;
        try {
            terminated = pool.awaitTermination(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            interrupted = true;
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        if (!terminated) {
            log.warn("Parallel full-load workers did not stop within 30s of a stop request;"
                    + " they abort at their next chunk boundary");
        }
        if (!dropped.isEmpty()) {
            log.debug("Dropped {} queued range task(s) on stop", dropped.size());
        }
    }

    /** One parallel worker: walks its own {@code (lower, upper]} key slice, per-chunk checkpoints. */
    private WriteStats copyRange(TableMeta table, String targetTable, CursorStrategy strategy,
                                 String watermark, Object upperBound, SyncContext ctx,
                                 int chunkSize, KeyRange range, int rangeIndex, RangeResume resume,
                                 boolean insertFirst) throws SQLException {
        WriteStats totals = new WriteStats();
        if (resume.done) {
            return totals;
        }
        // Page by the whole key, never the leading column alone: rows that share a leading
        // value would otherwise be cut across chunks and the "leading > last" resume would
        // skip the rest of that value's rows. The range bounds stay on the leading column.
        List<String> pkColumns = table.getPrimaryKeys();
        List<String> pkTypeNames = pkTypeNames(table, pkColumns);
        // A resumed chunk continues after a full key tuple; a fresh range starts at its own
        // lower edge, which may be a single leading-column value (numeric split) or null
        // (the sampled split's first range is unbounded below).
        List<Object> lastPk = resume.boundary != null ? resume.boundary : range.lower;
        int chunkIndex = resume.nextChunkIndex;
        while (true) {
            // Same stop contract as the sequential path: a chunk boundary is a safe abort
            // point (the previous chunk is committed and checkpointed), and the interrupt
            // flag is left set so the caller can tell a stop from a failure.
            if (Thread.currentThread().isInterrupted()) {
                throw new StopRequestedException("Full load of " + table.getName()
                        + " range " + rangeIndex + " aborted at chunk " + chunkIndex
                        + ": stop requested (thread interrupted)");
            }
            int pageSize = chunkIndex == 0
                    ? Math.min(chunkSize, FIRST_PAGE_ROWS) : chunkSize;
            List<Object> params = new ArrayList<>();
            String pageSql = KeysetChunker.pageSql(ctx.getSourceDialect(), ctx.getSourceSchema(),
                    table.getName(), pkColumns, lastPk, range.upper, strategy, upperBound,
                    pageSize, params, pkTypeNames);
            // Borrow per chunk, not per range: a worker never holds pooled connections while
            // queued, so parallelism above the pool size degrades to waiting in line. The
            // helper retries a broken connection on a fresh pair before failing the range.
            ChunkCopy copy = copyFullLoadChunk(null, null, pageSql, params, table, targetTable,
                    ctx, pkColumns, insertFirst, null, new PageKeyScope(lastPk, range.upper));
            WriteStats stats = copy.stats();
            if (stats.read == 0) {
                break;
            }
            totals.read += stats.read;
            totals.inserted += stats.inserted;
            totals.updated += stats.updated;
            totals.unclassified += stats.unclassified;
            ChunkCheckpoint checkpoint = new ChunkCheckpoint(ctx.projectId(), table.getName(),
                    rangeIndex, chunkIndex++, KeysetChunker.encodePk(copy.sink().values),
                    (int) Math.min(stats.read, Integer.MAX_VALUE),
                    ChunkCheckpoint.STATUS_CHUNK, range.lowerLong(), range.upperLong(),
                    range.lowerKeyJson(), range.upperKeyJson());
            checkpoint.setWatermark(watermark);
            checkpoints.save(checkpoint);
            FullLoadActivity.recordRangeRows(ctx.projectId(), table.getName(), rangeIndex,
                    totals.read);
            lastPk = copy.sink().values;
            if (stats.read < pageSize) {
                break;
            }
            ctx.requireLease();
        }
        // Marks the slice complete: a resumed load skips this range without reading it again.
        ChunkCheckpoint done = new ChunkCheckpoint(ctx.projectId(), table.getName(), rangeIndex,
                chunkIndex, null, 0, ChunkCheckpoint.STATUS_RANGE_DONE, range.lowerLong(),
                range.upperLong(), range.lowerKeyJson(), range.upperKeyJson());
        done.setWatermark(watermark);
        checkpoints.save(done);
        return totals;
    }

    /** Finalizes a full load whose source set turned out to be empty. */
    private boolean finalizeEmptyLoad(TableMeta table, CursorStrategy strategy, String watermark,
                                      SyncContext ctx, TableSyncResult result,
                                      long alreadyCopied) {
        checkpoints.deleteByProjectIdAndTableName(ctx.projectId(), table.getName());
        result.rowsWritten = 0;
        result.rowsCopied = alreadyCopied;
        result.newCursorValue = fullLoadCursorTail(table, strategy, watermark, alreadyCopied);
        return true;
    }

    /** Boundaries from sampling; {@code failed} distinguishes a failed query from no support. */
    private record SampledBoundaries(List<List<Object>> boundaries, boolean failed) {
    }

    /**
     * One key per roughly equal bucket of the source's ordered, watermark-bounded key set.
     *
     * @return the first key of every bucket in key order; an empty list when the set is
     *         empty; {@code null} when the product rejected the sampling query (no window
     *         functions, as on MySQL 5.7). The caller falls back to the sequential model on
     *         null rather than failing the load.
     */
    List<List<Object>> sampleKeyBoundaries(Connection sourceConn, TableMeta table,
                                                   CursorStrategy strategy, Object upperBound,
                                                   SyncContext ctx, int parallelism)
            throws SQLException {
        return sampleKeyBoundariesOutcome(sourceConn, table, strategy, upperBound, ctx,
                parallelism).boundaries();
    }

    private SampledBoundaries sampleKeyBoundariesOutcome(Connection sourceConn, TableMeta table,
                                                         CursorStrategy strategy,
                                                         Object upperBound, SyncContext ctx,
                                                         int parallelism) throws SQLException {
        if (ctx.getSourceDialect() != null
                && !ctx.getSourceDialect().supportsWindowFunctions()) {
            // Asking would fail every table, every run: the server rejects the statement's
            // grammar, not its arguments. One line per project says why the full load is
            // sequential; the alternative was an INFO per table on every full load.
            if (windowFunctionNotices.add(ctx.projectId())) {
                log.info("Source product {} does not support window functions (MySQL 5.7 /"
                        + " MariaDB before 10.2); its tables load sequentially in chunks and"
                        + " content sampling is skipped", ctx.getSourceType());
            }
            return new SampledBoundaries(null, false);
        }
        try {
            // One bucket per worker: NTILE returns exactly one boundary row per bucket, and
            // sampledRanges turns m boundaries into m ranges, so parallelism + 1 buckets would
            // run one worker more than the operator asked for — and one more than the
            // connection pool reserved for it.
            return new SampledBoundaries(
                    sampleKeys(sourceConn, table, strategy, upperBound, ctx, parallelism), false);
        } catch (SQLException e) {
            log.info("Source cannot split {} on sampled key boundaries ({});"
                    + " parallel split unavailable", table.getName(), e.getMessage());
            return new SampledBoundaries(null, true);
        }
    }

    /**
     * A large table whose key order does not match heap order (random text/UUID/bigint or a
     * composite key with a random leading column) should stream once instead of walking the
     * key page by page. Every keyset page then becomes a set of random heap reads; a big
     * JSON/LOB row amplifies that cost. An empty target keeps the COPY fast path; a non-empty
     * target uses idempotent upserts, which still avoids the random reads and safely absorbs
     * a retried or resumed attempt. Mid-table resume is lost for the non-PG stream fallback.
     */
    private boolean shouldStreamInsteadOfKeysetFallback(TableMeta table) {
        if (table == null || !table.hasPrimaryKey()) {
            return false;
        }
        Long estimated = table.getApproximateRowCount();
        // Unknown estimates take the same fallback: the table already passed the small-table
        // fast-path gate, and a random key cannot be paged cheaply without a split.
        return estimated == null || estimated >= SAMPLED_SPLIT_STREAM_FALLBACK_ROWS;
    }

    private record PgKeyStats(List<String> bounds, Double correlation) {
    }

    private static boolean isLowHeapCorrelation(PgKeyStats pgStats) {
        return pgStats != null && isLowCorrelation(pgStats.correlation());
    }

    private static boolean isLowCorrelation(Double correlation) {
        return correlation != null && Math.abs(correlation) < PG_LOW_HEAP_CORRELATION;
    }

    private static boolean pgFamilySource(SyncContext ctx) {
        if (ctx == null) {
            return false;
        }
        DatabaseType type = ctx.effectiveSourceType();
        // Every PostgreSQL-family preset shares the heap + separate primary-key index layout
        // where a random/heap-uncorrelated key turns keyset pages into random heap reads.
        // pg_stats is a standard PostgreSQL catalog: a fork that does not expose correlation
        // makes readPgCorrelation return null (best-effort), leaving its routing unchanged.
        return type != null && type.getFamily() == DatabaseType.DialectFamily.POSTGRES;
    }

    /**
     * MySQL-family sources store rows clustered by the primary key (InnoDB), so keyset pages
     * with ORDER BY pk walk the table in physical order. Falling back to one unbounded stream
     * when boundary sampling fails therefore buys no IO locality while losing chunk
     * checkpoints, resume, and live progress; sequential chunking is strictly better there.
     */
    private static boolean mysqlFamilySource(SyncContext ctx) {
        return ctx != null
                && ctx.resolveSourceFamily() == DatabaseType.DialectFamily.MYSQL;
    }

    /**
     * Reads only pg_stats.correlation for the leading primary-key column. Works for any key
     * type (bigint, text, composite leading column) and costs one tiny catalog read; returns
     * null when statistics are unavailable.
     */
    private Double readPgCorrelation(Connection sourceConn, TableMeta table, SyncContext ctx) {
        if (sourceConn == null || table == null || !table.hasPrimaryKey() || ctx == null) {
            return null;
        }
        String schema = ctx.getSourceSchema();
        String pk = table.getPrimaryKeys().get(0);
        StringBuilder where = new StringBuilder(
                "SELECT correlation FROM pg_stats WHERE tablename = ? AND attname = ?");
        if (schema != null && !schema.isBlank()) {
            where.append(" AND schemaname = ?");
        } else {
            where.append(" AND schemaname = current_schema()");
        }
        // Prefer the table's own stats row (inherited=false); a partitioned parent may only
        // carry the inherited aggregate row, which previously made this probe return null
        // and silently skipped the low-correlation sequential fallback for partitioned tables.
        where.append(" ORDER BY inherited ASC, correlation DESC LIMIT 1");
        try (PreparedStatement ps = sourceConn.prepareStatement(where.toString())) {
            JdbcUtil.applyQueryTimeout(ps, sampledSplitTimeoutSeconds());
            bindPgStatsParams(ps, table, pk, schema);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    double value = rs.getDouble(1);
                    if (!rs.wasNull()) {
                        return value;
                    }
                }
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not read pg_stats correlation for {}.{}: {}",
                    table.getName(), pk, e.toString());
        }
        return null;
    }

    /** Whether a PostgreSQL/Kingbase primary key is a single text/varchar column. */
    private boolean pgTextSingleKey(TableMeta table, SyncContext ctx) {
        if (table == null || ctx == null || table.getPrimaryKeys().size() != 1) {
            return false;
        }
        DatabaseType type = ctx.effectiveSourceType();
        if (type != DatabaseType.POSTGRESQL && type != DatabaseType.KINGBASE) {
            return false;
        }
        return table.column(table.getPrimaryKeys().get(0))
                .map(column -> isTextBindType(column.getJdbcType())).orElse(false);
    }

    /**
     * Reads pg_stats histogram bounds and heap correlation for a text primary key. Both are
     * cheap catalog reads compared with NTILE over the whole table; PostgreSQL and KingbaseES
     * expose them (verified on both). Returns null when statistics are unavailable.
     */
    private PgKeyStats readPgKeyStats(Connection sourceConn, TableMeta table, SyncContext ctx) {
        String schema = ctx.getSourceSchema();
        String pk = table.getPrimaryKeys().get(0);
        StringBuilder where = new StringBuilder(
                " FROM pg_stats WHERE tablename = ? AND attname = ? AND NOT inherited");
        if (schema != null && !schema.isBlank()) {
            where.append(" AND schemaname = ?");
        } else {
            where.append(" AND schemaname = current_schema()");
        }
        List<String> bounds = new ArrayList<>();
        Double correlation = null;
        try {
            try (PreparedStatement ps = sourceConn.prepareStatement(
                    "SELECT unnest(histogram_bounds::text::text[]) AS boundary, correlation"
                            + where)) {
                JdbcUtil.applyQueryTimeout(ps, sampledSplitTimeoutSeconds());
                bindPgStatsParams(ps, table, pk, schema);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String boundary = rs.getString(1);
                        if (boundary != null) {
                            bounds.add(boundary);
                        }
                        double value = rs.getDouble(2);
                        if (!rs.wasNull()) {
                            correlation = value;
                        }
                    }
                }
            }
            if (bounds.isEmpty()) {
                try (PreparedStatement ps = sourceConn.prepareStatement(
                        "SELECT correlation" + where)) {
                    JdbcUtil.applyQueryTimeout(ps, sampledSplitTimeoutSeconds());
                    bindPgStatsParams(ps, table, pk, schema);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) {
                            double value = rs.getDouble(1);
                            if (!rs.wasNull()) {
                                correlation = value;
                            }
                        }
                    }
                }
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not read pg_stats for {}.{}: {}", table.getName(), pk, e.toString());
            return null;
        }
        return bounds.isEmpty() && correlation == null
                ? null : new PgKeyStats(bounds, correlation);
    }

    private static void bindPgStatsParams(PreparedStatement ps, TableMeta table, String pk,
                                          String schema) throws SQLException {
        ps.setString(1, table.getName());
        ps.setString(2, pk);
        if (schema != null && !schema.isBlank()) {
            ps.setString(3, schema);
        }
    }

    /**
     * Selects evenly spaced interior pg_stats histogram boundaries as cut points. Bounds are
     * sorted column values from the server's own ANALYZE sample; using them avoids a second
     * full ordered scan (NTILE) over an already huge table. Returns an empty list when there
     * are too few bounds to split safely.
     */
    static List<List<Object>> histogramCuts(List<String> bounds, int parallelism) {
        if (bounds == null || bounds.size() < 3 || parallelism < 2) {
            return List.of();
        }
        int size = bounds.size();
        List<List<Object>> cuts = new ArrayList<>();
        for (int i = 1; i < parallelism; i++) {
            int index = (int) Math.round((double) i * (size - 1) / parallelism);
            index = Math.max(1, Math.min(size - 2, index));
            String value = bounds.get(index);
            if (value == null) {
                continue;
            }
            if (!cuts.isEmpty() && value.equals(cuts.get(cuts.size() - 1).get(0))) {
                continue;
            }
            cuts.add(List.of(value));
        }
        return cuts;
    }

    private static List<KeyRange> rangesFromCuts(List<List<Object>> cuts) {
        if (cuts == null || cuts.isEmpty()) {
            return List.of();
        }
        List<KeyRange> ranges = new ArrayList<>(cuts.size() + 1);
        ranges.add(KeyRange.sampled(null, cuts.get(0)));
        for (int i = 1; i < cuts.size(); i++) {
            ranges.add(KeyRange.sampled(cuts.get(i - 1), cuts.get(i)));
        }
        ranges.add(KeyRange.sampled(cuts.get(cuts.size() - 1), null));
        return ranges;
    }

    /**
     * Falls back to one sequential scan. Returning false makes doFullLoad take its classic
     * single-stream path, which has no ORDER BY (so the database chooses a sequential scan)
     * and still uses COPY/BulkCopy/LOAD DATA when the target is empty, or idempotent upserts
     * when the target already holds rows. A retried non-empty load thus replays safely; only
     * the physical TID-range path checkpoints per block range.
     */
    private boolean streamFullScanFallback(Connection sourceConn, TableMeta table,
                                           SyncContext ctx, String reason) {
        if (Thread.currentThread().isInterrupted()) {
            throw new StopRequestedException("Full load of " + table.getName()
                    + " stopped while choosing a parallel split");
        }
        log.warn("Parallel split of {} unavailable ({}); loading it with one sequential scan"
                        + " instead of random-order keyset chunks ({} estimated rows)",
                table.getName(), reason, table.getApproximateRowCount());
        rollbackQuietly(sourceConn);
        if (checkpoints != null) {
            checkpoints.deleteByProjectIdAndTableName(ctx.projectId(), table.getName());
        }
        return false;
    }

    /** True when the connected PostgreSQL-family server plans ctid ranges as Tid Range Scan. */
    private boolean tidRangeScanSupported(Connection sourceConn, TableMeta table,
                                          SyncContext ctx) {
        if (sourceConn == null || ctx.getSourceDialect() == null) {
            return false;
        }
        String qualified = ctx.getSourceDialect().qualify(ctx.getSourceSchema(),
                table.getName());
        String sql = "EXPLAIN (COSTS OFF) SELECT 1 FROM " + qualified
                + " WHERE ctid >= '(0,0)'::tid AND ctid < '(1,0)'::tid";
        try (Statement st = sourceConn.createStatement()) {
            JdbcUtil.applyQueryTimeout(st, METADATA_PROBE_TIMEOUT_SECONDS);
            try (ResultSet rs = st.executeQuery(sql)) {
                while (rs.next()) {
                    String line = rs.getString(1);
                    if (line != null && line.contains("Tid Range Scan")) {
                        return true;
                    }
                }
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not probe TID range scan for {}: {}", table.getName(), e.toString());
        }
        return false;
    }

    private long physicalBlockCount(Connection sourceConn, TableMeta table, SyncContext ctx)
            throws SQLException {
        String qualified = ctx.getSourceDialect().qualify(ctx.getSourceSchema(),
                table.getName());
        try (PreparedStatement ps = sourceConn.prepareStatement(
                "SELECT pg_relation_size(to_regclass(?)) / current_setting('block_size')"
                        + "::bigint")) {
            JdbcUtil.applyQueryTimeout(ps, METADATA_PROBE_TIMEOUT_SECONDS);
            ps.setString(1, qualified);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    /**
     * Relation generation token for physical checkpoints. The relfilenode changes on every
     * table rewrite (TRUNCATE, VACUUM FULL, CLUSTER, pg_repack, ALTER ... SET TABLESPACE), so a
     * resume cannot mistake a different heap with the same block count for the one whose block
     * ranges were already copied. Best-effort: a product without the function keeps the old
     * marker and simply validates block bounds as before.
     */
    private long physicalFilenode(Connection sourceConn, TableMeta table, SyncContext ctx) {
        String qualified = ctx.getSourceDialect().qualify(ctx.getSourceSchema(),
                table.getName());
        try (PreparedStatement ps = sourceConn.prepareStatement(
                "SELECT pg_relation_filenode(to_regclass(?))::bigint")) {
            JdbcUtil.applyQueryTimeout(ps, METADATA_PROBE_TIMEOUT_SECONDS);
            ps.setString(1, qualified);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    long value = rs.getLong(1);
                    return rs.wasNull() ? 0L : value;
                }
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not read the relation filenode of {}: {}",
                    table.getName(), e.toString());
        }
        return 0L;
    }

    /**
     * Physical range predicates target the parent relation's OWN heap blocks. A classic
     * inheritance parent with children also exposes child rows through {@code SELECT * FROM
     * parent}, whose ctid values live in the child relations and fall outside those blocks;
     * fall back to the single stream rather than silently dropping them. Declarative
     * partitioned parents report zero own blocks and already take that fallback.
     */
    private boolean physicalHasInheritanceChildren(Connection sourceConn, TableMeta table,
                                                   SyncContext ctx) {
        String qualified = ctx.getSourceDialect().qualify(ctx.getSourceSchema(),
                table.getName());
        try (PreparedStatement ps = sourceConn.prepareStatement(
                "SELECT EXISTS (SELECT 1 FROM pg_inherits WHERE inhparent = to_regclass(?))")) {
            JdbcUtil.applyQueryTimeout(ps, METADATA_PROBE_TIMEOUT_SECONDS);
            ps.setString(1, qualified);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not probe inheritance children of {}: {}",
                    table.getName(), e.toString());
            return false;
        }
    }

    private static String physicalCheckpointMarker(long filenode) {
        return PHYSICAL_CHECKPOINT_MARKER + ":" + (filenode > 0 ? filenode : "unknown");
    }

    /** Whether a checkpoint is a completed physical-range marker rather than a key range. */
    static boolean isPhysicalCheckpoint(ChunkCheckpoint checkpoint) {
        return checkpoint != null
                && ChunkCheckpoint.STATUS_RANGE_DONE.equals(checkpoint.getStatus())
                && checkpoint.getLastPkJson() != null
                && checkpoint.getLastPkJson().startsWith(PHYSICAL_CHECKPOINT_MARKER);
    }

    private void discardPhysicalCheckpoints(SyncContext ctx, TableMeta table,
                                            List<ChunkCheckpoint> physicalSaved) {
        if (checkpoints != null && physicalSaved != null && !physicalSaved.isEmpty()) {
            checkpoints.deleteByProjectIdAndTableName(ctx.projectId(), table.getName());
            physicalSaved.clear();
        }
    }

    /** Disjoint heap-block ranges [start, end) for physical parallel workers. */
    static List<long[]> physicalBlockRanges(long blocks, int parallelism) {
        if (blocks <= 0) {
            return List.of();
        }
        int workers = (int) Math.max(1L, Math.min(Math.min(parallelism, 8),
                Math.min(blocks, Integer.MAX_VALUE)));
        long per = (blocks + workers - 1) / workers;
        List<long[]> ranges = new ArrayList<>(workers);
        for (long start = 0; start < blocks; start += per) {
            ranges.add(new long[]{start, Math.min(blocks, start + per)});
        }
        return ranges;
    }

    private static String physicalRangeSql(SyncContext ctx, TableMeta table, long start, long end,
                                           CursorStrategy strategy, Object upperBound,
                                           List<Object> paramsOut) {
        SqlDialect dialect = ctx.getSourceDialect();
        StringBuilder sql = new StringBuilder("SELECT * FROM ")
                .append(dialect.qualify(ctx.getSourceSchema(), table.getName()))
                .append(" WHERE ctid >= '(").append(start).append(",0)'::tid")
                .append(" AND ctid < '(").append(end).append(",0)'::tid");
        if (upperBound != null && strategy != null && strategy.getColumn() != null) {
            String cursor = KeysetChunker.sqlRef(dialect, strategy);
            sql.append(" AND (").append(cursor).append(" <= ")
                    .append(dialect.comparisonPlaceholder(strategy.getJdbcType(), upperBound));
            if (!strategy.isPseudoColumn()) {
                sql.append(" OR ").append(cursor).append(" IS NULL");
            }
            sql.append(')');
            paramsOut.add(upperBound);
        }
        return sql.toString();
    }

    /**
     * Parallel physical scan for PostgreSQL-family servers with TID range scans. Unlike a
     * keyset split, every worker reads contiguous heap blocks (no random index+heap reads) and
     * every row is still delivered exactly once. Each completed block range is checkpointed;
     * a restarted load skips those ranges and replays any partially committed range through
     * idempotent upserts, so resume never loses or duplicates rows. A changed heap layout
     * invalidates the recorded block bounds and reloads the table from scratch.
     */
    private record PhysicalWork(int index, long start, long end) {
    }

    private boolean parallelPhysicalLoad(Connection sourceConn, Connection targetConn,
                                         TableMeta table, String targetTable,
                                         CursorStrategy strategy, String watermark,
                                         Object upperBound, SyncContext ctx,
                                         TableSyncResult result, int parallelism,
                                         boolean insertFirst, List<ChunkCheckpoint> saved)
            throws SQLException {
        long blocks = physicalBlockCount(sourceConn, table, ctx);
        if (blocks <= 0) {
            // Partitioned parents and some proxy views report zero heap size while still
            // returning rows through SELECT *; never treat that as an empty table.
            return streamFullScanFallback(sourceConn, table, ctx,
                    "relation reports no physical heap blocks to split");
        }
        if (physicalBlockRanges(blocks, parallelism).isEmpty()) {
            return streamFullScanFallback(sourceConn, table, ctx,
                    "relation has no physical blocks to split");
        }
        if (physicalHasInheritanceChildren(sourceConn, table, ctx)) {
            return streamFullScanFallback(sourceConn, table, ctx,
                    "the relation has inheritance children whose heap blocks are not part of"
                            + " the parent's block range");
        }
        final long filenode = physicalFilenode(sourceConn, table, ctx);
        if (filenode <= 0 && saved != null && !saved.isEmpty()) {
            // "unknown" cannot detect a TRUNCATE/rewrite between attempts; trusting the
            // recorded block ranges could skip every row now occupying those blocks.
            log.info("Discarding physical-range checkpoints for {}: relation filenode is"
                    + " unavailable, so the heap layout cannot be verified", table.getName());
            discardPhysicalCheckpoints(ctx, table, saved);
            saved = List.of();
        }
        final String marker = physicalCheckpointMarker(filenode);

        // Completed checkpoints are immutable absolute intervals, not indexes into a freshly
        // recomputed equal split. A table that keeps receiving rows grows between attempts;
        // recomputing [0, blocks) into parallelism equal ranges moved every boundary after a
        // single appended block and invalidated all completed work. Keep the recorded
        // intervals, append the newly grown tail (and any gap), and only reject a rewritten
        // relation or an overlapping/out-of-bounds interval.
        Map<Integer, ChunkCheckpoint> done = new java.util.LinkedHashMap<>();
        List<long[]> completed = new ArrayList<>();
        if (saved != null && !saved.isEmpty()) {
            boolean validLayout = true;
            java.util.Set<Integer> seenIndexes = new java.util.HashSet<>();
            for (ChunkCheckpoint checkpoint : saved) {
                Integer index = checkpoint.getRangeIndex();
                if (index == null || index < 0 || !seenIndexes.add(index)
                        || !marker.equals(checkpoint.getLastPkJson())
                        || checkpoint.getRangeLower() == null
                        || checkpoint.getRangeUpper() == null
                        || checkpoint.getRangeLower() < 0
                        || checkpoint.getRangeUpper() <= checkpoint.getRangeLower()
                        || checkpoint.getRangeLower() >= blocks) {
                    validLayout = false;
                    break;
                }
                long upper = Math.min(checkpoint.getRangeUpper(), blocks);
                if (upper <= checkpoint.getRangeLower()) {
                    validLayout = false;
                    break;
                }
                completed.add(new long[]{checkpoint.getRangeLower(), upper});
            }
            if (validLayout) {
                completed.sort(java.util.Comparator.comparingLong(range -> range[0]));
                long previousEnd = 0L;
                for (long[] range : completed) {
                    if (range[0] < previousEnd) {
                        validLayout = false;
                        break;
                    }
                    previousEnd = range[1];
                }
            }
            if (!validLayout) {
                log.info("Discarding physical-range checkpoints for {}: the heap layout or"
                        + " relation generation changed; reloading from the start",
                        table.getName());
                discardPhysicalCheckpoints(ctx, table, saved);
                completed.clear();
            } else {
                for (ChunkCheckpoint checkpoint : saved) {
                    done.put(checkpoint.getRangeIndex(), checkpoint);
                }
            }
        }

        long alreadyCopied = 0;
        for (ChunkCheckpoint checkpoint : done.values()) {
            alreadyCopied += checkpoint.getRowsCopied() == null
                    ? 0L : checkpoint.getRowsCopied();
        }
        List<long[]> gaps = new ArrayList<>();
        long cursor = 0L;
        long coveredBlocks = 0L;
        for (long[] range : completed) {
            coveredBlocks += range[1] - range[0];
            if (range[0] > cursor) {
                gaps.add(new long[]{cursor, range[0]});
            }
            cursor = Math.max(cursor, range[1]);
        }
        if (cursor < blocks) {
            gaps.add(new long[]{cursor, blocks});
        }
        long pendingBlocks = Math.max(0L, blocks - coveredBlocks);
        List<PhysicalWork> pending = new ArrayList<>();
        if (pendingBlocks > 0) {
            int workers = (int) Math.max(1L, Math.min(
                    Math.min(parallelism, 8), Math.min(pendingBlocks, Integer.MAX_VALUE)));
            long per = (pendingBlocks + workers - 1) / workers;
            int nextIndex = done.keySet().stream()
                    .mapToInt(Integer::intValue).max().orElse(-1) + 1;
            for (long[] gap : gaps) {
                for (long start = gap[0]; start < gap[1]; start += per) {
                    long end = Math.min(gap[1], start + per);
                    pending.add(new PhysicalWork(nextIndex++, start, end));
                }
            }
        }
        log.info("Parallel physical full load of {}: {} heap block(s) split into {} ranges"
                        + " ({} pending, {} resumed)",
                table.getName(), blocks, done.size() + pending.size(),
                pending.size(), done.size());
        WriteStats total = new WriteStats();
        if (!pending.isEmpty()) {
            SourceSnapshot snapshot = beginSourceSnapshot(sourceConn, ctx);
            if (snapshot == null) {
                return streamFullScanFallback(sourceConn, table, ctx,
                        "could not establish a repeatable-read source snapshot for physical"
                                + " range workers");
            }
            ExecutorService pool = Executors.newFixedThreadPool(pending.size(), r -> {
                Thread t = new Thread(r, "full-load-" + table.getName());
                t.setDaemon(true);
                return t;
            });
            try {
                List<Future<WriteStats>> futures = new ArrayList<>(pending.size());
                for (PhysicalWork work : pending) {
                    futures.add(pool.submit(() -> {
                        Thread.currentThread().setName(
                                "full-load-" + table.getName() + "-" + (work.index() + 1));
                        List<Object> params = new ArrayList<>();
                        String sql = physicalRangeSql(ctx, table, work.start(), work.end(),
                                strategy, upperBound, params);
                        WriteStats stats = copyFullLoadChunk(null, null, sql, params, table,
                                targetTable, ctx, table.getPrimaryKeys(), insertFirst,
                                snapshot.id()).stats();
                        ChunkCheckpoint checkpoint = new ChunkCheckpoint(ctx.projectId(),
                                table.getName(), work.index(), 0, marker,
                                (int) Math.min(stats.read, Integer.MAX_VALUE),
                                ChunkCheckpoint.STATUS_RANGE_DONE, work.start(), work.end());
                        checkpoint.setWatermark(watermark);
                        checkpoints.save(checkpoint);
                        FullLoadActivity.recordRangeRows(ctx.projectId(), table.getName(),
                                work.index(), stats.read);
                        return stats;
                    }));
                }
                total = awaitWorkerStats(futures, pool);
            } finally {
                pool.shutdown();
                snapshot.close();
            }
        }
        checkpoints.deleteByProjectIdAndTableName(ctx.projectId(), table.getName());
        result.rowsWritten = total.read;
        result.rowsCopied = alreadyCopied + total.read;
        result.rowsInserted += total.inserted;
        result.rowsUpdated += total.updated;
        result.rowsChangedUnclassified += total.unclassified;
        if (result.notice == null) {
            result.notice = total.notice;
        }
        result.newCursorValue = fullLoadCursorTail(table, strategy,
                resumeWatermark(new ArrayList<>(done.values()), watermark),
                alreadyCopied + total.read);
        return true;
    }

    /**
     * The sampling query itself, without the full-load fallback: the first key of every
     * bucket, in key order. Shared by the chunked full load (where a product that rejects
     * window functions must fall back to sequential ranges) and the content audit (where the
     * same rejection just skips this table's audit this cycle).
     */
    List<List<Object>> sampleKeys(Connection sourceConn, TableMeta table,
                                  CursorStrategy strategy, Object upperBound,
                                  SyncContext ctx, int buckets) throws SQLException {
        List<String> pkColumns = table.getPrimaryKeys();
        List<Object> params = new ArrayList<>();
        String sql = KeysetChunker.sampledBoundarySql(ctx.getSourceDialect(),
                ctx.getSourceSchema(), table.getName(), pkColumns, strategy, upperBound,
                buckets, params);
        List<List<Object>> boundaries = new ArrayList<>();
        if (ctx.effectiveSourceType() == DatabaseType.IOTDB) {
            try (IotdbReadQuery query = IotdbReadQuery.execute(sourceConn, sql, params,
                    sampledSplitTimeoutSeconds());
                 ResultSet rs = query.resultSet()) {
                ResultSetMetaData md = rs.getMetaData();
                while (rs.next()) {
                    List<Object> key = new ArrayList<>(pkColumns.size());
                    for (int i = 1; i <= pkColumns.size(); i++) {
                        key.add(JdbcRowMapper.readValue(rs, i, md.getColumnType(i),
                                md.getColumnTypeName(i), ctx.effectiveSourceType()));
                    }
                    boundaries.add(key);
                }
            }
            return boundaries;
        }
        try (PreparedStatement st = sourceConn.prepareStatement(sql)) {
            JdbcUtil.applyQueryTimeout(st, sampledSplitTimeoutSeconds());
            for (int i = 0; i < params.size(); i++) {
                JdbcRowMapper.bindParameter(st, i + 1, params.get(i), ctx.getSourceDialect());
            }
            try (ResultSet rs = st.executeQuery()) {
                ResultSetMetaData md = rs.getMetaData();
                while (rs.next()) {
                    List<Object> key = new ArrayList<>(pkColumns.size());
                    for (int i = 1; i <= pkColumns.size(); i++) {
                        // Same normalization as PkCursor: a vendor-private temporal object
                        // (oracle.sql.TIMESTAMP / microsoft.sql.DateTimeOffset) cannot be
                        // serialized into a keyset boundary, so read through the JDBC type.
                        key.add(JdbcRowMapper.readValue(rs, i, md.getColumnType(i),
                                md.getColumnTypeName(i), ctx.effectiveSourceType()));
                    }
                    boundaries.add(key);
                }
            }
        }
        return boundaries;
    }

    /**
     * Boundary sampling sorts the whole key set; cap its wait so an unsplittable random key
     * falls back quickly instead of burning a long query timeout on every retry.
     */
    private int sampledSplitTimeoutSeconds() {
        int configured = properties.getQueryTimeoutSeconds();
        return configured > 0
                ? Math.min(configured, SAMPLED_SPLIT_TIMEOUT_SECONDS)
                : SAMPLED_SPLIT_TIMEOUT_SECONDS;
    }

    /**
     * Turns sampled bucket starts {@code B1..Bm} into disjoint ranges. {@code B1} is the
     * global minimum and is dropped: the first range is unbounded below and ends at
     * {@code B2}, each middle range is {@code (Bi, Bi+1]}, and the last is unbounded above
     * (the watermark still bounds it), so no MAX query is needed.
     */
    private static List<KeyRange> sampledRanges(List<List<Object>> boundaries) {
        List<KeyRange> ranges = new ArrayList<>();
        if (boundaries.size() < 2) {
            return List.of();
        }
        ranges.add(KeyRange.sampled(null, boundaries.get(1)));
        for (int i = 2; i < boundaries.size(); i++) {
            ranges.add(KeyRange.sampled(boundaries.get(i - 1), boundaries.get(i)));
        }
        ranges.add(KeyRange.sampled(boundaries.get(boundaries.size() - 1), null));
        return ranges;
    }

    /**
     * One disjoint slice of the key order: {@code (lower, upper]}, either edge possibly
     * unbounded. A numeric split's edges are single leading-column values; a sampled split's
     * are full key tuples. {@code numericBounds} decides which checkpoint columns hold the
     * bounds, so a resumed load can prove an index still names the same slice.
     */
    private static final class KeyRange {
        private final List<Object> lower;
        private final List<Object> upper;
        private final boolean numericBounds;

        private KeyRange(List<Object> lower, List<Object> upper, boolean numericBounds) {
            this.lower = lower;
            this.upper = upper;
            this.numericBounds = numericBounds;
        }

        static KeyRange numeric(long lo, long hi) {
            return new KeyRange(List.of(lo), List.of(hi), true);
        }

        static KeyRange sampled(List<Object> lower, List<Object> upper) {
            return new KeyRange(lower, upper, false);
        }

        Long lowerLong() {
            return numericBounds ? ((Number) lower.get(0)).longValue() : null;
        }

        Long upperLong() {
            return numericBounds ? ((Number) upper.get(0)).longValue() : null;
        }

        String lowerKeyJson() {
            return !numericBounds && lower != null ? KeysetChunker.encodePk(lower) : null;
        }

        String upperKeyJson() {
            return !numericBounds && upper != null ? KeysetChunker.encodePk(upper) : null;
        }

        /** This slice with a different upper edge, of the same kind as the current one. */
        KeyRange withUpper(List<Object> newUpper) {
            return new KeyRange(lower, newUpper, numericBounds);
        }

        /** A fresh slice starting where this one ends, up to {@code newUpper}. */
        KeyRange after(List<Object> newUpper) {
            return new KeyRange(upper, newUpper, numericBounds);
        }
    }

    /** The exact integer span of the rows this load may see. */
    record PkSpan(boolean empty, long min, long max) {
        static PkSpan emptySpan() {
            return new PkSpan(true, 0L, 0L);
        }
    }

    /**
     * The inclusive {@code [MIN(pk), MAX(pk)]} span of the rows this load may see (the same
     * watermark bound the pages use). Returns {@link PkSpan#emptySpan()} for an empty set and
     * {@code null} when the real values are not an exact integer within a {@code long}.
     *
     * <p>Reading through {@link BigDecimal#longValueExact()} is what makes an Oracle default
     * {@code NUMBER} (catalog precision 38) safe: the catalog cannot promise it fits, but the
     * actual MIN/MAX can. Without this check every such key fell back to the NTILE sampling
     * query, a full ordered scan of the source (seconds on a 10M-row table) before the
     * parallel workers could start.
     */
    PkSpan readPkSpan(Connection sourceConn, TableMeta table, String pkColumn,
                      CursorStrategy strategy, Object upperBound, SyncContext ctx)
            throws SQLException {
        SqlDialect dialect = ctx.getSourceDialect();
        String quotedPk = dialect.quoteIdentifier(pkColumn);
        StringBuilder sql = new StringBuilder("SELECT MIN(").append(quotedPk)
                .append("), MAX(").append(quotedPk).append(") FROM ")
                .append(dialect.qualify(ctx.getSourceSchema(), table.getName()));
        List<Object> params = new ArrayList<>();
        if (upperBound != null && strategy != null && strategy.getColumn() != null) {
            String cursor = KeysetChunker.sqlRef(dialect, strategy);
            sql.append(" WHERE (").append(cursor).append(" <= ")
                    .append(dialect.comparisonPlaceholder(strategy.getJdbcType(), upperBound));
            if (!strategy.isPseudoColumn()) {
                sql.append(" OR ").append(cursor).append(" IS NULL");
            }
            sql.append(')');
            params.add(upperBound);
        }
        try (PreparedStatement st = sourceConn.prepareStatement(sql.toString())) {
            JdbcUtil.applyQueryTimeout(st, properties.getQueryTimeoutSeconds());
            for (int i = 0; i < params.size(); i++) {
                JdbcRowMapper.bindParameter(st, i + 1, params.get(i), dialect);
            }
            try (ResultSet rs = st.executeQuery()) {
                if (!rs.next()) {
                    return PkSpan.emptySpan();
                }
                java.math.BigDecimal min = rs.getBigDecimal(1);
                java.math.BigDecimal max = rs.getBigDecimal(2);
                if (min == null || max == null) {
                    return PkSpan.emptySpan();
                }
                try {
                    return new PkSpan(false, min.longValueExact(), max.longValueExact());
                } catch (ArithmeticException notExact) {
                    // Fractional (scale > 0 with a non-zero fraction) or outside a long:
                    // boundary sampling handles it without truncating the range.
                    return null;
                }
            }
        }
    }

    /**
     * MIN/MAX of the key over the exact incremental window (including its lower cursor
     * bound and NULL-cursor branch), by replacing the window's SELECT list with the two
     * aggregates. Reading MIN/MAX over the whole table would anchor every split at the
     * historical lowest key, so all new rows would land in the last worker range; a
     * derived table around SELECT * would materialize the window on some products.
     */
    PkSpan readIncrementalPkSpan(Connection sourceConn, TableMeta table, String pkColumn,
                                 String windowSql, List<Object> windowParams, SyncContext ctx)
            throws SQLException {
        if (windowSql == null || windowParams == null || table == null || pkColumn == null
                || !windowSql.startsWith("SELECT * ")) {
            return null;
        }
        SqlDialect dialect = ctx.getSourceDialect();
        String quotedPk = dialect.quoteIdentifier(pkColumn);
        String sql = "SELECT MIN(" + quotedPk + "), MAX(" + quotedPk + ") "
                + windowSql.substring("SELECT * ".length());
        try (PreparedStatement st = sourceConn.prepareStatement(sql)) {
            JdbcUtil.applyQueryTimeout(st, properties.getQueryTimeoutSeconds());
            for (int i = 0; i < windowParams.size(); i++) {
                JdbcRowMapper.bindParameter(st, i + 1, windowParams.get(i), dialect);
            }
            try (ResultSet rs = st.executeQuery()) {
                if (!rs.next()) {
                    return PkSpan.emptySpan();
                }
                java.math.BigDecimal min = rs.getBigDecimal(1);
                java.math.BigDecimal max = rs.getBigDecimal(2);
                if (min == null || max == null) {
                    return PkSpan.emptySpan();
                }
                try {
                    return new PkSpan(false, min.longValueExact(), max.longValueExact());
                } catch (ArithmeticException notExact) {
                    return null;
                }
            }
        }
    }

    /**
     * Splits the inclusive key span {@code [min, max]} into at most {@code parts} contiguous
     * {@code (lo, hi]} ranges covering exactly that span. Returns null when the span is too
     * wide to split without arithmetic overflow; the caller falls back to sequential chunking,
     * which handles any span. Ranges can come out sparse-keyed and uneven — that only affects
     * load balance, never correctness.
     */
    static List<long[]> splitRanges(long min, long max, int parts) {
        try {
            long lo = Math.subtractExact(min, 1);
            long total = Math.subtractExact(max, lo); // = max - min + 1
            if (total <= 0) {
                return null;
            }
            long width = parts <= 1 ? total
                    : Math.addExact(total, parts - 1) / parts; // ceil, overflow-checked
            List<long[]> ranges = new ArrayList<>();
            while (lo < max) {
                long hi = Math.min(Math.addExact(lo, width), max);
                ranges.add(new long[] {lo, hi});
                lo = hi;
            }
            return ranges.isEmpty() ? null : ranges;
        } catch (ArithmeticException e) {
            return null;
        }
    }

    /** Where one range continues: after its newest completed chunk, or not at all. */
    private static final class RangeResume {
        private final boolean done;
        private final List<Object> boundary;
        private final int nextChunkIndex;

        private RangeResume(boolean done, List<Object> boundary, int nextChunkIndex) {
            this.done = done;
            this.boundary = boundary;
            this.nextChunkIndex = nextChunkIndex;
        }
    }

    /**
     * Rows already committed by the checkpointed chunks of an interrupted load. Keyed
     * chunks record one page each, so they sum; a keyless chunk records the cumulative
     * OFFSET, so taking the latest value avoids counting the earlier pages twice. A table
     * is walked by exactly one of the two models; should a stale mixed set ever appear,
     * taking the larger side is safer than adding both and inflating the lifetime count.
     */
    private static long copiedRows(List<ChunkCheckpoint> checkpoints) {
        long keyed = 0;
        long keyless = 0;
        for (ChunkCheckpoint checkpoint : checkpoints) {
            int rows = checkpoint.getRowsCopied() == null ? 0 : checkpoint.getRowsCopied();
            if (ChunkCheckpoint.STATUS_KEYLESS_CHUNK.equals(checkpoint.getStatus())) {
                keyless = Math.max(keyless, rows);
            } else if (ChunkCheckpoint.STATUS_CHUNK.equals(checkpoint.getStatus())) {
                keyed += rows;
            }
        }
        return Math.max(keyed, keyless);
    }

    /**
     * The checkpoints a resumed parallel load may trust, or an empty list after deleting
     * them. A range index is only meaningful together with the bounds it was recorded for:
     * the split depends on the current parallelism and the current MIN/MAX, so an index
     * alone can point at a different slice after either changes. Reloading instead is safe
     * because every write is an idempotent upsert.
     */
    private List<ChunkCheckpoint> validRangeCheckpoints(List<ChunkCheckpoint> saved,
                                                        List<KeyRange> ranges,
                                                        TableMeta table, SyncContext ctx) {
        if (saved.isEmpty()) {
            return saved;
        }
        boolean matches = saved.stream().allMatch(c -> {
            Integer index = c.getRangeIndex();
            if (index == null || index < 0 || index >= ranges.size()) {
                return false;
            }
            KeyRange range = ranges.get(index);
            if (range.numericBounds) {
                return c.getRangeLower() != null && c.getRangeUpper() != null
                        && c.getRangeLower().equals(range.lowerLong())
                        && c.getRangeUpper().equals(range.upperLong());
            }
            return java.util.Objects.equals(c.getRangeLowerKey(), range.lowerKeyJson())
                    && java.util.Objects.equals(c.getRangeUpperKey(), range.upperKeyJson());
        });
        if (matches) {
            return saved;
        }
        log.info("Discarding {} chunk checkpoint(s) for {}: the parallel key ranges changed"
                + " (parallelism or MIN/MAX); reloading the table", saved.size(), table.getName());
        checkpoints.deleteByProjectIdAndTableName(ctx.projectId(), table.getName());
        return List.of();
    }

    /**
     * Rebuilds the range layout recorded by an earlier attempt, or returns null when those
     * checkpoints cannot be trusted and a split has to be computed from the current bounds.
     *
     * <p>The split used to be recomputed from the current MIN/MAX (or freshly sampled
     * boundaries) on every attempt and compared with what was recorded. A table that keeps
     * growing moves MAX between attempts, which shifts <em>every</em> arithmetic boundary —
     * so each retry looked stale, the whole table was reloaded, and a table of tens of
     * millions of rows under continuous writes could never finish. A checkpoint's stored
     * bounds are what its chunk was actually written for, so they stay valid as long as they
     * still partition the key span: growth is absorbed at the tail, where the last range is
     * extended (its newest chunk simply continues) or, when it already finished, one range is
     * appended after it.
     *
     * <p>Trust requires one coherent layout: indices start at 0, every index agrees with
     * itself, adjacent recorded ranges meet edge to edge, and all checkpoints carry the same
     * kind of bounds. A mixed set — an older attempt's ranges written over this one, a
     * sequential or keyless checkpoint — is rejected, and the caller falls back to the
     * computed split, which discards and reloads.
     *
     * @param currentMax inclusive upper edge of the span visible now, or null for a sampled
     *                   split, whose last range is unbounded above already
     */
    private List<KeyRange> resumeRangeLayout(List<ChunkCheckpoint> saved, TableMeta table,
                                             Long currentMax) {
        if (saved.isEmpty()) {
            return null;
        }
        boolean numeric = false;
        boolean sampled = false;
        java.util.TreeMap<Integer, List<ChunkCheckpoint>> byIndex = new java.util.TreeMap<>();
        for (ChunkCheckpoint c : saved) {
            Integer index = c.getRangeIndex();
            if (index == null || index < 0 || index > MAX_RESUMABLE_RANGES
                    || ChunkCheckpoint.STATUS_KEYLESS_CHUNK.equals(c.getStatus())) {
                return null;
            }
            numeric |= c.getRangeLower() != null || c.getRangeUpper() != null;
            sampled |= c.getRangeLowerKey() != null || c.getRangeUpperKey() != null;
            byIndex.computeIfAbsent(index, k -> new ArrayList<>()).add(c);
        }
        if (numeric == sampled || !byIndex.containsKey(0)) {
            // Neither kind of bound is a sequential or keyless checkpoint; both means two
            // layouts were written over each other; without index 0 the head of the span is
            // unaccounted for.
            return null;
        }
        int lastIndex = byIndex.lastKey();
        KeyRange[] recorded = new KeyRange[lastIndex + 1];
        for (Map.Entry<Integer, List<ChunkCheckpoint>> entry : byIndex.entrySet()) {
            KeyRange range = recordedRange(entry.getValue(), numeric,
                    entry.getKey() == lastIndex, table);
            if (range == null) {
                return null;
            }
            recorded[entry.getKey()] = range;
        }
        for (int index = 1; index < recorded.length; index++) {
            if (recorded[index - 1] != null && recorded[index] != null
                    && !meetsAtEdge(recorded[index - 1], recorded[index], numeric)) {
                return null;
            }
        }
        // A truncate + reseed can move the whole span DOWN: the first range is marked
        // RANGE_DONE, but the rows now sit below its upper edge. Trusting the layout would
        // skip them and then advance the watermark past them. Reject the layout so the
        // caller recomputes it (and discards the now-invalid checkpoints).
        if (numeric && currentMax != null && recorded[0] != null
                && recorded[0].upperLong() != null && currentMax < recorded[0].upperLong()) {
            log.info("Discarding resumed full-load ranges: current MAX {} is below the first"
                    + " recorded range upper {} (the source shrank or was reseeded)",
                    currentMax, recorded[0].upperLong());
            return null;
        }
        // An index that wrote nothing (an empty slice, or a worker the failed attempt never
        // got to) leaves a hole; one fresh range covers the gap to its recorded neighbour.
        List<KeyRange> ranges = new ArrayList<>(recorded.length + 1);
        for (int index = 0; index < recorded.length; index++) {
            if (recorded[index] != null) {
                ranges.add(recorded[index]);
                continue;
            }
            ranges.add(ranges.get(index - 1).after(recorded[nextRecorded(recorded, index)].lower));
        }
        KeyRange tail = ranges.get(ranges.size() - 1);
        if (numeric) {
            if (currentMax != null && tail.upperLong() < currentMax) {
                ChunkCheckpoint newest = newest(byIndex.get(lastIndex));
                if (ChunkCheckpoint.STATUS_RANGE_DONE.equals(newest.getStatus())) {
                    // The finished marker only vouches for the old upper edge; the rows above
                    // it get a range of their own.
                    ranges.add(KeyRange.numeric(tail.upperLong(), currentMax));
                } else {
                    ranges.set(ranges.size() - 1, tail.withUpper(List.of((Object) currentMax)));
                }
            }
        } else if (tail.upper != null) {
            // The recorded last range was a middle one: everything after it wrote nothing.
            // A sampled split's real last range is unbounded above.
            ranges.add(KeyRange.sampled(tail.upper, null));
        }
        return ranges;
    }

    /**
     * One recorded index's slice, or null when its checkpoints disagree. The lower edge is
     * the slice's identity, so it must be identical everywhere; the upper edge may differ
     * only for a numeric tail, whose bounds this loader widens to the current MAX between
     * attempts — the widest recorded edge is the one to continue from.
     */
    private static KeyRange recordedRange(List<ChunkCheckpoint> checkpoints, boolean numeric,
                                          boolean tail, TableMeta table) {
        if (numeric) {
            Long lower = null;
            Long upper = null;
            for (ChunkCheckpoint c : checkpoints) {
                Long l = c.getRangeLower();
                Long u = c.getRangeUpper();
                if (l == null || u == null) {
                    return null;
                }
                if (lower == null) {
                    lower = l;
                    upper = u;
                    continue;
                }
                if (!lower.equals(l)) {
                    return null;
                }
                if (tail) {
                    upper = Math.max(upper, u);
                } else if (!upper.equals(u)) {
                    return null;
                }
            }
            return KeyRange.numeric(lower, upper);
        }
        String lowerKey = null;
        String upperKey = null;
        for (int i = 0; i < checkpoints.size(); i++) {
            ChunkCheckpoint c = checkpoints.get(i);
            if (i == 0) {
                lowerKey = c.getRangeLowerKey();
                upperKey = c.getRangeUpperKey();
            } else if (!java.util.Objects.equals(lowerKey, c.getRangeLowerKey())
                    || !java.util.Objects.equals(upperKey, c.getRangeUpperKey())) {
                return null;
            }
        }
        List<Integer> pkTypes = pkJdbcTypes(table);
        return KeyRange.sampled(decodeBound(lowerKey, pkTypes), decodeBound(upperKey, pkTypes));
    }

    /** True when {@code next} starts exactly where {@code previous} ended. */
    private static boolean meetsAtEdge(KeyRange previous, KeyRange next, boolean numeric) {
        if (numeric) {
            return previous.upperLong().equals(next.lowerLong());
        }
        return java.util.Objects.equals(previous.upper, next.lower);
    }

    private static List<Object> decodeBound(String boundJson, List<Integer> pkTypes) {
        return boundJson == null ? null : KeysetChunker.decodePk(boundJson, pkTypes);
    }

    /** The first recorded index after {@code from}; index 0 always exists, so one does. */
    private static int nextRecorded(KeyRange[] recorded, int from) {
        for (int i = from + 1; i < recorded.length; i++) {
            if (recorded[i] != null) {
                return i;
            }
        }
        throw new IllegalStateException("No recorded range after index " + from);
    }

    /** The newest checkpoint of one range index — the one a resume starts from. */
    private static ChunkCheckpoint newest(List<ChunkCheckpoint> checkpoints) {
        ChunkCheckpoint newest = null;
        for (ChunkCheckpoint c : checkpoints) {
            if (newest == null || c.getChunkIndex() > newest.getChunkIndex()) {
                newest = c;
            }
        }
        return newest;
    }

    /** Reads a range's resume state from the table's checkpoints (newest chunk wins). */
    private static RangeResume resumePoint(List<ChunkCheckpoint> saved, int rangeIndex,
                                           TableMeta table) {
        ChunkCheckpoint latest = null;
        for (ChunkCheckpoint c : saved) {
            if (c.getRangeIndex() != null && c.getRangeIndex() == rangeIndex
                    && (latest == null || c.getChunkIndex() > latest.getChunkIndex())) {
                latest = c;
            }
        }
        if (latest == null) {
            return new RangeResume(false, null, 0);
        }
        if (ChunkCheckpoint.STATUS_RANGE_DONE.equals(latest.getStatus())) {
            return new RangeResume(true, null, latest.getChunkIndex() + 1);
        }
        // A temporal key round-trips through JSON as epoch millis; restore the column's JDBC
        // type so it can be rebound to a DATE/TIMESTAMP key column on resume.
        return new RangeResume(false,
                KeysetChunker.decodePk(latest.getLastPkJson(), pkJdbcTypes(table)),
                latest.getChunkIndex() + 1);
    }

    /** JDBC type of each primary-key column, in key order, for checkpoint decoding. */
    private static List<Integer> pkJdbcTypes(TableMeta table) {
        List<Integer> types = new ArrayList<>(table.getPrimaryKeys().size());
        for (String pk : table.getPrimaryKeys()) {
            types.add(table.column(pk).map(c -> c.getJdbcType()).orElse(Types.OTHER));
        }
        return types;
    }


    /**
     * Executes a batch, commits it, and records what the target did with each row.
     *
     * <p>The per-statement update counts are what make the change count honest. On MySQL an
     * upsert of a row the target already holds verbatim reports zero affected rows, so
     * re-scanning an unchanged table sums to zero instead of to its row count. MySQL goes
     * further and distinguishes the two kinds of write — 1 for an insert, 2 for an update — which
     * is what lets the audit log label a row as inserted rather than guessing from the sync
     * phase. Both behaviours depend on {@code useAffectedRows} in
     * {@link com.qqmu.jync.model.DatabaseType#MYSQL}'s URL.
     *
     * <p>Targets that cannot make that distinction are handled by
     * {@link com.qqmu.jync.model.DatabaseType#upsertCountsDistinguishInsertFromUpdate()}: their
     * changed rows are recorded as unclassified rather than assigned a kind on a guess. Note
     * that PostgreSQL's {@code ON CONFLICT DO UPDATE} also rewrites a row whose values are
     * unchanged, so against such a target the change count is an overcount — never an
     * undercount.
     *
     * <p>A driver that rewrites the batch into one statement may answer
     * {@link Statement#SUCCESS_NO_INFO} instead of a number. The row is then counted as changed
     * but unclassified, since the alternative is to guess in the direction of losing changes.
     *
     * <p>{@link java.sql.BatchUpdateException} is inspected so a single bad row names itself
     * rather than failing the whole table anonymously.
     */
    private void executeBatch(PreparedStatement ps, Connection conn, WriteStats stats,
                              SyncContext ctx, ThroughputMeter throughput,
                              boolean commitEachBatch) throws SQLException {
        try {
            int[] counts = ps.executeBatch();
            // A rewritten batch (MySQL with rewriteBatchedStatements) answers SUCCESS_NO_INFO
            // for every row once ANY row changed, so counting row by row would report the
            // whole batch. ROW_COUNT() still knows the statement's affected-rows total; it
            // must be read before the commit resets it.
            long affected = isRewrittenBatch(counts) && mysqlFamily(ctx)
                    ? readAffectedRowCount(conn) : -1L;
            int rewrittenChanged = rewrittenBatchChangedRows(counts, affected);
            throughput.recordBatch();
            if (commitEachBatch) {
                commitAndRecord(conn, throughput);
            }
            // A commit boundary is a safe renewal point for idempotent rows. A keyless
            // incremental window has no commit here but still checks ownership between
            // batches.
            ctx.requireLease();
            boolean classify = ctx.upsertCountsDistinguishInsertFromUpdate();
            if (rewrittenChanged >= 0) {
                stats.unclassified += rewrittenChanged;
                return;
            }
            for (int count : counts) {
                if (count == 0) {
                    // The row was already present with these exact values: nothing moved.
                    continue;
                }
                if (!classify || count == Statement.SUCCESS_NO_INFO) {
                    stats.unclassified++;
                } else if (count == 1) {
                    stats.inserted++;
                } else {
                    // MySQL answers 2 for an update that changed something. The magnitude is a
                    // marker, not a row count, so it contributes one row either way.
                    stats.updated++;
                }
            }
        } catch (java.sql.BatchUpdateException e) {
            int[] counts = e.getUpdateCounts();
            int failedIndex = -1;
            for (int i = 0; i < counts.length; i++) {
                if (counts[i] == Statement.EXECUTE_FAILED) {
                    failedIndex = i;
                    break;
                }
            }
            throw new SQLException("Batch write failed"
                    + (failedIndex >= 0 ? " at row " + (failedIndex + 1) + " of the batch" : "")
                    + ": " + e.getMessage() + DbErrorHints.spaceSuffix(e),
                    e.getSQLState(), e.getErrorCode(), e);
        }
    }

    /** Whether the primary-key list covers every column of the table. */
    static boolean coversAllColumns(List<String> keys, List<String> columns) {
        return !keys.isEmpty() && keys.size() == columns.size()
                && keys.stream().allMatch(k -> CollectionUtil.containsIgnoreCase(columns, k));
    }

    /** True for a MySQL-protocol target, whose rewritten batches hide per-row counts. */
    private static boolean mysqlFamily(SyncContext ctx) {
        // The resolved family, not the bare type: a CUSTOM connection to a MySQL-protocol
        // product hides per-row counts behind ROW_COUNT() exactly like the preset.
        return ctx.resolveTargetFamily()
                == com.qqmu.jync.model.DatabaseType.DialectFamily.MYSQL;
    }

    /**
     * Affected rows of the statement just executed on this connection, via MySQL's
     * {@code ROW_COUNT()}. Called before the commit, which would reset it. {@code -1} when the
     * question cannot be answered (a non-MySQL driver, a proxy, a failure), in which case the
     * caller keeps the conservative per-row accounting.
     */
    private long readAffectedRowCount(Connection conn) {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT ROW_COUNT()")) {
            return rs.next() ? rs.getLong(1) : -1L;
        } catch (SQLException e) {
            log.debug("ROW_COUNT() unavailable after a batched write: {}", e.getMessage());
            return -1L;
        }
    }

    /**
     * Changed rows of a batch the driver compressed into one statement, bounded by the
     * statement's affected rows; {@code -1} when the counts are ordinary per-row counts (or
     * the total is unavailable) and the caller should classify row by row.
     *
     * <p>MySQL counts an inserted row as 1 and an updated row as 2, so the affected-rows total
     * is an upper bound of the changed rows and is capped by the batch size. It is never the
     * full batch unless the whole batch really moved.
     */
    static int rewrittenBatchChangedRows(int[] counts, long affectedRows) {
        if (affectedRows < 0 || !isRewrittenBatch(counts)) {
            return -1;
        }
        return (int) Math.min(counts.length, affectedRows);
    }

    /** True when every count is {@link Statement#SUCCESS_NO_INFO}: a compressed batch. */
    private static boolean isRewrittenBatch(int[] counts) {
        if (counts == null || counts.length == 0) {
            return false;
        }
        for (int count : counts) {
            if (count != Statement.SUCCESS_NO_INFO) {
                return false;
            }
        }
        return true;
    }

    /**
     * Commits and books the wait into the meter's commit share instead of the row-work share.
     * {@code COMMIT} blocks on durability — redo-log sync, a synchronous stand-by, slow
     * storage — which the row loop cannot influence and which must not be mistaken for slow
     * row processing when someone reads the throughput line.
     */
    private void commitAndRecord(Connection conn, ThroughputMeter throughput) throws SQLException {
        long start = System.nanoTime();
        conn.commit();
        throughput.recordCommit(System.nanoTime() - start);
    }

    /**
     * Same as {@link #commitAndRecord} for paths that record their write duration before the
     * COMMIT: fold the commit into the write share so ThroughputMeter's measured total and
     * commit percentage see the whole time instead of only the pre-commit rows.
     */
    private void commitAndRecordAfterTimedWrite(Connection conn, ThroughputMeter throughput,
                                                long writeNanos) throws SQLException {
        long start = System.nanoTime();
        conn.commit();
        long commitNanos = System.nanoTime() - start;
        throughput.recordCommit(commitNanos);
        throughput.recordWrite(Math.max(0L, writeNanos) + commitNanos);
    }

    /** Sums a batch's update counts, treating SUCCESS_NO_INFO as one affected row. */
    private int sumCounts(int[] counts) {
        int total = 0;
        for (int count : counts) {
            total += count == Statement.SUCCESS_NO_INFO ? 1 : Math.max(count, 0);
        }
        return total;
    }

    /**
     * Deletes target rows whose keys no longer exist in the source.
     *
     * <p>Only offered for tables small enough to enumerate keys on both sides, because
     * detecting deletions without a source-side audit trail requires comparing full key sets.
     */
    /** Target keys held in memory, and sent to the source, per chunked-comparison page. */
    static final int DELETION_CHUNK_KEYS = 500;

    /** Bind-parameter budget per statement: Oracle's IN list stops at 1000 expressions. */
    private static final int DELETION_MAX_PARAMS = 900;

    /**
     * Upper bound on a recorded range index a resumed load will honour. A parallel split
     * never numbers beyond a handful; anything larger is a corrupted row, and spawning one
     * worker per index would be worse than reloading the table.
     */
    private static final int MAX_RESUMABLE_RANGES = 64;

    /**
     * Why deletion detection cannot run for this table, or {@code null} when it can.
     *
     * <p>Above {@code sync.full-compare-max-rows} the in-memory comparison is out (it holds
     * every key of both sides), so two things are left: the chunked comparison, which holds
     * one page of target keys and sends them to the source, and giving up. The chunked path
     * is gated by {@code sync.delete-compare-max-rows} because it costs a full target scan
     * plus one source lookup per key on every cycle. It is also unavailable when a column
     * rule rewrites the primary key: the target then stores cleaned keys that cannot be
     * looked up in the source, and only the in-memory path (which cleanses the source keys
     * before comparing) is correct.
     *
     * <p>The engine turns a non-null reason into one WARN and one change-log entry per table:
     * a "同步删除" that quietly never runs is worse than one that reports why.
     */
    public String deletionDetectionSkipReason(TableMeta table, SyncConfig config) {
        if (!table.hasPrimaryKey()) {
            return "it has no primary key, so rows cannot be matched";
        }
        Long rows = table.getApproximateRowCount();
        if (rows == null) {
            return "its row count could not be estimated";
        }
        long limit = properties.getFullCompareMaxRows();
        if (rows <= limit) {
            return null;
        }
        String inMemory = "it has about " + rows + " rows, over sync.full-compare-max-rows=" + limit;
        if (!canCompareInChunks(config, table)) {
            return inMemory + " (a column rule rewrites its primary key, so keys can only be"
                    + " compared in memory)";
        }
        long ceiling = properties.getDeleteCompareMaxRows();
        if (ceiling <= 0) {
            return inMemory;
        }
        if (rows > ceiling) {
            return "it has about " + rows + " rows, over sync.delete-compare-max-rows=" + ceiling;
        }
        return null;
    }

    /**
     * Whether keys can be compared a page at a time against the source.
     *
     * <p>A cleansed primary key breaks it: the target holds {@code 'A'} where the source holds
     * {@code 'tmp_A'}, so looking the target key up in the source returns nothing and every
     * row would be deleted. The in-memory path transforms the source keys before comparing,
     * which is why it stays correct there.
     */
    private static boolean canCompareInChunks(SyncConfig config, TableMeta table) {
        List<String> pk = table.getPrimaryKeys();
        if (pk == null || pk.isEmpty()) {
            return false;
        }
        for (String ruled : ColumnCleanser.forTable(config, table.getName()).columns()) {
            for (String key : pk) {
                if (key.equalsIgnoreCase(ruled)) {
                    return false;
                }
            }
        }
        return true;
    }

    public int syncDeletions(Connection sourceConn, Connection targetConn, TableMeta table,
                             SyncContext ctx) throws SQLException {
        String skipReason = deletionDetectionSkipReason(table, ctx.getConfig());
        if (skipReason != null) {
            log.debug("Skipping deletion detection for {}: {}", table.getName(), skipReason);
            return 0;
        }
        Long rows = table.getApproximateRowCount();
        if (rows != null && rows > properties.getFullCompareMaxRows()
                && canCompareInChunks(ctx.getConfig(), table)) {
            return syncDeletionsByChunk(sourceConn, targetConn, table, ctx);
        }

        List<String> pk = table.getPrimaryKeys();
        SqlDialect sourceDialect = ctx.getSourceDialect();
        SqlDialect targetDialect = ctx.getTargetDialect();
        String targetTable = ctx.getConfig().targetTableName(table.getName());
        List<String> targetPk = targetSpellings(targetConn, ctx, targetTable, pk);

        java.util.Set<String> sourceKeys = new java.util.HashSet<>();
        String sourceSql = "SELECT " + pk.stream().map(sourceDialect::quoteIdentifier)
                .reduce((a, b) -> a + ", " + b).orElseThrow()
                + " FROM " + sourceDialect.qualify(ctx.getSourceSchema(), table.getName());
        // The target holds cleansed keys, so the source side must be transformed the same
        // way before comparing: otherwise every cleansed key looks "deleted at source" and
        // deletion sync wipes the whole table.
        ColumnCleanser cleanser = ColumnCleanser.forTable(ctx.getConfig(), table.getName());
        try (Statement st = sourceConn.createStatement()) {
            JdbcUtil.applyQueryTimeout(st, properties.getQueryTimeoutSeconds());
            try (ResultSet rs = st.executeQuery(sourceSql)) {
                KeyColumnTypes meta = keyColumnTypes(rs, pk.size());
                while (rs.next()) {
                    sourceKeys.add(cleansedKeyOf(cleanser, pk, rs, ctx.effectiveSourceType(), meta));
                }
            }
        }

        List<List<Object>> toDelete = new ArrayList<>();
        String targetSql = "SELECT " + targetPk.stream().map(targetDialect::quoteIdentifier)
                .reduce((a, b) -> a + ", " + b).orElseThrow()
                + " FROM " + targetDialect.qualify(ctx.getTargetSchema(), targetTable);
        try (Statement st = targetConn.createStatement()) {
            JdbcUtil.applyQueryTimeout(st, properties.getQueryTimeoutSeconds());
            try (ResultSet rs = st.executeQuery(targetSql)) {
                KeyColumnTypes meta = keyColumnTypes(rs, pk.size());
                while (rs.next()) {
                    if (!sourceKeys.contains(keyOf(rs, pk.size(), ctx.effectiveTargetType(), meta))) {
                        List<Object> values = new ArrayList<>(pk.size());
                        for (int i = 1; i <= pk.size(); i++) {
                            // Portable values for the DELETE bind: a vendor-private temporal
                            // object cannot be bound against another product's driver.
                            values.add(keyColumn(rs, i, meta, ctx.effectiveTargetType()));
                        }
                        toDelete.add(values);
                    }
                }
            }
        }

        if (toDelete.isEmpty()) {
            return 0;
        }

        boolean originalAutoCommit = targetConn.getAutoCommit();
        targetConn.setAutoCommit(false);
        int deleted = 0;
        String deleteSql = targetDialect.getDeleteByPkSql(ctx.getTargetSchema(), targetTable, targetPk);
        try (PreparedStatement ps = targetConn.prepareStatement(deleteSql)) {
            JdbcUtil.applyQueryTimeout(ps, properties.getQueryTimeoutSeconds());
            // 与写入路径同一套批处理：逐行 executeUpdate 意味着每删一行一次网络往返。
            int inBatch = 0;
            for (List<Object> keyValues : toDelete) {
                for (int i = 0; i < keyValues.size(); i++) {
                    JdbcRowMapper.bindParameter(ps, i + 1, keyValues.get(i), targetDialect);
                }
                // Keyed delete: repeating it is a no-op, so this stays idempotent.
                ps.addBatch();
                if (++inBatch >= ctx.getBatchSize()) {
                    deleted += sumCounts(ps.executeBatch());
                    targetConn.commit();
                    ctx.requireLease();
                    inBatch = 0;
                }
            }
            if (inBatch > 0) {
                deleted += sumCounts(ps.executeBatch());
            }
            targetConn.commit();
        } catch (SQLException e) {
            rollbackQuietly(targetConn, targetTable);
            throw e;
        } catch (RuntimeException e) {
            // 与 copyRows 同一条纪律:锁租约丢失、或驱动在 commit 里抛未检查异常时,
            // finally 恢复自动提交会让驱动提交本应放弃的这批删除。
            rollbackQuietly(targetConn, targetTable);
            throw e;
        } finally {
            try {
                targetConn.setAutoCommit(originalAutoCommit);
            } catch (SQLException e) {
                // The original failure (when there is one) must stay the reported cause: a
                // dead connection cannot be restored, and the pool discards it anyway.
                log.warn("Could not restore auto-commit on the target for {}: {}",
                        targetTable, e.getMessage());
            }
        }
        log.info("Deleted {} row(s) from {} that no longer exist in source", deleted, targetTable);
        return deleted;
    }

    /** Best-effort rollback: a failing rollback must never replace the original exception. */
    private void rollbackQuietly(Connection connection, String table) {
        try {
            connection.rollback();
        } catch (SQLException e) {
            log.error("Rollback after a failed delete on {} also failed: {}", table,
                    e.getMessage());
        }
    }

    /**
     * Deletes target rows whose keys no longer exist in the source, one page of target keys
     * at a time.
     *
     * <p>Memory stays O(page): the target is walked in primary-key order with keyset
     * pagination ({@code WHERE pk > last ORDER BY pk} plus {@code setMaxRows}), never OFFSET —
     * a keyset cursor does not shift when the rows before it are deleted, which is exactly
     * this method's case. Each page's keys are then looked up in the source by equality, so
     * no comparison depends on the two databases agreeing on a collation or sort order. The
     * keys themselves are still compared in their canonical rendered form, like the
     * in-memory path, so both paths make the same decision for the same row.
     */
    private int syncDeletionsByChunk(Connection sourceConn, Connection targetConn,
                                     TableMeta table, SyncContext ctx) throws SQLException {
        List<String> pk = table.getPrimaryKeys();
        SqlDialect sourceDialect = ctx.getSourceDialect();
        SqlDialect targetDialect = ctx.getTargetDialect();
        String targetTableName = ctx.getConfig().targetTableName(table.getName());
        List<String> targetPk = targetSpellings(targetConn, ctx, targetTableName, pk);
        String targetRef = targetDialect.qualify(ctx.getTargetSchema(), targetTableName);
        String sourceRef = sourceDialect.qualify(ctx.getSourceSchema(), table.getName());
        String targetColumns = targetPk.stream().map(targetDialect::quoteIdentifier)
                .reduce((a, b) -> a + ", " + b).orElseThrow();
        String sourceColumns = pk.stream().map(sourceDialect::quoteIdentifier)
                .reduce((a, b) -> a + ", " + b).orElseThrow();
        int chunkKeys = Math.max(1, Math.min(DELETION_CHUNK_KEYS,
                DELETION_MAX_PARAMS / Math.max(1, pk.size())));
        String firstPage = "SELECT " + targetColumns + " FROM " + targetRef
                + " ORDER BY " + targetColumns;
        String nextPage = "SELECT " + targetColumns + " FROM " + targetRef
                + " WHERE " + keysetPredicate(targetDialect, targetPk) + " ORDER BY " + targetColumns;
        String deleteSql = targetDialect.getDeleteByPkSql(ctx.getTargetSchema(), targetTableName, targetPk);

        boolean originalAutoCommit = targetConn.getAutoCommit();
        int deleted = 0;
        int inBatch = 0;
        boolean inTransaction = false;
        Object[] lastKey = null;
        try (PreparedStatement ps = targetConn.prepareStatement(deleteSql)) {
            JdbcUtil.applyQueryTimeout(ps, properties.getQueryTimeoutSeconds());
            while (true) {
                List<Object[]> chunk = readTargetPage(targetConn, targetDialect,
                        lastKey == null ? firstPage : nextPage, targetPk, chunkKeys, lastKey,
                        ctx.effectiveTargetType());
                if (chunk.isEmpty()) {
                    break;
                }
                java.util.Set<String> stillInSource = sourceKeysOf(sourceConn, sourceRef,
                        sourceColumns, pk, sourceDialect, ctx.effectiveSourceType(), chunk,
                        table);
                for (Object[] row : chunk) {
                    if (stillInSource.contains(renderKey(row))) {
                        continue;
                    }
                    // 与整表比对同一条纪律:只有真要删的时候才关自动提交,恢复动作由驱动
                    // 实现成"提交当前事务",所以异常路径必须显式回滚。
                    if (!inTransaction) {
                        targetConn.setAutoCommit(false);
                        inTransaction = true;
                    }
                    for (int i = 0; i < row.length; i++) {
                        JdbcRowMapper.bindParameter(ps, i + 1, row[i], targetDialect);
                    }
                    ps.addBatch();
                    if (++inBatch >= ctx.getBatchSize()) {
                        deleted += sumCounts(ps.executeBatch());
                        targetConn.commit();
                        ctx.requireLease();
                        inBatch = 0;
                    }
                }
                lastKey = chunk.get(chunk.size() - 1);
                if (chunk.size() < chunkKeys) {
                    break;
                }
            }
            if (inTransaction) {
                if (inBatch > 0) {
                    deleted += sumCounts(ps.executeBatch());
                }
                targetConn.commit();
            }
        } catch (SQLException e) {
            // The transaction only opens when the first deletion is found, so a failure in
            // the read phase arrives with auto-commit still on — and PostgreSQL answers a
            // rollback there with "Cannot rollback when autoCommit is enabled", which would
            // replace the real error with a misleading one.
            if (inTransaction) {
                targetConn.rollback();
            }
            throw e;
        } catch (RuntimeException e) {
            if (inTransaction) {
                try {
                    targetConn.rollback();
                } catch (SQLException rollbackError) {
                    log.error("Rollback after an unchecked failure failed for {}: {}",
                            targetTableName, rollbackError.getMessage());
                }
            }
            throw e;
        } finally {
            if (inTransaction) {
                targetConn.setAutoCommit(originalAutoCommit);
            }
        }
        log.info("Deleted {} row(s) from {} that no longer exist in source (chunked comparison)",
                deleted, targetTableName);
        return deleted;
    }

    /** One page of target keys, in primary-key order, after {@code lastKey} when given. */
    private List<Object[]> readTargetPage(Connection conn, SqlDialect dialect, String sql,
                                          List<String> pk, int chunkKeys, Object[] lastKey,
                                          DatabaseType type)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            // setMaxRows is portable where LIMIT / TOP / FETCH FIRST are not.
            ps.setMaxRows(chunkKeys);
            JdbcUtil.applyQueryTimeout(ps, properties.getQueryTimeoutSeconds());
            if (lastKey != null) {
                // Disjunct i binds the whole key prefix [0..i]; the values repeat, which is
                // cheaper than rewriting the predicate per page.
                int index = 1;
                for (int column = 0; column < lastKey.length; column++) {
                    for (int prefix = 0; prefix <= column; prefix++) {
                        JdbcRowMapper.bindParameter(ps, index++, lastKey[prefix], dialect);
                    }
                }
            }
            try (ResultSet rs = ps.executeQuery()) {
                List<Object[]> rows = new ArrayList<>();
                KeyColumnTypes meta = keyColumnTypes(rs, pk.size());
                while (rs.next()) {
                    Object[] row = new Object[pk.size()];
                    for (int i = 0; i < row.length; i++) {
                        row[i] = keyColumn(rs, i + 1, meta, type);
                    }
                    rows.add(row);
                }
                return rows;
            }
        }
    }

    /**
     * Lexicographic {@code key > ?} for a composite primary key:
     * {@code (a > ?) OR (a = ? AND b > ?) OR (a = ? AND b = ? AND c > ?)}.
     */
    private static String keysetPredicate(SqlDialect dialect, List<String> pk) {
        List<String> disjuncts = new ArrayList<>();
        for (int i = 0; i < pk.size(); i++) {
            List<String> parts = new ArrayList<>();
            for (int j = 0; j < i; j++) {
                parts.add(dialect.quoteIdentifier(pk.get(j)) + " = ?");
            }
            parts.add(dialect.quoteIdentifier(pk.get(i)) + " > ?");
            disjuncts.add("(" + String.join(" AND ", parts) + ")");
        }
        return String.join(" OR ", disjuncts);
    }

    /**
     * The rendered keys of this page that still exist in the source.
     *
     * <p>Equality, not a key range: a range would depend on the source and the target
     * agreeing on a sort order — different collations, different CHAR padding, different
     * numeric ordering — and a key the source sorts outside the range would look deleted
     * and be removed from the target.
     */
    private java.util.Set<String> sourceKeysOf(Connection conn, String sourceRef,
                                               String sourceColumns, List<String> pk,
                                               SqlDialect dialect, DatabaseType sourceType,
                                               List<Object[]> chunk, TableMeta sourceTable)
            throws SQLException {
        String predicate;
        if (pk.size() == 1) {
            String placeholders = String.join(", ",
                    java.util.Collections.nCopies(chunk.size(), "?"));
            predicate = dialect.quoteIdentifier(pk.get(0)) + " IN (" + placeholders + ")";
        } else {
            String group = "(" + pk.stream().map(dialect::quoteIdentifier)
                    .reduce((a, b) -> a + " = ? AND " + b).orElseThrow() + " = ?)";
            predicate = String.join(" OR ",
                    java.util.Collections.nCopies(chunk.size(), group));
        }
        String sql = "SELECT " + sourceColumns + " FROM " + sourceRef + " WHERE " + predicate;
        java.util.Set<String> keys = new java.util.HashSet<>();
        if (sourceType == DatabaseType.IOTDB) {
            List<Object> params = new ArrayList<>();
            for (Object[] row : chunk) {
                for (int i = 0; i < row.length; i++) {
                    params.add(iotdbKeyValue(sourceTable, pk.get(i), row[i]));
                }
            }
            try (IotdbReadQuery query = IotdbReadQuery.execute(conn, sql, params,
                    properties.getQueryTimeoutSeconds());
                 ResultSet rs = query.resultSet()) {
                KeyColumnTypes meta = keyColumnTypes(rs, pk.size());
                while (rs.next()) {
                    keys.add(keyOf(rs, pk.size(), sourceType, meta));
                }
            }
            return keys;
        }
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            JdbcUtil.applyQueryTimeout(ps, properties.getQueryTimeoutSeconds());
            int index = 1;
            for (Object[] row : chunk) {
                for (Object value : row) {
                    JdbcRowMapper.bindParameter(ps, index++, value, dialect);
                }
            }
            try (ResultSet rs = ps.executeQuery()) {
                KeyColumnTypes meta = keyColumnTypes(rs, pk.size());
                while (rs.next()) {
                    keys.add(keyOf(rs, pk.size(), sourceType, meta));
                }
            }
        }
        return keys;
    }

    /**
     * The value to inline into an IoTDB key predicate. MySQL-family targets return a
     * TIMESTAMP/DATETIME key as wall-clock text (see JdbcRowMapper.readTemporal), and IoTDB
     * rejects a quoted string compared with a TIMESTAMP column ("TIMESTAMP = STRING").
     * Recovering the temporal value from that text keeps the chunked deletion lookup working
     * against MySQL targets; string TAG keys are left untouched and stay quoted.
     */
    static Object iotdbKeyValue(TableMeta table, String column, Object value) {
        if (table == null || value == null || !(value instanceof CharSequence text)) {
            return value;
        }
        ColumnMeta meta = table.column(column).orElse(null);
        if (meta == null || (meta.getJdbcType() != Types.TIMESTAMP
                && meta.getJdbcType() != Types.TIMESTAMP_WITH_TIMEZONE)) {
            return value;
        }
        LocalDateTime wall = wallClockOf(text.toString().trim());
        return wall == null ? value : Timestamp.valueOf(wall);
    }

    /**
     * The composite-key text a row of raw values renders to — the same format as
     * keyOf(...) so both paths compare identical strings.
     */
    private static String renderKey(Object[] values) {
        StringBuilder sb = new StringBuilder();
        for (Object value : values) {
            String part = keyPartOf(value);
            sb.append(part.length()).append(':').append(part).append('\u0001');
        }
        return sb.toString();
    }

    /** Source-side key, transformed by the project's column rules before comparison. */
    private String cleansedKeyOf(ColumnCleanser cleanser, List<String> pk, ResultSet rs,
                                 DatabaseType sourceType, KeyColumnTypes meta)
            throws SQLException {
        Map<String, Object> values = new java.util.LinkedHashMap<>();
        for (int i = 0; i < pk.size(); i++) {
            values.put(pk.get(i), keyColumn(rs, i + 1, meta, sourceType));
        }
        cleanser.apply(values);
        StringBuilder sb = new StringBuilder();
        for (String column : pk) {
            String part = keyPartOf(values.get(column));
            sb.append(part.length()).append(':').append(part).append('\u0001');
        }
        return sb.toString();
    }

    /** Builds a comparable composite-key string from the leading columns of a row. */
    private String keyOf(ResultSet rs, int columnCount, DatabaseType type,
                         KeyColumnTypes meta) throws SQLException {
        StringBuilder sb = new StringBuilder();
        for (int i = 1; i <= columnCount; i++) {
            // Length-prefix each part so ("a","bc") and ("ab","c") cannot collide.
            String part = keyPartOf(keyColumn(rs, i, meta, type));
            sb.append(part.length()).append(':').append(part).append('\u0001');
        }
        return sb.toString();
    }

    /**
     * One key column read the way the value path reads it.
     *
     * <p>TDengine's driver reports VARCHAR and answers {@code getObject} with {@code byte[]}
     * (docker 实测 3.3.6), so a textual key — a declared VARCHAR primary key, or a super
     * table's TAG — would render as hex while the target holds the text: every target row
     * would look "deleted at source" and deletion detection would empty the table. The
     * shared reader is exactly what the copy path wrote from, so keys are read through it.
     */
    static Object keyColumn(ResultSet rs, int oneBasedIndex, DatabaseType type)
            throws SQLException {
        // Every source, not just TDengine: Oracle answers getObject with oracle.sql.TIMESTAMP
        // and SQL Server with microsoft.sql.DateTimeOffset for temporal keys. Raw, those
        // render as identity-ish toString on one side and epoch millis on the other, every
        // target key looks "deleted at source" and deletion sync empties the table. The
        // shared reader is exactly what the copy path wrote from.
        ResultSetMetaData meta = rs.getMetaData();
        return JdbcRowMapper.readValue(rs, oneBasedIndex, meta.getColumnType(oneBasedIndex),
                meta.getColumnTypeName(oneBasedIndex), type);
    }

    /** Result-set metadata snapshots reused across every row of a key scan. */
    private record KeyColumnTypes(int[] types, String[] typeNames) {
    }

    private static KeyColumnTypes keyColumnTypes(ResultSet rs, int count) throws SQLException {
        ResultSetMetaData meta = rs.getMetaData();
        int[] types = new int[count];
        String[] names = new String[count];
        for (int i = 0; i < count; i++) {
            types[i] = meta.getColumnType(i + 1);
            names[i] = meta.getColumnTypeName(i + 1);
        }
        return new KeyColumnTypes(types, names);
    }

    private static Object keyColumn(ResultSet rs, int oneBasedIndex, KeyColumnTypes meta,
                                    DatabaseType type) throws SQLException {
        int idx = oneBasedIndex - 1;
        return JdbcRowMapper.readValue(rs, oneBasedIndex, meta.types()[idx],
                meta.typeNames()[idx], type);
    }

    /**
     * Renders one key value so the same logical value produces the same text on both sides.
     *
     * <p>Plain {@code String.valueOf} is not enough when the two drivers disagree about the
     * Java type of a column: a binary key's default toString is an identity hash that differs
     * on every read, a decimal can arrive at different scales ({@code 1.0} vs {@code 1.00}),
     * and a timestamp may surface as {@code java.sql.Timestamp} on one side and
     * {@code LocalDateTime} on the other. Any such mismatch paints every target row as
     * "deleted at source", and deletion sync then wipes the whole table.
     */
    static String keyPartOf(Object value) {
        if (value == null) {
            return "";
        }
        if (value instanceof byte[]) {
            StringBuilder hex = new StringBuilder(((byte[]) value).length * 2);
            for (byte b : (byte[]) value) {
                hex.append(Character.forDigit((b >> 4) & 0xF, 16))
                        .append(Character.forDigit(b & 0xF, 16));
            }
            return hex.toString();
        }
        if (value instanceof Number) {
            // One canonical decimal text for every numeric flavor, so Long, BigInteger,
            // BigDecimal, Double and Float compare equal for the same value.
            try {
                return new BigDecimal(value.toString()).stripTrailingZeros().toPlainString();
            } catch (NumberFormatException notFinite) {
                // NaN / Infinity have no decimal form; fall through to the raw text.
            }
        }
        if (value instanceof java.util.Date) {
            // Covers java.sql Date/Time/Timestamp: epoch millis, immune to formatting and
            // fractional-second differences between drivers.
            return Long.toString(((java.util.Date) value).getTime());
        }
        if (value instanceof java.time.Instant) {
            return Long.toString(((java.time.Instant) value).toEpochMilli());
        }
        if (value instanceof java.time.LocalDateTime) {
            return Long.toString(((java.time.LocalDateTime) value)
                    .atZone(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli());
        }
        if (value instanceof java.time.OffsetDateTime) {
            return Long.toString(((java.time.OffsetDateTime) value).toInstant().toEpochMilli());
        }
        if (value instanceof java.time.ZonedDateTime) {
            return Long.toString(((java.time.ZonedDateTime) value).toInstant().toEpochMilli());
        }
        // Date-only and time-only values are rendered as epoch milliseconds, the same space as
        // java.sql.Date and java.sql.Time (both extend java.util.Date and are handled above).
        // Epoch day / nano-of-day would be a fine canonical form by itself, but it disagrees
        // with the legacy types: a DATE key read as LocalDate by one driver and as java.sql.Date
        // by the other would then compare unequal, painting every target row as deleted at
        // source. Same reasoning as the LocalDateTime branch, which agrees with Timestamp.
        if (value instanceof java.time.LocalDate) {
            return Long.toString(((java.time.LocalDate) value)
                    .atStartOfDay(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli());
        }
        if (value instanceof java.time.LocalTime) {
            return Long.toString(((java.time.LocalTime) value)
                    .atDate(java.time.LocalDate.of(1970, 1, 1))
                    .atZone(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli());
        }
        if (value instanceof CharSequence) {
            // Fixed-width CHAR comes back blank-padded from Oracle, DB2 and SQL Server but
            // trimmed from MySQL, and the same logical column may be declared CHAR on one
            // side and VARCHAR on the other. SQL compares CHAR values with trailing blanks
            // insignificant, so the padding must not make one key render as two; the
            // comparison otherwise reads every padded target row as deleted at source.
            String text = trimTrailingSpaces(value.toString());
            // MySQL renders TIMESTAMP/DATETIME as the server's wall-clock text (see
            // JdbcRowMapper.readTemporal), while every other family hands back a temporal
            // object. Without this branch the same key rendered as text on one side and as
            // epoch millis on the other, and a delete comparison emptied the target.
            java.time.LocalDateTime wall = wallClockOf(text);
            return wall == null ? text
                    : Long.toString(wall.atZone(java.time.ZoneId.systemDefault())
                            .toInstant().toEpochMilli());
        }
        return String.valueOf(value);
    }

    /** A wall-clock key rendered by a driver ("2026-11-21 21:06:00[.f]"), or null. */
    private static final java.util.regex.Pattern WALL_CLOCK_KEY =
            java.util.regex.Pattern.compile(
                    "(\\d{4})-(\\d{2})-(\\d{2})(?:[ T](\\d{2}):(\\d{2}):(\\d{2})"
                            + "(?:\\.(\\d{1,9}))?)?");

    static java.time.LocalDateTime wallClockOf(String text) {
        if (text == null || text.length() < 10 || text.length() > 30) {
            return null;
        }
        java.util.regex.Matcher match = WALL_CLOCK_KEY.matcher(text);
        if (!match.matches()) {
            return null;
        }
        try {
            int nanos = 0;
            if (match.group(7) != null) {
                String fraction = (match.group(7) + "000000000").substring(0, 9);
                nanos = Integer.parseInt(fraction);
            }
            return java.time.LocalDateTime.of(
                    Integer.parseInt(match.group(1)), Integer.parseInt(match.group(2)),
                    Integer.parseInt(match.group(3)),
                    match.group(4) == null ? 0 : Integer.parseInt(match.group(4)),
                    match.group(5) == null ? 0 : Integer.parseInt(match.group(5)),
                    match.group(6) == null ? 0 : Integer.parseInt(match.group(6)),
                    nanos);
        } catch (NumberFormatException | java.time.DateTimeException e) {
            return null;
        }
    }

    /** The text without its trailing spaces; see the CHAR-padding note on {@link #keyPartOf}. */
    static String trimTrailingSpaces(String text) {
        int end = text.length();
        while (end > 0 && text.charAt(end - 1) == ' ') {
            end--;
        }
        return end == text.length() ? text : text.substring(0, end);
    }

    /**
     * Empties the target table, used before a requested full reload.
     *
     * @throws SQLException when neither TRUNCATE nor the DELETE fallback could empty the
     *         table. The caller must not load into it afterwards: rows the user asked to
     *         clear would silently survive among the freshly loaded ones.
     */
    public void truncateTarget(Connection targetConn, TableMeta table, SyncContext ctx)
            throws SQLException {
        String targetTable = ctx.getConfig().targetTableName(table.getName());
        DdlExecutor executor = new DdlExecutor(targetConn);
        try {
            executor.execute(ctx.getTargetDialect().getTruncateSql(ctx.getTargetSchema(),
                    targetTable), false);
            log.info("Truncated target table {} before initial load", targetTable);
        } catch (SQLException e) {
            // TRUNCATE may be refused for a referenced table; DELETE is the fallback.
            log.warn("TRUNCATE failed for {} ({}); falling back to DELETE", targetTable,
                    e.getMessage());
            // The fallback must report its own failure instead of dying at DEBUG level;
            // execute() rethrows a genuine error with the statement attached.
            executor.execute("DELETE FROM "
                    + ctx.getTargetDialect().qualify(ctx.getTargetSchema(), targetTable), false);
            log.info("Deleted all rows from target table {} before initial load", targetTable);
        }
        // Either path emptied the table, so the "proven non-empty" verdict must go too:
        // leaving it behind silently kept the next load off the INSERT/COPY/BulkCopy fast
        // path (the cache is only consulted, never re-probed, for the rest of the process).
        if (ctx.getProject() != null) {
            knownNonEmptyTargets.remove(ctx.projectId() + ":"
                    + targetTable.toUpperCase(java.util.Locale.ROOT));
        }
        // The table is empty now, so any resume point describes rows that no longer exist.
        // Keeping them would let the next chunked load skip the ranges they mark as copied,
        // leaving permanent holes. Only reached after the truncate/delete succeeded — a failed
        // empty leaves the already-committed rows in place, and their checkpoints stay valid.
        if (checkpoints != null && ctx.getProject() != null) {
            checkpoints.deleteByProjectIdAndTableName(ctx.projectId(), table.getName());
        }
    }

    /**
     * Advances the target table's autoincrement generator past the ids just loaded.
     *
     * <p>Initial load inserts every id explicitly, which leaves a freshly created 12c identity
     * sequence (or the pre-12 sequence+trigger emulation) sitting at 1; the next application
     * insert that omits the id would then collide (ORA-00001). Oracle-family targets only —
     * other dialects return no reseed statements. Best effort: a failure is logged, never
     * thrown, since the loaded data itself is correct and the generator can be advanced manually.
     */
    public void reseedIdentityAfterInitialLoad(Connection targetConn, TableMeta table,
                                               SyncContext ctx) {
        // Test/back-compat entry point: treat as a first load (the legacy Oracle path may
        // recreate its sequence+trigger, which is only safe on a fresh table).
        reseedIdentityAfterInitialLoad(targetConn, table, ctx, true);
    }

    /**
     * @param firstLoad true on the table's first load. Oracle's legacy sequence+trigger
     *     emulation is only recreated then: the DDL drops and recreates the sequence, and
     *     doing that on every changed cycle would open a window where concurrent inserts
     *     collide or reuse ids.
     */
    public void reseedIdentityAfterInitialLoad(Connection targetConn, TableMeta table,
                                               SyncContext ctx, boolean firstLoad) {
        reseedIdentityAfterInitialLoad(null, targetConn, table, ctx, firstLoad);
    }

    /**
     * Source-aware overload: PostgreSQL/Kingbase-to-PostgreSQL/Kingbase reseeds target
     * sequences from the source sequence's current state when it is readable. Using MAX(id)
     * alone lets a single explicit outlier id (for example a snowflake key in a table whose
     * sequence is still small) push the target sequence into the billions; the source
     * sequence is the value the application actually generates from.
     */
    public void reseedIdentityAfterInitialLoad(Connection sourceConn, Connection targetConn,
                                               TableMeta table, SyncContext ctx,
                                               boolean firstLoad) {
        DatabaseType.DialectFamily family = ctx.resolveTargetFamily();
        if (family != DatabaseType.DialectFamily.ORACLE
                && family != DatabaseType.DialectFamily.POSTGRES
                && family != DatabaseType.DialectFamily.SQLSERVER) {
            return;
        }
        ColumnMeta identityColumn = singleAutoIncrementPrimaryKey(table);
        if (identityColumn == null) {
            return;
        }
        if (family == DatabaseType.DialectFamily.ORACLE && !firstLoad) {
            return;
        }
        SqlDialect dialect = ctx.getTargetDialect();
        String targetTable = ctx.getConfig().targetTableName(table.getName());
        String targetColumn = targetColumn(targetConn, ctx, targetTable,
                identityColumn.getName());
        String qualified = dialect.qualify(ctx.getTargetSchema(), targetTable);

        // Same-family PG/Kingbase sources carry an authoritative sequence state. Resolve it
        // before querying MAX(id): the MAX scan is then skipped on every changed cycle (and an
        // empty target still gets the source's next value instead of being skipped).
        if (family == DatabaseType.DialectFamily.POSTGRES) {
            String sourceSql = postgresSourceIdentityReseedSql(sourceConn, table, ctx,
                    qualified, targetColumn, identityColumn.getName());
            if (sourceSql != null) {
                executePostgresIdentityReseed(targetConn, targetTable, sourceSql,
                        "from source sequence");
                return;
            }
        }

        long maxId;
        try {
            maxId = queryMaxValue(targetConn,
                    dialect.getMaxValueSql(ctx.getTargetSchema(), targetTable, targetColumn));
        } catch (SQLException e) {
            log.warn("Could not read MAX({}) from {} to advance its identity generator: {}",
                    targetColumn, targetTable, e.getMessage());
            return;
        }
        // MAX never returns a row without a value, but an empty table yields SQL NULL: nothing
        // loaded, the new generator already starts at 1.
        if (maxId < 0) {
            return;
        }

        if (family == DatabaseType.DialectFamily.POSTGRES
                || family == DatabaseType.DialectFamily.SQLSERVER) {
            // Native SERIAL/IDENTITY does NOT advance on explicit-value inserts (unlike
            // MySQL), so after Jync writes ids the target's generator stays behind: a later
            // application insert would reuse an id that already exists. Raise it to MAX(id);
            // the order is safe even if the current value is higher, because nextval only
            // produces values above the largest existing row. A plain integer key has no
            // sequence/identity: PostgreSQL's WHERE guard skips it, SQL Server's DBCC fails
            // with "no identity column" and is caught below.
            if (family == DatabaseType.DialectFamily.SQLSERVER
                    && !sqlServerIdentityBelow(targetConn, qualified, maxId)) {
                return;
            }
            if (family == DatabaseType.DialectFamily.POSTGRES) {
                executePostgresIdentityReseed(targetConn, targetTable,
                        postgresIdentityReseedSql(qualified, targetColumn, maxId),
                        "past loaded id " + maxId);
                return;
            }
            try (Statement statement = targetConn.createStatement()) {
                statement.execute(sqlServerIdentityReseedSql(qualified, maxId));
                if (!targetConn.getAutoCommit()) {
                    targetConn.commit();
                }
                log.info("Advanced identity generator for {} past loaded id {}", targetTable,
                        maxId);
            } catch (SQLException | RuntimeException e) {
                log.debug("Identity generator reseed for {} skipped: {}", targetTable,
                        e.toString());
            }
            return;
        }

        if (dialect.hasNativeAutoIncrement(identityColumn)) {
            try {
                if (TargetTableVerifier.isAutoIncrementColumn(targetConn, ctx.getTargetSchema(),
                        targetTable, identityColumn.getName(), ctx.effectiveTargetType(),
                        ctx.targetPreservesIdentifierCase(targetTable))) {
                    // DM8 native AUTO_INCREMENT follows the largest explicit id by itself
                    // (including MERGE and multi-row INSERT), and DM rejects a MODIFY of such
                    // a column — reseeding it would only fail.
                    log.debug("Target {}.{} already uses native auto-increment; no reseed needed",
                            targetTable, identityColumn.getName());
                    return;
                }
            } catch (SQLException | RuntimeException e) {
                // Fall through to the legacy reseed: creating an unused sequence/trigger on a
                // native table is harmless, while skipping the reseed on an older table whose
                // generator sits at 1 would collide on the first target-side insert.
                log.debug("Could not read the auto-increment flag of {}.{}: {}", targetTable,
                        identityColumn.getName(), e.getMessage());
            }
        }

        ColumnMeta mappedIdentity = identityColumn;
        if (!targetColumn.equals(identityColumn.getName())) {
            mappedIdentity = new ColumnMeta();
            mappedIdentity.setName(targetColumn);
        }
        List<String> statements = dialect.getIdentityReseedDdl(
                ctx.getTargetSchema(), targetTable, mappedIdentity, maxId + 1);
        DdlExecutor executor = new DdlExecutor(targetConn);
        for (String ddl : statements) {
            try {
                executor.execute(ddl, false);
            } catch (SQLException e) {
                // The legacy first statement drops a sequence we own; if it is absent (a table
                // prepared manually), drop it from this attempt but still create/replace the rest.
                if (ddl.startsWith("DROP ")) {
                    log.debug("Best-effort DDL failed (continuing reseed): {}", ddl);
                    continue;
                }
                log.warn("Identity generator reseed for {} failed ({}); later inserts without an"
                        + " explicit id may collide until it is advanced manually.", targetTable,
                        e.getMessage());
                return;
            }
        }
        if (!statements.isEmpty()) {
            log.info("Advanced identity generator for {} past loaded id {}", targetTable, maxId);
        }
    }

    /**
     * SQL Server: only raise the identity when the generator is below MAX(id). RESEED lower
     * would reuse ids an uncommitted application transaction already obtained from IDENTITY.
     */
    private static boolean sqlServerIdentityBelow(Connection conn, String qualified, long maxId) {
        try (Statement st = conn.createStatement();
             java.sql.ResultSet rs = st.executeQuery(sqlServerIdentityCurrentSql(qualified))) {
            if (!rs.next()) {
                return false;
            }
            long current = rs.getLong(1);
            return !rs.wasNull() && current < maxId;
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not read IDENT_CURRENT for {}; skipping reseed: {}", qualified,
                    e.toString());
            return false;
        }
    }

    static String sqlServerIdentityCurrentSql(String qualifiedTable) {
        return "SELECT IDENT_CURRENT('" + qualifiedTable.replace("'", "''") + "')";
    }

    /**
     * Reads the source's current sequence state for a same-family PG/Kingbase copy, or null
     * when the source is another family, has no sequence for the column, or cannot be read
     * (the caller then falls back to MAX(id)).
     */
    private static String postgresSourceIdentityReseedSql(Connection sourceConn, TableMeta table,
                                                           SyncContext ctx,
                                                           String qualifiedTable,
                                                           String targetColumn,
                                                           String sourceColumn) {
        if (sourceConn == null
                || ctx.resolveSourceFamily() != DatabaseType.DialectFamily.POSTGRES) {
            return null;
        }
        try {
            String sourceTable = ctx.getSourceDialect().qualify(ctx.getSourceSchema(),
                    table.getName());
            String sourceSequence = SequenceAlignmentService.lookupSequence(sourceConn,
                    sourceTable, sourceColumn, ctx.getSourceSchema(), table.getName());
            if (sourceSequence != null) {
                long[] state = SequenceAlignmentService.readSequenceState(sourceConn,
                        sourceSequence);
                if (state != null) {
                    return postgresIdentityReseedSqlFromSource(qualifiedTable, targetColumn,
                            state[0], state[1] != 0L);
                }
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not read source sequence for {}; using MAX(id) fallback: {}",
                    table.getName(), e.getMessage());
        }
        return null;
    }

    private void executePostgresIdentityReseed(Connection targetConn, String targetTable,
                                               String sql, String detail) {
        try (Statement statement = targetConn.createStatement()) {
            statement.execute(sql);
            if (!targetConn.getAutoCommit()) {
                targetConn.commit();
            }
            log.info("Advanced identity generator for {} {}", targetTable, detail);
        } catch (SQLException | RuntimeException e) {
            log.debug("Identity generator reseed for {} skipped: {}", targetTable, e.toString());
        }
    }

    /**
     * Align the target to the source sequence for same-family PostgreSQL/Kingbase copies.
     *
     * <p>The source sequence is authoritative: an explicit outlier id loaded into the table
     * (for example a snowflake key far above the sequence) must not push the target sequence
     * to that outlier, because the source application itself generates from the sequence.
     * The target's current sequence position is still respected as a lower bound so an
     * already-further target generator is never moved backwards; loaded {@code MAX(id)} is
     * deliberately not part of this floor. {@code is_called=false} is preserved so the very
     * next generated value matches the source's next {@code nextval}.
     */
    static String postgresIdentityReseedSqlFromSource(String qualifiedTable, String column,
                                                       long sourceValue, boolean sourceCalled) {
        String table = qualifiedTable.replace("'", "''");
        String col = column.replace("'", "''");
        String sequence = "pg_get_serial_sequence('" + table + "', '" + col + "')";
        String targetCurrent = "COALESCE(pg_sequence_last_value(" + sequence + "), 0)";
        String called = sourceCalled
                ? "true"
                : "(" + targetCurrent + " >= " + sourceValue + ")";
        return "SELECT setval(" + sequence + ", GREATEST(" + sourceValue + ", "
                + targetCurrent + "), " + called + ") WHERE " + sequence + " IS NOT NULL";
    }

    /**
     * PostgreSQL: pg_get_serial_sequence resolves the sequence of a SERIAL or identity
     * column (null when the column has none). GREATEST against pg_sequence_last_value keeps
     * the generator monotonic: an application transaction that called nextval but has not
     * committed yet has advanced it past MAX(id), and setval back to MAX would reuse ids.
     * The WHERE guard keeps setval from being called with a null regclass on a plain key.
     */
    static String postgresIdentityReseedSql(String qualifiedTable, String column, long maxId) {
        String table = qualifiedTable.replace("'", "''");
        String col = column.replace("'", "''");
        String sequence = "pg_get_serial_sequence('" + table + "', '" + col + "')";
        return "SELECT setval(" + sequence + ", GREATEST(" + Math.max(maxId, 1)
                + ", COALESCE(pg_sequence_last_value(" + sequence + "), 0)), true) WHERE "
                + sequence + " IS NOT NULL";
    }

    /** SQL Server: reseeds a native IDENTITY column; the table name is DBCC's own literal. */
    static String sqlServerIdentityReseedSql(String qualifiedTable, long maxId) {
        return "DBCC CHECKIDENT ('" + qualifiedTable.replace("'", "''") + "', RESEED, "
                + Math.max(maxId, 1) + ")";
    }

    /** The single-column primary key when it is autoincrement, otherwise null. */
    private static ColumnMeta singleAutoIncrementPrimaryKey(TableMeta table) {
        List<String> primaryKeys = table.getPrimaryKeys();
        if (primaryKeys == null || primaryKeys.size() != 1 || table.getColumns() == null) {
            return null;
        }
        String keyColumn = primaryKeys.get(0);
        for (ColumnMeta column : table.getColumns()) {
            if (column.isAutoIncrement() && keyColumn != null
                    && keyColumn.equalsIgnoreCase(column.getName())) {
                return column;
            }
        }
        return null;
    }

    /** @return the column maximum, or -1 when the table is empty. */
    private static long queryMaxValue(Connection conn, String sql) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql);
                ResultSet rs = ps.executeQuery()) {
            if (rs.next()) {
                long value = rs.getLong(1);
                return rs.wasNull() ? -1L : value;
            }
            return -1L;
        }
    }
}
