package com.qqmu.jync.config;

import java.util.LinkedHashMap;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.metadata.MetadataTimeouts;

import lombok.Getter;
import lombok.Setter;

/** Externalized tuning knobs, bound from the {@code sync.*} prefix. */
@ConfigurationProperties(prefix = "sync")
@Getter
@Setter
public class SyncProperties {

    /**
     * A copied YAML snippet with {@code poll-interval: 0} would spin the scheduler and flood
     * the source; zero/negative batch or pool sizes degrade into per-row commits or hung
     * borrows. Clamp once at binding time instead of defending every read site.
     */
    @jakarta.annotation.PostConstruct
    void sanitize() {
        pollInterval = Math.max(100L, pollInterval);
        batchSize = clamp(batchSize, 1, 100_000);
        bulkSegmentRows = clamp(bulkSegmentRows, 100, 100_000);
        fetchSize = clamp(fetchSize, 1, 100_000);
        fullLoadBatchSize = clamp(fullLoadBatchSize, 1, 20_000);
        fullLoadFetchSize = clamp(fullLoadFetchSize, 1, 100_000);
        chunkSize = Math.max(0, chunkSize);
        sameInstanceChunkMaxRows = clamp(sameInstanceChunkMaxRows, 0, 1_000_000);
        sameInstanceChunkTargetBytes = Math.max(0L, sameInstanceChunkTargetBytes);
        fullLoadParallelism = clamp(fullLoadParallelism, 1, 8);
        maxPoolSize = clamp(maxPoolSize, 1, 100);
        metadataSharedInstanceParallelismCap = clamp(
                metadataSharedInstanceParallelismCap, 1, 8);
        smallTableFastPathMaxBytes = Math.max(0L, smallTableFastPathMaxBytes);
        incrementalBulkMinRows = Math.max(0, incrementalBulkMinRows);
        incrementalPgCopyMinRows = Math.max(0, incrementalPgCopyMinRows);
        incrementalParallelMinRows = Math.max(0, incrementalParallelMinRows);
        if (incrementalBulkTargetTypes == null) {
            incrementalBulkTargetTypes = new java.util.LinkedHashSet<>(
                    java.util.Set.of(DatabaseType.DM));
        }
        if (incrementalBulkMinRowsByTarget == null) {
            incrementalBulkMinRowsByTarget = new LinkedHashMap<>();
        }
        incrementalBulkMinRowsByTarget.replaceAll((key, value) ->
                value == null ? 0 : Math.max(0, value));
        if (incrementalParallelMinRowsByTarget == null) {
            incrementalParallelMinRowsByTarget = new LinkedHashMap<>();
        }
        incrementalParallelMinRowsByTarget.replaceAll((key, value) ->
                value == null ? 0 : Math.max(0, value));
        misfireCatchupHours = Math.max(0, Math.min(168, misfireCatchupHours));
        etlPoolSize = clamp(etlPoolSize, 1, 32);
        etl.batchParallelism = clamp(etl.batchParallelism, 1, 8);
        workflowCoordinators = clamp(workflowCoordinators, 1, 16);
        etl.workflowRetryDelayMs = Math.max(0L,
                Math.min(60_000L, etl.workflowRetryDelayMs));
        etl.historyRetentionDays = Math.max(0, etl.historyRetentionDays);
        etl.workflowRetentionDays = Math.max(0, etl.workflowRetentionDays);
        etl.scriptTimeoutSeconds = Math.max(0, Math.min(86_400, etl.scriptTimeoutSeconds));
        etl.httpTimeoutSeconds = Math.max(0, Math.min(86_400, etl.httpTimeoutSeconds));
        cdc.autoEscalateMaxHeapPercent = clamp(cdc.autoEscalateMaxHeapPercent, 10, 50);
        migration.historyRetentionDays = Math.max(0, migration.historyRetentionDays);
        cryptoSuite = "gm".equalsIgnoreCase(cryptoSuite) ? "gm" : "default";
    }

    private static int clamp(int value, int min, int max) {
        return Math.max(min, Math.min(max, value));
    }

    /** Default polling interval in milliseconds. */
    private long pollInterval = 2000L;

    private volatile int maxRetries = 3;

    private volatile int batchSize = 500;

    /**
     * ETL run workers (manual/scheduled tasks and workflow nodes). The default 2 keeps the
     * product-wide "two copies at a time" rule; the queue is bounded separately in
     * {@code EtlSchedulingConfig}.
     */
    private volatile int etlPoolSize = 2;

    /**
     * Workflow coordinator threads. Each coordinator parks while its nodes occupy ETL
     * workers, so this bounds concurrently active DAGs, not nodes; the default 2 matches the
     * historical fixed pool.
     */
    private volatile int workflowCoordinators = 2;

    /**
     * ETL knobs under {@code sync.etl.*}. Nested because the YAML groups them there; a flat
     * field would silently ignore {@code sync.etl.workflow-retry-delay-ms}.
     */
    private final Etl etl = new Etl();

    /** Dedicated-migration knobs under {@code sync.migration.*}. */
    private final Migration migration = new Migration();

    @Getter
    @Setter
    public static class Etl {
        /** Days of task/batch run history kept; 0 disables that store's cleanup. */
        private volatile int historyRetentionDays = 180;
        /** Days of workflow run history kept (node rows follow); 0 disables cleanup. */
        private volatile int workflowRetentionDays = 180;
        /**
         * Delay between a failed workflow node attempt and the next attempt, in milliseconds.
         * 0 retries immediately; clamped to 0..60000 so a typo cannot stall a DAG.
         */
        private volatile long workflowRetryDelayMs = 1000L;
        /**
         * Statement timeout for a SCRIPT workflow node, in seconds; 0 leaves it to the
         * driver. A hung SQL otherwise occupies one of the two ETL workers forever and
         * blocks every later node in that DAG.
         */
        private volatile int scriptTimeoutSeconds = 300;
        /**
         * Timeout for an HTTP workflow node, in seconds; 0 skips the request timeout but
         * the coordinator still waits at most the 60-second safety limit.
         */
        private volatile int httpTimeoutSeconds = 30;

        /**
         * How long a RUNNING workflow may go without node progress before WORKFLOW_STUCK is
         * raised, in milliseconds; 0 disables the check. A long-running single node counts as
         * no progress, so raise this if workflows legitimately run one node for longer.
         */
        private volatile long workflowStuckMs = 30 * 60_000L;

        /**
         * Rows per commit on the APPEND fast paths (PostgreSQL COPY, SQL Server bulk). Those
         * paths are not resumable, so the only price of a larger segment is a larger replay
         * unit after a crash — while the payoff is proportionally fewer commits, COPY calls
         * and metadata progress writes. 0 falls back to {@link SyncProperties#getBatchSize()};
         * clamped to 100..20000.
         */
        private volatile int bulkBatchSize = 2000;

        /**
         * Maximum ETL batch members executed concurrently. Default 1 keeps the historical
         * strictly sequential order; values 2..8 opt into bounded member parallelism with
         * dedicated connection pools. Clamped to 1..8.
         */
        private volatile int batchParallelism = 1;

        public void setBulkBatchSize(int value) {
            this.bulkBatchSize = value <= 0 ? 0 : clamp(value, 100, 20_000);
        }

        public void setBatchParallelism(int value) {
            this.batchParallelism = clamp(value, 1, 8);
        }
    }

    @Getter
    @Setter
    public static class Migration {
        /** Days of dedicated-migration run history kept; 0 disables cleanup. */
        private volatile int historyRetentionDays = 180;
    }

    /**
     * How far back (hours) the schedulers look for a cron firing missed while every instance
     * was down, to run it once at startup — the ETL/migration counterpart of the sync
     * scheduler's fire-and-proceed misfire policy. 0 disables catch-up entirely.
     */
    private volatile int misfireCatchupHours = 24;

    private volatile int fetchSize = 1000;

    /**
     * Socket read timeout (milliseconds) added to MySQL/MariaDB, PostgreSQL and Oracle JDBC
     * URLs so a half-dead connection (NAT drop, target down without RST) fails in bounded time
     * instead of hanging on the OS TCP timeout for minutes. 0 disables it (the default, so
     * existing deployments are unchanged); set e.g. 60000 on WAN links. Must exceed the longest
     * legitimate batch write. Other drivers have no universal property and are left untouched.
     */
    private long jdbcSocketTimeoutMs = 0L;

    /**
     * Oracle JDBC's implicit PreparedStatement cache entries per physical connection. Polling
     * and CDC re-prepare the same window/upsert statements every cycle; a cache avoids the
     * soft parse and the prepare round trip. 200 covers ordinary projects; raise it for a
     * source with hundreds of tables (memory grows with the number of cached statements), and
     * set 0 to disable the cache.
     */
    private int oracleStatementCacheSize = 200;

    /**
     * Rows per JDBC batch for the initial/full load only; the incremental and CDC replay
     * paths keep {@link #batchSize}. A full load has no live traffic to protect the source
     * from and benefits directly from fewer, larger commits, while a two-second incremental
     * window or a replay in front of a busy application does not — the two budgets are
     * therefore deliberately separate knobs.
     */
    private volatile int fullLoadBatchSize = 2000;

    /** Cursor fetch size for the initial/full load only; incremental reads keep {@link #fetchSize}. */
    private volatile int fullLoadFetchSize = 2000;

    /**
     * How often a polling cycle re-reads the full structural metadata (tables, columns,
     * indexes, comments, views, routines). Between reads the previous snapshot is reused;
     * columns/PK are part of it, and row estimates are still refreshed every cycle. A DDL
     * is therefore noticed at the next structural read rather than the next poll. 0 keeps
     * the old every-cycle read.
     */
    private long structureIntervalMs = 60_000L;
    /**
     * Maximum row-count audits one cycle may run, rotated across the table list so every
     * table is eventually audited. Each audit issues a source and a target COUNT(*); a
     * hundred-table project auditing all of them inline stalls the poll. 0 = no cap.
     */
    private int rowCountAuditMaxTablesPerCycle = 20;
    /**
     * Whether an initial full load into an <em>empty</em> target writes plain {@code INSERT}
     * instead of the dialect's upsert ({@code MERGE} on Oracle, {@code ON DUPLICATE KEY
     * UPDATE} on MySQL, {@code ON CONFLICT} on PostgreSQL).
     *
     * <p>Nothing can match on an empty table, so the upsert's match test buys nothing there
     * while costing per-row work that a plain INSERT skips (container benchmark on Oracle,
     * 500k rows at batch 2000: ~84k rows/s MERGE vs ~211k rows/s INSERT). The target is
     * probed once per table load, before the first chunk; a table that already has rows — a
     * resumed load, a re-run without truncate — keeps the idempotent upsert. Target types
     * outside the Oracle/MySQL/PostgreSQL families are untouched.
     */
    private boolean initialLoadInsertFirst = true;

    /**
     * Former name of {@link #initialLoadInsertFirst}, kept so an existing
     * {@code sync.oracle-initial-load-insert-first} setting still binds. Only the setter is
     * needed for relaxed binding; the getter had no callers.
     *
     * @deprecated use {@link #setInitialLoadInsertFirst(boolean)}
     */
    @Deprecated
    public void setOracleInitialLoadInsertFirst(boolean value) {
        this.initialLoadInsertFirst = value;
    }

    /**
     * Rows per keyset chunk of an initial full load; 0 disables chunking.
     *
     * <p>Chunking turns one table-long streamed read into a chain of short bounded reads, each
     * committed and checkpointed on its own, so a crash mid-table costs at most one chunk of
     * re-read work instead of the whole table. Only tables with a primary key can be chunked;
     * keyless tables always keep the single streamed read.
     */
    private volatile int chunkSize = 100_000;

    /**
     * When every selected table has a reliable row estimate, process smaller tables first
     * while preserving foreign-key waves. This does not change total work; it lets the
     * project page show completed tables earlier and keeps a single huge table from making
     * the whole baseline look stuck. Without estimates the historical dependency order is
     * kept.
     */
    private boolean smallTablesFirst = true;

    /**
     * Upper bound on the estimated bytes a single chunk may carry during a full load.
     * Tables with wide rows or LOB columns get a smaller row count than {@link #chunkSize}
     * so one chunk cannot become a multi-gigabyte stream that outlives the driver/socket
     * timeouts. The configured {@code chunk-size} remains the maximum; this only reduces it.
     */
    private volatile long chunkTargetBytes = 64L * 1024 * 1024;

    /** Floor for the adaptive chunk size so metadata estimates cannot create tiny pages. */
    private volatile int minAdaptiveChunkSize = 1000;

    /** Set false to use {@link #chunkSize} verbatim for every table. */
    private volatile boolean adaptiveChunkSize = true;

    /**
     * Row ceiling for one same-instance server-side full-load page ({@code INSERT ... SELECT
     * ... LIMIT n RETURNING}). A single server-side statement holds target locks and cannot
     * observe cancellation or lease checks until it returns, so chunked pages are kept short
     * even when the table is narrow. 0 disables the row cap.
     */
    private volatile int sameInstanceChunkMaxRows = 20_000;

    /**
     * Estimated-byte ceiling for one same-instance server-side full-load page. Wide-row/LOB
     * tables are reduced to fit; unlike the general adaptive floor this cap is allowed to go
     * down to one row so a huge row cannot create one multi-second lock-holding statement.
     * 0 disables the byte cap.
     */
    private volatile long sameInstanceChunkTargetBytes = 32L * 1024 * 1024;

    /**
     * Worker threads for one chunked initial full load; 1 keeps the load fully sequential.
     *
     * <p>Parallel workers split the primary-key span into disjoint ranges (MIN/MAX bounds)
     * and copy them concurrently; requires a single-column integer PK, other tables stay
     * sequential. Each worker borrows its own source/target connection per chunk, so the
     * effective concurrency is also bounded by {@link #maxPoolSize} — parallelism beyond the
     * pool size simply queues on it. Values above 8 are clamped.
     *
     * <p>Default 2 is the balanced setting: the container benchmark (500k-row Oracle table)
     * measured ~117k rows/s at 1 worker, ~184k at 2 and ~216k at 4 (+18% for the last step).
     * Set it to 1 when the databases are shared with live traffic, or raise it for a
     * dedicated pair of servers.
     */
    private int fullLoadParallelism = 4;

    /**
     * Maximum number of tables the data phase may process concurrently.
     *
     * <p>Default 1 preserves the historical table-by-table order. Values above 1 are
     * deliberately opt-in: they multiply source/target load and are bounded by the shared
     * connection pools. Tables are grouped into foreign-key waves first, so a child table
     * never starts before the parent table it references has finished. The per-table
     * {@link #fullLoadParallelism} still applies inside each table.
     */
    private int maxConcurrentTables = 2;

    /**
     * Tables whose source-side approximate row count is at or below this skip keyset
     * chunking and run as one streamed read: sampling plus per-chunk checkpoint writes
     * cost more than the mid-table resume they buy at these sizes. A retried small table
     * reloads whole and the idempotent upserts absorb it. 0 disables the fast path.
     */
    private volatile long smallTableFastPathRows = 50_000L;

    /**
     * Second small-table-fast-path guard: estimated table bytes at or below this still take
     * the single-stream path; a wide-row/LOB table above it is chunked/parallelized even when
     * its row count is under {@link #smallTableFastPathRows}. 0 disables the byte check.
     */
    private volatile long smallTableFastPathMaxBytes = 256L * 1024 * 1024;

    /**
     * Whether a newly created table's non-unique secondary indexes wait until its initial
     * full load has committed before they are built.
     *
     * <p>Maintaining them row by row during the load roughly doubled its duration in the
     * container benchmark (500k rows, two secondary indexes: 11.1s with the indexes versus
     * 5.9s without; building both afterwards took 0.5s). The primary key — part of
     * {@code CREATE TABLE} — and unique indexes are always created immediately: the upsert
     * needs the PK, and a unique index must reject duplicate source rows as they arrive, not
     * at the end of the load. Structure-only projects, where no data load follows, also keep
     * creating every index up front.
     */
    private boolean deferSecondaryIndexes = true;

    /**
     * Opt-in extension of {@link #deferSecondaryIndexes}: also defer UNIQUE secondary indexes
     * until the initial full load has committed. Default false: uniqueness must normally hold
     * from the first row, so a duplicate source row is caught during the load instead of
     * after it. Enable only when the source is known unique and the target table is empty
     * (for example a dropped baseline target); if source duplicates exist, the post-load
     * index build fails, is logged and queued for retry, and the unique index is not created.
     */
    private boolean deferUniqueIndexesBaseline = false;

    /**
     * Slack subtracted from the timestamp high-watermark before it is persisted.
     *
     * <p>A row's timestamp is assigned when the statement runs, but the row only becomes
     * visible to us at commit. A transaction that started before our read but commits
     * after it would otherwise be permanently skipped, since its timestamp is below the
     * watermark we saved. Rewinding the watermark by this margin makes such rows be
     * re-read on the following poll. The overlap re-delivers a few already-synced rows,
     * which the idempotent upsert absorbs harmlessly.
     */
    private long safetyLagMs = 1000L;
    /**
     * A keyed table whose incremental window re-read more rows than this skips the safety-lag
     * rewind for that cycle (the watermark is persisted as-is), breaking the endless re-read
     * of a dense boundary second. 0 disables the cap. Late commits in that window then rely
     * on the row-count audit.
     */
    private long safetyLagMaxRows = 1_000_000L;

    /**
     * Keyed tables stop adding {@code OR cursor IS NULL} once the cursor column holds more
     * NULL rows than this (probed once per table): those rows were delivered when they were
     * written; re-reading millions of them every poll is worse than leaving new NULL-cursor
     * rows to a full reload. 0 (the default) removes the cap: dropping NULL-cursor rows
     * from the window is silent data loss, so the cap is opt-in.
     */
    private long nullCursorMaxRows = 0L;

    /**
     * How often the incremental window performs a FULL rescan of NULL-cursor rows (updates
     * to already-delivered rows, and inserts whose key is not above the last covered key).
     * Between rescans only NULL rows with a single comparable primary key above the last
     * covered key are read, so a table of permanent NULLs no longer costs a full NULL scan
     * every poll. 0 restores the every-poll full rescan. The state is in memory: a restart
     * begins with a full scan.
     */
    private long nullCursorRefreshMs = 60_000L;

    /** Tables without a usable cursor column are full-compared only below this row count. */
    private long fullCompareMaxRows = 20000L;

    /**
     * Row-count ceiling for chunked deletion comparison; {@code 0} keeps it off.
     *
     * <p>Above {@link #fullCompareMaxRows}, detecting source-side deletes used to stop: the
     * comparison held every key of both sides in memory. The chunked path holds one page of
     * target keys at a time instead, so the ceiling is the cost the operator accepts rather
     * than the heap's: each cycle scans the whole target table and asks the source about
     * every key it finds. That is one extra full scan per table per cycle, hence off by
     * default — a version upgrade must not silently start scanning million-row tables.
     */
    private long deleteCompareMaxRows = 0L;

    /**
     * Maximum size of each per-database connection pool.
     *
     * <p>A running cycle borrows only one connection per side, but the pool must also absorb
     * the on-demand "sync now", the admin UI and concurrent test connections. A hard-coded
     * value of 10 per database multiplied across many configured databases could exhaust a
     * database server's connection limit, hence the externalized, smaller default.
     */
    private int maxPoolSize = 5;

    /**
     * Parallelism ceiling when the source or target shares the metadata database instance.
     * Default 2 protects the metadata store from a full-load saturation storm; operators who
     * deliberately co-locate on a large instance may raise it, trading metadata availability
     * for faster baselines. Clamped to 1..8.
     */
    private int metadataSharedInstanceParallelismCap =
            com.qqmu.jync.util.MetadataStoreEndpoint.SHARED_INSTANCE_PARALLELISM_CAP;

    /**
     * How long a cycle waits for a shared pool to free a seat before deferring to its next
     * fire.
     *
     * <p>Two tasks on one connection configuration share one pool. A parallelism-4 full load
     * holds every seat at each chunk boundary, so the second task's borrow used to block for
     * Hikari's fifteen-second timeout and fail the whole cycle with an ERROR row. Waiting a
     * little turns that into a queue; if the seat still does not come, the round is deferred
     * — nothing attempted, no failure recorded, retried on the next fire. 0 defers at once
     * when the pool is already full.
     */
    private long poolWaitMs = 10_000L;

    /** Lifetime of a per-project sync lock, after which a crashed owner's lock is stealable. */
    private long lockTtlMs = 300_000L;

    /**
     * How long a polling cycle may go without reporting progress (a committed batch, a
     * finished table) before the lock watchdog warns that it is wedged.
     *
     * <p>A fire whose execution never returns freezes its Quartz trigger
     * ({@code @DisallowConcurrentExecution} keeps it out of the time wheel), so the project
     * silently stops firing while the page keeps showing a next-run time in the past.
     * Waiting does not recover from that; a restart does. 30 minutes is well above the
     * 5-minute statement timeout and any single legitimately slow chunk, so the warning is
     * about a wedge, not a big table. 0 disables the warning and the page's stuck hint.
     *
     * <p>The log warning is emitted by the lock watchdog, which stops renewing after ten
     * lock TTLs (50 minutes with the default 5-minute TTL); a threshold above that would
     * never be reached by a watchdog tick. The page hint does not depend on the watchdog,
     * so it still reports the configured value.
     */
    private long stuckThresholdMs = 30 * 60_000L;

    /**
     * Shortest gap between two row-count audits of the same table; 0 disables the audit.
     *
     * <p>The audit verifies that every source row the cursor claims to have delivered is
     * actually present in the target, and it costs one {@code COUNT(*)} per side. On InnoDB
     * that is a full index scan, so it must not run on every poll of a two-second cycle.
     */
    private long rowCountAuditIntervalMs = 60_000L;

    /**
     * Total timeout shared by both sides of one exact row-count background job. Five hundred
     * million rows can exceed the old 15-second browser budget by minutes; a single budget
     * prevents a slow source plus a slow target from doubling the wait. 0 is rejected because
     * an unbounded COUNT(*) would occupy a job thread indefinitely.
     */
    private int rowCountJobTimeoutSeconds = 600;

    /**
     * Shortest gap between two content audits of the same table; {@code 0} disables the audit.
     *
     * <p>Row-count auditing only proves that the target has at least as many rows as the
     * source delivered. A content audit samples keys across the synced range and compares the
     * projected values column by column, so a row updated in place at the source but never
     * re-delivered — the blind spot of an identity cursor — shows up as a mismatch. It reads
     * two small key sets, not the whole table, but it still costs a sampling query and two
     * point reads per audited table.
     */
    private long contentAuditIntervalMs = 15 * 60_000L;

    /** Keys sampled per content audit; clamped to 2..200. */
    private int contentAuditSampleSize = 50;

    /** Source row estimate above which a table is skipped by the content audit; 0 disables it. */
    private long contentAuditMaxRows = 2_000_000L;

    /** Tables audited per sync cycle; 0 removes the cap. */
    private int contentAuditMaxTablesPerCycle = 1;

    /** Statement timeout for each content-audit query, in seconds. */
    private int contentAuditTimeoutSeconds = 60;

    /**
     * Size at which the bookkeeping {@code COUNT(*)} probes stop running when the cursor
     * column is not indexed; {@code 0} keeps every probe running.
     *
     * <p>The NULL-cursor probe and the row-count audit bound their counts by the cursor
     * column, which is only cheap when an index leads with that column. Over a large
     * unindexed table the same statement scans every row each cycle — a slow query whose
     * timeout, on MySQL, also retires the pooled connection. Past this ceiling the probe is
     * skipped with one log line; the data sync itself is unaffected.
     *
     * <p>The same ceiling decides when the run advises creating an index on an unindexed
     * cursor column — once per table, at the first incremental read. 0 turns both off.
     */
    private long maxUnindexedScanRows = 1_000_000L;

    /**
     * Largest drift the audit repairs by key before falling back to clearing the cursor and
     * reloading the whole table; 0 disables the targeted repair (every drift reloads).
     *
     * <p>A shortfall this small is a backfilled row or two: walking the key range and
     * upserting just those rows costs a fraction of a full reload and leaves the cursor — and
     * with it the incremental position — untouched. A gap this wide means the table needs
     * rebuilding anyway, and diffing further would cost more than the reload it replaces.
     */
    private int rowCountRepairMaxRows = 1_000;

    /**
     * How long a data-plane statement may run before the driver aborts it.
     *
     * <p>Without a bound, a locked table or a broken network stack parks the sync worker (and the
     * Quartz thread it runs on) indefinitely. 0 disables the timeout for drivers that do not
     * support it.
     */
    private int queryTimeoutSeconds = 300;

    /**
     * How long the two reads whose duration scales with the table may run: the high-watermark
     * {@code MAX(cursor)} and the window {@code SELECT *}.
     *
     * <p>{@link #queryTimeoutSeconds} is sized for the short statements around the copy. On
     * MySQL Connector/J its expiry cancels the statement <em>and</em> HikariCP evicts the
     * connection ("Statement cancelled due to timeout or client request", then "Connection is
     * closed" for every later table of the cycle), so a copy that legitimately needs longer
     * than the short-statement budget must not be aborted for it. 0 removes the bound; the
     * driver and the socket keep their own timeouts.
     */
    private int copyTimeoutSeconds = 1800;

    /** Same bound for short metadata enumeration queries, which have no reason to run for minutes. */
    private int metadataQueryTimeoutSeconds = 60;

    /**
     * Upper bound on waiting for in-flight sync cycles during application shutdown.
     *
     * <p>Shutdown gives running cycles this long to finish; cycles still executing afterwards
     * are abandoned (the scheduler shuts without waiting, and the database rolls back any
     * open batch). 0 skips the wait. The bound exists because waiting unconditionally makes a
     * stuck cycle (up to the data-plane timeout, or a wedged driver) hang process shutdown.
     */
    private long shutdownWaitMs = 20_000L;

    /** Built-in crypto password. Deliberately still the pre-rename (SyncTool) literal — see the NOTE in application.yml. */
    public static final String DEFAULT_CRYPTO_PASSWORD = "synctool-default-key-change-me";

    public static final String DEFAULT_CRYPTO_SALT = "5c0744940b5c369b";

    /**
     * 存储加密与摘要套件：{@code default}（AES-256-GCM / SHA-256）或 {@code gm}
     * （SM4-GCM / SM3）。只影响新写入；存量 {@code enc:} 值按前缀自行识别，两种套件下都能读。
     */
    private String cryptoSuite = "default";
    /**
     * PG 族基线写入走 COPY 快路径（仅原生 PostgreSQL / KingbaseES 预置、首趟 INSERT 捷径、
     * 有主键时）；COPY 段失败自动回落批量 upsert，逐行错误粒度不丢。关闭即全走批量。
     *
     * <p>流式大字段不再禁用 COPY：渲染 CSV 时按 {@link #pgCopyStreamLobMaxBytes} 逐个
     * 物化（可重放值读落盘文件，一次性值直接读源流）；超过上限的值落盘后让该表余下的
     * 行回落到批量 upsert，值仍可重放读取。
     */
    private boolean pgCopyBaseline = true;

    /**
     * Enables same-instance server-side full loads when source and target share one database
     * instance: PostgreSQL/Kingbase direct INSERT ... SELECT ... RETURNING, SQL Server
     * INSERT/MERGE ... OUTPUT, and staged INSERT ... SELECT for Oracle/DM/Yashan, MySQL-family
     * and other PostgreSQL-family products. Disable to force COPY or the standard writer for
     * diagnostics.
     */
    private boolean sameInstanceServerBaseline = true;

    /**
     * COPY 渲染 CSV 时单个流式值允许物化的最大字节数（TEXT 按字符计）。超过上限的值
     * 不会为了让 COPY 成功而整块读进堆内存：当前批次余下的行走批量 upsert，继续用可
     * 重放的落盘值写入。0 表示流式字段一律不物化（等价于旧行为，只对大字段表回落批量）。
     */
    private long pgCopyStreamLobMaxBytes = 8L * 1024 * 1024;

    /**
     * 一个 COPY 段渲染出的 CSV 字节数达到该值就提前提交，而不只按行数（批次大小）切段。
     * 宽行/大字段表若按行数切段，单个段的堆内存可能远超预期；按字节切段把它压回配置
     * 范围。0 表示只按批次大小切段（旧行为）。
     */
    private long pgCopySegmentBytes = 64L * 1024 * 1024;

    /**
     * Rows a COPY/BulkCopy/LOAD DATA segment may buffer before it is flushed. Bulk writers
     * commit at the byte limit (64 MB) or this row count, whichever comes first; the
     * row-wise upsert keeps {@code full-load-batch-size} (2000). A bulk segment that falls
     * back to the upsert is re-batched at the smaller apply size, so SQL Server's
     * 2100-parameter limit is never exceeded.
     */
    private int bulkSegmentRows = 20_000;
    /**
     * SQL Server 基线走 SQLServerBulkCopy 快路径（与 PG COPY 同口径：首趟 INSERT 捷径、
     * 有主键）；段失败回落批量 upsert。关闭即全走批量。
     *
     * <p>流式大字段不再禁用 BulkCopy：值先按 {@link #mssqlBulkStreamLobMaxBytes} 物化
     * （可重放值读落盘文件，一次性值直接读源流）；超过上限的值落盘后让该表余下的行回落
     * 到批量 upsert。
     */
    private boolean mssqlBulkBaseline = true;

    /**
     * MySQL-family full-load fast path: render rows to a local TSV and issue one
     * {@code LOAD DATA LOCAL INFILE}. Used only for an empty write target (real first load
     * or the staging table); the client URL must allow local infile (presets do) and the
     * server must have {@code local_infile=ON}. Any failure automatically falls back to the
     * ordinary batched INSERT for the rest of the table. Disable to force the batch path.
     *
     * <p>流式大字段不再禁用 LOAD DATA：渲染 TSV 时按
     * {@link #mysqlLoadDataStreamLobMaxBytes} 逐个物化（可重放值读落盘文件，一次性值
     * 直接读源流），超限值落盘后该表余下行走批量 INSERT。
     */
    private boolean mysqlLoadDataBaseline = true;

    /**
     * LOAD DATA 渲染 TSV 时单个流式值最多物化多少字节（TEXT 按字符计）。与 COPY /
     * BulkCopy 同一口径：可重放值读落盘文件、一次性值直接读源流；超过上限的值落盘后
     * 该表余下的行回落到批量 INSERT。0 = 流式字段一律不物化，含流式字段的表不进入
     * LOAD DATA（旧行为）。
     */
    private long mysqlLoadDataStreamLobMaxBytes = 8L * 1024 * 1024;

    /**
     * LOAD DATA 段缓冲累计到该字节数就提前提交（除批次行数外的第二道切段条件），与
     * {@link #pgCopySegmentBytes}/{@link #mssqlBulkSegmentBytes} 同口径。此前借用
     * {@code sync.lob.batch-max-bytes}（默认 16 MB），运维为限制 CDC 事务内存调小它时
     * 会连带把全量切成小段。0 = 只按批次行数切段。
     */
    private long mysqlLoadDataSegmentBytes = 64L * 1024 * 1024;

    /**
     * 首次全量装载期间临时删除目标表的非唯一索引，装载结束后按原定义重建（v2.8.0，
     * 仅 PostgreSQL / KingbaseES 目标）。大表逐行维护二级索引是基线的主要开销之一；
     * 唯一/主键/排他索引和分区表不动，保证装载期间约束语义不变（表达式索引由
     * {@code pg_get_indexdef} 原样重建，可以处理）。
     * 默认关闭：重建失败会把索引留在删除状态，日志给出可直接执行的
     * {@code CREATE INDEX} 原文，但仍需要人工介入。
     */
    private boolean fullLoadDropIndexes = false;

    /** BulkCopy 单个流式值最多物化多少字节（TEXT 按字符计）；0 = 流式字段一律不物化。 */
    private long mssqlBulkStreamLobMaxBytes = 8L * 1024 * 1024;

    /** BulkCopy 段缓冲累计到该字节数就提前提交；0 = 只按批次行数切段。 */
    private long mssqlBulkSegmentBytes = 64L * 1024 * 1024;

    /**
     * 非空目标的全量装载走「暂存表 + 集合合并」（v2.8.0）。默认开启：
     * 目标非空时不再逐行 upsert，而是把本段写入暂存表，再用一条集合语句合并进目标。
     * 目标没有 CREATE/DROP 权限或暂存 DDL 失败时自动回落到原有批量 upsert（负缓存
     * 5 分钟）；估算行数低于 {@link #bulkMergeMinRows} 的小表仍走批量 upsert。
     */
    private boolean bulkMergeBaseline = true;

    /** 表估算行数低于该值时仍走批量 upsert，不为小表建暂存表；0 = 不做行数门槛。 */
    private long bulkMergeMinRows = 1_000L;

    /**
     * Minimum row count in an incremental polling window before the window is loaded
     * through a private staging table and merged set-wise. Small polling windows keep the
     * ordinary batched upsert. 0 disables incremental bundling.
     *
     * <p>Local throughput benchmarks showed staging is consistently faster on DM (2-7x at
     * 1k-20k rows) but slower on most other targets for insert-heavy windows (staging adds a
     * second write plus merge); therefore only DM is enabled by default and other targets
     * opt in through {@link #incrementalBulkTargetTypes} after their own measurements.
     */
    private volatile int incrementalBulkMinRows = 1_000;

    /**
     * Target database types allowed to use incremental staging bulk. Defaults to DM only;
     * other presets (POSTGRESQL, KINGBASE, MYSQL, SQLSERVER, ORACLE, YASHANDB, ...) can be
     * added explicitly when their workload benefits.
     */
    private java.util.Set<DatabaseType> incrementalBulkTargetTypes =
            new java.util.LinkedHashSet<>(java.util.Set.of(DatabaseType.DM));

    /**
     * Per-target threshold overrides for incremental staging bulk, keyed by
     * {@link DatabaseType} name. A value overrides both the global threshold and the
     * target-types list; 0 disables that target.
     */
    private volatile Map<String, Integer> incrementalBulkMinRowsByTarget =
            new LinkedHashMap<>();

    /**
     * Minimum row count in an incremental polling window before PostgreSQL/Kingbase targets
     * use source COPY OUT -> target COPY IN into a private staging table + guarded merge
     * (cross-server same-family fast path). 0 disables this path.
     */
    private volatile int incrementalPgCopyMinRows = 1_000;

    /**
     * Opt-in minimum incremental window row count before a numeric-leading-PK table splits
     * the window into PK ranges and copies them with parallel workers. 0 disables parallel
     * incremental windows; the connected pool and full-load parallelism bound the workers.
     */
    private volatile int incrementalParallelMinRows = 0;

    /**
     * Per-target overrides for the parallel incremental threshold, keyed by
     * {@link DatabaseType} name. A missing key falls back to
     * {@link #incrementalParallelMinRows}; 0 disables parallel windows for that target.
     */
    private volatile Map<String, Integer> incrementalParallelMinRowsByTarget =
            new LinkedHashMap<>();

    /** Effective incremental staging-bulk row threshold for one target type; 0 disables it. */
    public int incrementalBulkMinRowsFor(DatabaseType type) {
        if (type == null) {
            return 0;
        }
        if (incrementalBulkMinRowsByTarget != null) {
            Integer per = incrementalBulkMinRowsByTarget.get(type.name());
            if (per == null) {
                per = incrementalBulkMinRowsByTarget.get(type.name().toLowerCase(java.util.Locale.ROOT));
            }
            if (per != null) {
                return Math.max(0, per);
            }
        }
        if (incrementalBulkTargetTypes != null && incrementalBulkTargetTypes.contains(type)) {
            return Math.max(0, incrementalBulkMinRows);
        }
        return 0;
    }
    /** Effective parallel incremental row threshold for one target type; 0 disables it. */
    public int incrementalParallelMinRowsFor(DatabaseType type) {
        if (type == null) {
            return 0;
        }
        if (incrementalParallelMinRowsByTarget != null) {
            Integer per = incrementalParallelMinRowsByTarget.get(type.name());
            if (per == null) {
                per = incrementalParallelMinRowsByTarget.get(
                        type.name().toLowerCase(java.util.Locale.ROOT));
            }
            if (per != null) {
                return Math.max(0, per);
            }
        }
        return Math.max(0, incrementalParallelMinRows);
    }

    /**
     * Oracle 基线的首趟 INSERT 捷径附加 /*+ APPEND_VALUES *&#47; 直接路径提示（仅原生
     * Oracle 预置、有主键）：绕过缓冲区缓存直写高水位线之上，大表基线可快数倍。提示是
     * 建议性的，不适用时优化器自动忽略；但直接路径会跳过 INSERT 触发器并在提交前持有
     * 表级排他锁——目标表带触发器的场景应关闭本项。达梦虽同族但语义不同，不套用。
     */
    private boolean oracleDirectPathBaseline = true;

    private String cryptoPassword = DEFAULT_CRYPTO_PASSWORD;

    private String cryptoSalt = DEFAULT_CRYPTO_SALT;

    /** Days of change-log history to keep; 0 disables pruning. */
    private int changeLogRetentionDays = 180;

    /**
     * Days of audit history kept before the hourly pruner trims it. The audit trail is read
     * far more often than it is written during investigations, so it defaults to the same
     * long window as the change log; zero or less disables the cleanup.
     */
    private int auditRetentionDays = 180;

    /** Pushes the configured metadata timeout to readers once binding is done. */
    @jakarta.annotation.PostConstruct
    void configureMetadataTimeouts() {
        MetadataTimeouts.configure(metadataQueryTimeoutSeconds);
    }

    private final Ai ai = new Ai();

    /**
     * AI-assisted conversion settings.
     *
     * <p>This is the only part of the tool that can talk to anything outside the two databases.
     * It stays inert until a provider is configured and enabled, so a stock install still makes
     * no outbound request. Setting {@code sync.ai.enabled=false} removes the feature entirely --
     * menu and endpoints -- which is the clean way to lock down an air-gapped deployment.
     */
    @Getter
    @Setter
    public static class Ai {
        private boolean enabled = true;

        /**
         * 每日运维摘要：用已启用的 AI 端点把过去 24 小时的同步 / 告警概况写成一段摘要，
         * 推送到已配置的 Webhook / 邮件通道。默认关闭；需要 AI 端点已配置并启用。
         */
        private boolean digestEnabled = false;

        /** 摘要的 cron（Spring 六段：秒 分 时 日 月 周），默认每天 09:30。 */
        private String digestCron = "0 30 9 * * *";

        /** cron 与「今天」判定共用的时区；Docker 默认 UTC，配错会让摘要按 UTC 发出。 */
        private String digestZone = "Asia/Shanghai";

        /**
         * 钉钉机器人接入（只读问答）：接收钉钉「机器人接收消息」回调，验签后把问题交给
         * AI 助手（只读工具集）并把答案回发到会话。默认关闭；需要公网可达的回调地址。
         */
        private final Bridge bridge = new Bridge();
    }

    /** 钉钉机器人接入配置，绑定 {@code sync.ai.bridge.*}。 */
    @Getter
    @Setter
    public static class Bridge {
        private boolean enabled = false;

        /** 钉钉应用机器人 / 群机器人的凭证；appSecret 用于回调签名校验。 */
        private String appKey = "";
        private String appSecret = "";

        /**
         * 允许提问的会话/提问人白名单（conversationId 或 senderStaffId，逗号分隔）。
         * 留空表示全部拒绝——回调地址一旦公开，任何人都能触发 AI 调用，必须显式放行。
         */
        private String allowedConversations = "";

        /** 每个会话每分钟最多几条问题（AI 调用有成本，也是防刷的第一道闸）。 */
        private int rateLimitPerMinute = 6;

        /** 飞书机器人（只读问答）接入配置，绑定 {@code sync.ai.bridge.feishu.*}。 */
        private final Feishu feishu = new Feishu();

        @Getter
        @Setter
        public static class Feishu {
            private boolean enabled = false;
            /** 飞书自建应用凭证；tenant_access_token 用于调用消息接口回复。 */
            private String appId = "";
            private String appSecret = "";
            /** 事件订阅 Verification Token；配置 Encrypt Key 时用于解密与签名校验。 */
            private String verificationToken = "";
            private String encryptKey = "";
            /** 允许提问的 chat_id / open_id / user_id 列表（逗号分隔）；留空拒绝全部。 */
            private String allowedConversations = "";
            private int rateLimitPerMinute = 6;
        }
    }

    /** Multi-instance visibility and lifecycle. Bound from {@code sync.cluster.*}. */
    private final Cluster cluster = new Cluster();

    /**
     * Multi-instance visibility and lifecycle. Registration is opt-in: the switch lives in the
     * shared metadata store and can be turned on from 集群管理, or pinned by
     * {@code sync.cluster.enabled}. Execution is always arbitrated by the database leases,
     * independent of this switch. See docs/deploy-cluster.md.
     */
    @Getter
    @Setter
    public static class Cluster {
        /** Heartbeat interval; a node silent for three intervals is shown as offline. */
        private long heartbeatMs = 10_000L;

        /**
         * Shared secret for the loopback drain endpoint a Kubernetes preStop hook calls.
         * Blank disables the endpoint (the authenticated page button still works). The token
         * doubles as the CSRF defence: a browser on the node cannot read the pod's secret.
         */
        private String drainToken = "";

        /**
         * Store HTTP sessions in the metadata database (Spring Session JDBC) so a user can
         * move between instances without re-logging in. Off by default: a single instance
         * needs no table, and the schema lives in the shared metadata store. Table creation
         * is serialized by the app itself; see SharedSessionConfig.
         */
        private boolean sharedSessions = false;
    }

    private final Lob lob = new Lob();

    /**
     * Streaming and spill thresholds for LOBs.
     *
     * <p>Streaming is on by default; a project that wants 1.7.7 behavior verbatim sets
     * {@code sync.lob.streaming-enabled=false}. The inline threshold is deliberately well
     * above the size of an ordinary VARCHAR/TEXT value so bulk loads keep batching.
     */
    @Getter
    @Setter
    public static class Lob {
        /** Master switch: turn off to read every LOB with getString/getBytes as before. */
        private boolean streamingEnabled = true;
        /** Values at or below this size are materialized on the heap. */
        private long inlineMaxBytes = 65_536L;
        /** Values above this size spill to disk while a CDC transaction is buffered. */
        private long cdcSpillThresholdBytes = 1_048_576L;
        /** Approximate heap budget for one JDBC batch; 0 disables the byte check. */
        private long batchMaxBytes = 16_777_216L;
        /** Ceiling for columns that must be materialized (PK, cursor, cleansed). */
        private long forceInlineMaxBytes = 1_048_576L;
        /** Directory for spilled values; created on demand. */
        private String spillDir = java.nio.file.Paths.get(
                System.getProperty("java.io.tmpdir"), "jync-lob").toString();
        /** Disk cap for one spill session; 0 means unlimited. */
        private long spillMaxBytes = 1_073_741_824L;
        /** Temp files older than this are removed at startup. */
        private long spillRetentionHours = 24L;
        /** PostgreSQL/openGauss sources: keep a read transaction open for streamed reads. */
        private boolean enableSourceStreaming = true;
        /** Bind an empty string into an Oracle CLOB target as an empty non-null CLOB. */
        private boolean oracleEmptyStringAsEmptyClob = true;
        /** Interval for LOB statistics logs and throttled warnings. */
        private long metricsLogIntervalMs = 60_000L;
    }

    /** One-source-many-targets transport settings. Bound from {@code sync.fanout.*}. */
    private final Fanout fanout = new Fanout();

    /**
     * Where the fan-out capture puts events between the source stream and the target workers.
     *
     * <p>{@code SPOOL} is the default: per-target append-only files beside the metadata
     * store, no external dependency. {@code REDIS} uses one Redis Stream per project and one
     * consumer group per target — useful when the spool directory is not shared or when the
     * operator already runs Redis. Both are at-least-once; rows are idempotent upserts.
     */
    @Getter
    @Setter
    public static class Fanout {

        public enum Transport {
            SPOOL, REDIS
        }

        private Transport transport = Transport.SPOOL;

        /** Redis URI for the REDIS transport; ignored for SPOOL. */
        private String redisUri = "redis://127.0.0.1:6379/0";

        /**
         * Total targets allowed on one fan-out project (primary included), 2..100.
         * Administrator-adjustable through the system-tuning knobs when a deployment
         * genuinely needs more than the default twenty.
         */
        private int maxTargets = 20;

        /**
         * Optional Redis Stream MAXLEN for the REDIS transport. 0 (default) never trims.
         * Enabling it trades durability for disk: an event older than the cap can be removed
         * before its slowest target consumed it, and the target will silently miss it.
         * Operators must size it above the slowest target's backlog and monitor XINFO.
         */
        private long redisMaxLen = 0L;
    }

    /** MySQL binlog CDC settings (v1.5.0, task book 阶段 B). Bound from {@code sync.cdc.*}. */
    private final Cdc cdc = new Cdc();

    /** The CDC apply batch size, with the hand-built-context fallback documented on the field. */
    public int cdcApplyBatchSize() {
        return cdc.getApplyBatchSize();
    }

    @Getter
    @Setter
    public static class Cdc {
        /** Initial reconnect delay after a dropped binlog stream; doubles up to the max. */
        private long reconnectBackoffMs = 1_000L;
        /** Cap for the exponential reconnect backoff (task book B7: 1s → 60s). */
        private long reconnectBackoffMaxMs = 60_000L;
        /**
         * Rows per JDBC batch when one CDC transaction is applied to the target, for every
         * engine (binlog / LogMiner / PG logical / SQL Server / YStream). Larger batches
         * amortize round trips — the drivers fold them into multi-row statements via
         * {@code reWriteBatchedInserts} / {@code rewriteBatchedStatements} — while the
         * transaction buffer and its byte budget still bound memory. 0 falls back to
         * {@code sync.batch-size}.
         */
        private int applyBatchSize = 2_000;
        /**
         * Reuse one target JDBC connection for the whole CDC consumer run instead of
         * borrowing one per source transaction. On by default: the connection is held
         * until the consumer stops, and a broken connection is reopened on the next
         * transaction.
         */
        private boolean jdbcScopedConnection = true;
        /**
         * Apply one CDC transaction's independent tables concurrently on a small worker pool
         * of JDBC target connections. The source replication slot and position stay single
         * (single slot, single commit barrier), so this improves target-side throughput
         * without multiplying WAL decoding. Small/single-table transactions stay on one
         * connection, and a failed parallel attempt retries sequentially. Workers above the
         * target pool capacity fall back to sequential execution. Default is conservative
         * (two workers); raise {@link #jdbcParallelApplyWorkers} only with pool headroom.
         */
        private boolean jdbcParallelApply = true;
        /** Worker connections for {@link #jdbcParallelApply}; clamped to 1..8. */
        private int jdbcParallelApplyWorkers = 2;
        /**
         * Pause per-table parallel CDC apply for this many milliseconds after two
         * consecutive sequential fallbacks; 0 disables the cooldown. Correctness is
         * unaffected (sequential is the baseline path); this avoids retrying a failing
         * parallel layout before every transaction.
         */
        private long jdbcParallelApplyCooldownMs = 60_000L;
        /**
         * Ceiling for the idle-poll ladder on session-per-cycle engines (PG polling, SQL
         * Server CDC, YStream): an empty healthy cycle doubles the wait up to this value,
         * and any drained cycle returns to immediate polling. 0 disables the ladder (each
         * empty cycle keeps the configured/project idle-poll). LogMiner always uses its
         * own ladder.
         */
        private long idleBackoffMaxMs = 0L;
        /**
         * MySQL binlog: fold several source transactions into one target commit (default on).
         * Rows are folded by primary key across transactions (later operation wins) and
         * applied once at flush; a transaction carrying a spilled LOB is applied directly
         * after the rows folded so far. The target transaction is opened on the first
         * buffered transaction and committed when the group reaches its transaction/row
         * limit or the flush interval elapses. Untracked/empty transactions are skipped
         * while a group is open; the group's own final mark still covers exactly what it
         * commits, so a replay never skips rows.
         */
        private boolean mysqlGroupCommit = true;
        /** Source transactions per group before an immediate commit. */
        private int mysqlGroupCommitTransactions = 16;
        /** Rows per group before an immediate commit; 0 disables the row bound. */
        private long mysqlGroupCommitMaxRows = 20_000L;
        /** Maximum time a buffered group may wait before the timer commits it. */
        private long mysqlGroupCommitFlushMs = 200L;
        /**
         * Base for the fake replica server id this tool presents to the source.
         * Effective id = serverIdOffset + projectId, so parallel projects never collide.
         */
        private long serverIdOffset = 612_000L;
        /**
         * Lease TTL for the long-running CDC consumer. Deliberately much shorter than the
         * polling lock TTL: a crashed node's lease expires within this window so another
         * instance can take over inside the 60s acceptance bound.
         */
        private long lockTtlMs = 30_000L;
        /** How often the consumer supervisor retries lock acquisition for wanted projects. */
        private long superviseIntervalMs = 10_000L;
        /**
         * Age at which a per-table CDC change window is flushed as one aggregated change-log
         * entry. CDC is a continuous stream, so per-row logging would flood the log; counts
         * per table land at most this often, with a final flush when the consumer stops.
         * Set to 0 to disable aggregated change logging.
         */
        private long changeWindowMs = 10_000L;
        /**
         * Alert threshold for the newest applied event's source timestamp. Three consecutive
         * one-minute alert evaluations above this value raise CDC_LAG.
         */
        private long lagWarnSeconds = 120L;
        /**
         * Alert threshold for time since the applied position last moved. It is combined
         * with recent event activity so an idle source (which legitimately has no position
         * movement) does not raise a false alarm.
         */
        private long positionStallWarnSeconds = 300L;
        /** Handshake timeout for BinaryLogClient.connect(). */
        private long connectTimeoutMs = 10_000L;
        /**
         * Rows one source transaction may buffer in memory before the project parks with a
         * clear "transaction too large" verdict instead of dying on the heap and replaying
         * forever. Applies to every CDC engine (MySQL binlog, Oracle LogMiner, PostgreSQL
         * logical, SQL Server). 0 disables the row dimension.
         */
        private long maxTransactionRows = 1_000_000L;
        /**
         * Estimated bytes one source transaction may buffer, counted from the mapped row
         * values (oversized LOBs already live in the spill store). 0 disables the byte
         * dimension. Raise both limits when a legitimate bulk transaction must be replayed
         * as one commit.
         */
        private long maxTransactionBytes = 536_870_912L;
        /**
         * Whether a transaction that crossed a limit above is retried with a raised limit
         * before the project parks: doubles the limit up to {@code min(4x configured,
         * autoEscalateMaxHeapPercent% of max heap)}, at most twice per transaction, and only
         * when the free heap covers twice the extra buffer. The raise survives a successful
         * commit while the retry allowance refills. Off: every trip parks as before.
         */
        private boolean autoEscalateTooLarge = true;
        /**
         * Maximum share of max heap one escalated transaction buffer may use. Clamped to
         * 10..50; the default 25 keeps headroom for other CDC consumers and application work.
         */
        private int autoEscalateMaxHeapPercent = 25;
        /**
         * How often a running CDC project's source is re-probed for prerequisite drift
         * (binlog format/row image, wal_level, ARCHIVELOG, supplemental logging, capture
         * enabled). A DBA flipping one of these usually surfaces only later as a parked
         * stream; the watcher raises a {@code CDC_PREREQ_DRIFT} alert while the fix is still
         * cheap. One cheap catalog query set per project per interval; 0 disables it.
         */
        private long prereqDriftMs = 600_000L;

        /**
         * Whether a CDC project whose target table was dropped recreates and reloads that one
         * table instead of parking for a manual re-baseline. On by default: polling has always
         * silently rebuilt a missing target table, and users expect the same of CDC. The
         * reload touches only the affected tables — never the whole project — and is bounded
         * by {@link #targetTableRepairMaxAttempts}.
         */
        private boolean targetTableRepairEnabled = true;

        /**
         * How many consecutive repair cycles a project may run without a single streamed
         * transaction committing. The budget reopens after a successful transaction, so a
         * table dropped years into a healthy run gets the full allowance. Reaching the cap
         * parks the project with an ERROR rather than rebuilding the table forever — a
         * persistent cause (a trigger or permission that drops the table again, a DDL the
         * source keeps replaying) must reach a human.
         */
        private int targetTableRepairMaxAttempts = 3;

        /** Oracle LogMiner tuning (v1.6.0) — only consulted when a project runs LOGMINER_CDC. */
        private final Logminer logminer = new Logminer();

        /** PostgreSQL logical slot tuning (v1.7.0) — only consulted when a project runs PG_LOGICAL_CDC. */
        private final Pg pg = new Pg();

        /** SQL Server CDC tuning (v1.7.0) — only consulted when a project runs SQLSERVER_CDC. */
        private final Mssql mssql = new Mssql();

        /** YStream tuning (v1.9.0) — only consulted when a project runs YSTREAM_CDC. */
        private final Ystream ystream = new Ystream();

        @Getter
        @Setter
        public static class Logminer {
            /** Rows fetched per V$LOGMNR_CONTENTS batch. */
            private long batchSize = 10_000L;
            /** Idle poll interval when the mining session drained the redo stream. */
            private long idlePollMs = 1_000L;
            /**
             * What to do when a change cannot be reproduced because a LOB is stored out of
             * line (LogMiner's SQL_REDO simply has no value for the column): {@code skip}
             * counts it, warns with the table name and keeps the project running; {@code
             * fail} parks the project at the first such change without advancing the
             * position. Anything else is read as {@code skip}.
             */
            private String missingLobPolicy = "skip";
            /**
             * Fold several source transactions into one target commit. The group folds by
             * primary key across transactions (later operation wins) and advances the SCN
             * to the group's last commit; a failure replays the whole group idempotently.
             * On by default: validated on real Oracle 23ai Free (six transactions with
             * insert/update/delete converging to the same final state and position).
             */
            private boolean groupCommit = true;
            /** Source transactions per group before an immediate commit. */
            private int groupCommitTransactions = 16;
            /** Net rows per group before an immediate commit; 0 disables the row bound. */
            private long groupCommitMaxRows = 20_000L;
            /**
             * Warn on the CDC status panel when the source's oldest continuous archive SCN
             * is within this many SCNs below the current resume position. RMAN deletes can
             * move the floor past the position; warn before that happens. 0 disables the
             * proximity warning (an already-expired floor still shows as critical).
             */
            private long archiveFloorWarnScns = 5_000_000L;
        }

        @Getter
        @Setter
        public static class Ystream {
            /**
             * Fold several source transactions into one target commit. Savepoints stay inside
             * a single source transaction, so this only changes the commit/position cadence.
             * Default on: validated end-to-end against a live YashanDB 23.4.7.100 YStream
             * ({@code YStreamGroupCommitIT}) — insert/update/delete across transactions fold
             * to the same final state, and a partial group is flushed at the stream
             * checkpoint within {@link #groupCommitFlushMs}.
             */
            private boolean groupCommit = true;
            /** Source transactions per group before an immediate commit. */
            private int groupCommitTransactions = 16;
            /** Net rows per group before an immediate commit; 0 disables the row bound. */
            private long groupCommitMaxRows = 20_000L;
            /**
             * Maximum quiet time before a partial group is committed at the next stream
             * checkpoint. YStream keeps the stream open for hours, so without this a group
             * that never reaches its transaction/row bound would wait indefinitely. 0 flushes
             * at every checkpoint.
             */
            private long groupCommitFlushMs = 1_000L;
        }

        @Getter
        @Setter
        public static class Pg {
            /** Rows fetched per pg_logical_slot_peek_changes batch (pull), or row-change batch size when streaming. */
            private long batchSize = 5_000L;
            /**
             * Polling only: rows one drain cycle may consume before it stops at the next
             * transaction boundary. A polling cycle owns a fresh connection, a dialect
             * probe, the slot checks and a retained-WAL sample; draining exactly one
             * {@link #batchSize} batch per cycle paid all of that every batch. Stopping at
             * this budget instead keeps a busy poller on one connection. Streaming stays on
             * its long-lived replication connection and is bounded by the idle timeout and a
             * generous wall-clock backstop instead. 0 falls back to {@code batchSize}.
             */
            private long maxRowsPerCycle = 100_000L;
            /** Idle poll interval when the slot drained (nothing pending). */
            private long idlePollMs = 500L;
            /**
             * 把一次 peek 批次里解码出的多个源事务合并成一次目标提交（默认开启）。繁忙流里
             * 大量小事务会让每个事务都付出一次目标 commit（WAL flush/fsync），而目标本身
             * 只需要最终状态：一个批次内的所有事务在一个目标事务里提交，本地位点只写最后
             * 一个 COMMIT 的 LSN，slot 仍按批次推进。目标读者看到的是批次的最终状态，而不是
             * 每个源事务的中间状态；失败时整批回滚并从原 confirmed_flush 重放（幂等）。
             * 批大小受 {@link #batchSize} 限制，因此单个目标事务持有的行数上限
             * 与现有 peek 批次一致。
             */
            private boolean groupCommit = true;
            /**
             * While the slot is idle, advance its confirmed_flush to a WAL position captured
             * just before an empty peek. A low-write source generates WAL (other databases,
             * autovacuum, checkpoints) that a logical slot otherwise retains forever because
             * Jync only advances on a COMMIT; enough of it eventually exceeds
             * max_slot_wal_keep_size and invalidates the slot. 0 disables the idle flush.
             * PostgreSQL only: openGauss has no pg_current_wal_flush_lsn().
             */
            private long idleFlushMs = 30_000L;
            /** Prefix for the per-project replication slot name; final name is {@code jync_<projectId>}. */
            private String slotPrefix = "jync_";
            /**
             * Native PostgreSQL logical decoding output plugin: {@code auto} (default),
             * {@code test_decoding} or {@code pgoutput}. With {@code auto} an existing
             * slot keeps its plugin; a fresh baseline probes pgoutput (publication +
             * table ownership) and falls back to test_decoding when unavailable. pgoutput
             * is read through the same peek/advance SQL function, but produces compact
             * binary messages instead of text; it needs a publication (Jync creates/updates
             * one named by {@link #publicationPrefix}). KingbaseES projects use their own
             * source-appropriate choice instead: {@code syslogical_output} (Kingbase's
             * binary plugin, same protocol v1) or {@code test_decoding}, auto-selected when
             * the project leaves its plugin inherited. Existing slots keep their creation
             * plugin — switching requires a baseline rebuild.
             */
            private String plugin = "auto";
            /** Prefix for the per-project pgoutput publication name. */
            private String publicationPrefix = "jync_pub_";
            /**
             * Use PostgreSQL's logical replication stream ({@code START_REPLICATION})
             * instead of polling {@code pg_logical_slot_peek_changes} (default on for
             * native PostgreSQL with pgoutput). The server pushes decoded WAL as it
             * commits, removing the poll interval from the end-to-end latency and the
             * repeated peek queries from the source. Requires the pgoutput plugin and a
             * native PostgreSQL source (pgjdbc's replication API); KingbaseES/openGauss
             * and test_decoding fallbacks keep polling automatically, and an unsupported
             * replication transport falls back to polling at runtime. The slot/publication
             * lifecycle, target apply and at-least-once contract are unchanged.
             */
            private boolean streaming = true;
            /**
             * How long a streaming cycle may sit without any decoded message before it
             * ends and reconnects. Separate from {@link #idleFlushMs} (the polling idle
             * flush cadence): a large source transaction is decoded before its first
             * protocol message arrives, so a 30-second idle cut used to reconnect in a
             * loop while the server was still decoding it. Default 5 minutes; lower it to
             * end idle streaming connections sooner, or raise it for very large
             * transactions. Auto-add/auto-sync maintenance runs inside the stream at
             * transaction boundaries and does not depend on this timeout.
             */
            private long streamingIdleMs = 300_000L;
            /**
             * Optional streaming group-commit linger window in milliseconds (default 0 =
             * flush as soon as the driver has no buffered message). When positive, a
             * committed group below the row bound keeps polling for up to this window so
             * low-concurrency small transactions can still share one target commit; it
             * trades latency (at most this window) for throughput. Set 0 for lowest latency.
             */
            private long streamingGroupCommitLingerMs = 0L;
            /**
             * Streaming for KingbaseES {@code syslogical_output} through the kingbase8
             * driver's KBReplicationConnection API (on by default). Verified on
             * KingbaseES V8R6C008B0014 and V9R1C001B0025 with the bundled kingbase8 9.x
             * driver; an unsupported driver/kernel falls back to the polling transport
             * automatically. Set false to force pull polling.
             */
            private boolean kingbaseStreaming = true;
            /**
             * WAL a slot may hold back before the status panel flags it. A slot that stops
             * advancing pins every WAL segment after its {@code restart_lsn}, and a full
             * source disk takes the whole database down. {@code 0} disables the flag; the
             * measured value is still displayed.
             */
            private long walRetentionWarnBytes = 4L * 1024 * 1024 * 1024;
            /**
             * How far a slot's {@code confirmed_flush_lsn} may fall behind the source's
             * current WAL before the status panel flags it. Unlike
             * {@link #walRetentionWarnBytes} (WAL held since {@code restart_lsn}), this is
             * the actual decode lag: a slot that is merely idle can pin a little WAL while
             * caught up, whereas a large lag means the consumer cannot keep up. {@code 0}
             * disables the flag; the measured value is still displayed.
             */
            private long slotLagWarnBytes = 10L * 1024 * 1024 * 1024;
            /**
             * Hours a PG-logical task must stay disabled before its scheduled sweep drops
             * the source replication slot (and resets the baseline, so the next start
             * rebuilds it). {@code 0} disables the automatic sweep; the manual
             * "release replication slot" button is always available. Stopping a task keeps
             * the slot so a restart can resume cheaply, but a long-disabled slot pins WAL
             * on the source forever.
             */
            private int releaseDisabledSlotHours = 0;
            /**
             * How long an inactive orphan PG replication slot must be seen across sweeps
             * before the cleanup task drops it. A metadata restore / source-id change
             * right after an upgrade can transiently make a real slot look orphaned;
             * dropping it would park every project with a missing-slot PURGED error.
             * 0 keeps the old immediate-drop behavior.
             */
            private int orphanSlotGraceHours = 24;
            /**
             * Safety cap on how many inactive orphan slots one sweep may auto-drop from a
             * source. A misclassification or metadata restore must never be able to wipe a
             * whole cluster's slots in one run; exceeding this cap skips all drops for that
             * source and logs an error for manual review. {@code <= 0} disables automatic
             * orphan drops entirely.
             */
            private int orphanSlotMaxDropsPerSweep = 5;
            /**
             * Apply an UPDATE whose stream omitted unchanged TOASTed columns as an
             * update-only statement, leaving those columns at their current target values,
             * instead of skipping the whole change (and counting it as a missing LOB).
             * PostgreSQL's test_decoding cannot reproduce such values; a direct JDBC target
             * can apply the rest of the row. Fan-out and Redis targets always keep the
             * skip (they forward complete row events). {@code false} restores the old
             * skip-and-count behaviour everywhere.
             */
            private boolean partialLobUpdate = true;
        }

        @Getter
        @Setter
        public static class Mssql {
            /**
             * Rows one poll cycle may fold before it stops at the next transaction boundary
             * and lets the following cycle continue from there. Without a bound, a backlog of
             * millions of small transactions was materialised in one fold before anything was
             * flushed. The bound is approximate — the cycle always finishes the transaction it
             * is inside, and that transaction is already capped by {@code maxTransactionRows}.
             * 0 disables the bound.
             */
            private long maxRowsPerCycle = 100_000L;
            /** Idle poll interval between change-table reads. */
            private long idlePollMs = 1_000L;
            /**
             * Fold every source transaction of one drain window (up to the cycle row bound)
             * into ONE target commit instead of one commit per source transaction. Default
             * on: target readers see the window's final state, and a failure replays the whole
             * window. Deletes/upserts are folded by primary key across transactions, so the
             * final state matches per-transaction commits.
             */
            private boolean groupCommit = true;
        }
    }
}
