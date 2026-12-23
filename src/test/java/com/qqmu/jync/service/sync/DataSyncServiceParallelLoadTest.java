package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.ChunkCheckpoint;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.repository.ChunkCheckpointRepository;
import com.qqmu.jync.service.cdc.LogCapture;
import com.qqmu.jync.service.connection.PoolContentionException;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.monitor.CursorStrategy;

/**
 * Table-internal parallelism of the chunked initial load: disjoint key ranges copied by
 * independent workers must deliver exactly the same rows as the sequential load, completed
 * ranges must be skipped on resume, and every table shape that cannot be range-split must
 * quietly keep the sequential behavior.
 */
class DataSyncServiceParallelLoadTest {

    private static final CursorStrategy IDENTITY =
            CursorStrategy.identity("ID", Types.BIGINT, "numeric primary key");
    private static final String SRC_URL = "jdbc:h2:mem:par_src;DB_CLOSE_DELAY=-1";
    private static final String TGT_URL = "jdbc:h2:mem:par_tgt;DB_CLOSE_DELAY=-1";
    private static final String TGT2_URL = "jdbc:h2:mem:par_tgt2;DB_CLOSE_DELAY=-1";

    private Connection source;
    private Connection target;
    private Connection target2;
    private ChunkCheckpointRepository checkpoints;
    private DatabaseConfig sourceCfg;
    private DatabaseConfig targetCfg;
    private SyncContext ctx;
    private final AtomicInteger connectionOpens = new AtomicInteger();

    @BeforeEach
    void setUp() throws SQLException {
        source = DriverManager.getConnection(SRC_URL, "sa", "");
        target = DriverManager.getConnection(TGT_URL, "sa", "");
        target2 = DriverManager.getConnection(TGT2_URL, "sa", "");
        checkpoints = mock(ChunkCheckpointRepository.class);

        sourceCfg = new DatabaseConfig();
        sourceCfg.setId(1L);
        targetCfg = new DatabaseConfig();
        targetCfg.setId(2L);
        Project project = new Project();
        project.setId(7L);
        ctx = SyncContext.builder()
                .project(project)
                .config(new SyncConfig())
                .sourceConfig(sourceCfg)
                .targetConfig(targetCfg)
                .sourceDialect(new GenericSqlDialect())
                .targetDialect(new GenericSqlDialect())
                .batchSize(50)
                .connectionProvider(cfg -> {
                    connectionOpens.incrementAndGet();
                    return DriverManager.getConnection(
                            cfg == sourceCfg ? SRC_URL : TGT_URL, "sa", "");
                })
                .build();
    }

    @AfterEach
    void tearDown() throws SQLException {
        exec(source, "DROP ALL OBJECTS");
        exec(target, "DROP ALL OBJECTS");
        exec(target2, "DROP ALL OBJECTS");
        source.close();
        target.close();
        target2.close();
    }

    /**
     * A large text/UUID primary key cannot be split cheaply when NTILE boundary sampling
     * fails or times out. Falling back to keyset pages would walk the whole table in random
     * key order; an empty-target full load must switch to one sequential scan instead (the
     * COPY fast path still applies on a real PostgreSQL/Kingbase target).
     */
    @Test
    void aLargeTextKeyFallsBackToSequentialScanWhenBoundarySamplingFails() throws SQLException {
        // A non-MySQL family: MySQL now keeps keyset chunks (clustered PK order) instead.
        sourceCfg.setType(DatabaseType.ORACLE);
        exec(source, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(source, "INSERT INTO ITEMS VALUES ('k01','v1'), ('k02','v2'), ('k03','v3'),"
                + " ('k04','v4'), ('k05','v5')");
        List<String> sourceSql = new ArrayList<>();
        Connection sourceProxy = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if ("prepareStatement".equals(method.getName()) && args != null
                            && args.length > 0 && args[0] instanceof String sql) {
                        if (sql.contains("NTILE")) {
                            throw new SQLException(
                                    "ERROR: canceling statement due to user request");
                        }
                        sourceSql.add(sql);
                    }
                    try {
                        return method.invoke(source, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        GenericSqlDialect insertFirstDialect = new GenericSqlDialect() {
            @Override
            public boolean supportsInsertFirstInitialLoad() {
                return true;
            }
        };
        SyncContext custom = ctx.toBuilder()
                .sourceDialect(insertFirstDialect)
                .targetDialect(insertFirstDialect)
                .build();
        TableMeta table = textItemsMeta();
        table.setApproximateRowCount(2_000_000L);

        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        DataSyncService.TableSyncResult result;
        try {
            result = service(4, 2).syncTable(sourceProxy, target, table,
                    CursorStrategy.none("full load only"), new SyncProgress(), custom);
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
        }

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "ITEMS")).isEqualTo(5);
        assertThat(result.getRowsWritten()).isEqualTo(5);
        assertThat(result.getResumableLoad()).isFalse();
        assertThat(sourceSql).noneMatch(sql -> sql.toUpperCase(java.util.Locale.ROOT)
                .contains("ORDER BY"));
        assertThat(LogCapture.messagesAt(Level.WARN, logs))
                .anyMatch(message -> message.contains("one sequential scan"));
    }

    @Test
    void aLargeTextKeyOnMysqlFallsBackToSequentialChunksWhenSamplingFails() throws SQLException {
        exec(source, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(source, "INSERT INTO ITEMS VALUES ('k01','v1'), ('k02','v2'), ('k03','v3'),"
                + " ('k04','v4'), ('k05','v5')");
        sourceCfg.setType(DatabaseType.MYSQL);
        List<String> sourceSql = new ArrayList<>();
        Connection sourceProxy = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if ("prepareStatement".equals(method.getName()) && args != null
                            && args.length > 0 && args[0] instanceof String sql) {
                        if (sql.contains("NTILE")) {
                            throw new SQLException("MySQL rejected window sampling");
                        }
                        sourceSql.add(sql);
                    }
                    return invoke(source, method, args);
                });
        GenericSqlDialect insertFirstDialect = new GenericSqlDialect() {
            @Override
            public boolean supportsInsertFirstInitialLoad() {
                return true;
            }
        };
        SyncContext custom = ctx.toBuilder()
                .sourceDialect(insertFirstDialect)
                .targetDialect(insertFirstDialect)
                .build();
        TableMeta table = textItemsMeta();
        table.setApproximateRowCount(2_000_000L);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        DataSyncService.TableSyncResult result;
        try {
            result = service(4, 1_000).syncTable(sourceProxy, target, table,
                    CursorStrategy.none("full load only"), new SyncProgress(), custom);
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
        }

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "ITEMS")).isEqualTo(5);
        assertThat(result.getResumableLoad()).isTrue();
        ArgumentCaptor<ChunkCheckpoint> saved =
                ArgumentCaptor.forClass(ChunkCheckpoint.class);
        org.mockito.Mockito.verify(checkpoints, atLeastOnce()).save(saved.capture());
        assertThat(saved.getAllValues()).anyMatch(cp ->
                ChunkCheckpoint.STATUS_CHUNK.equals(cp.getStatus())
                        && cp.getRowsCopied() == 5);
        assertThat(LogCapture.messagesAt(Level.INFO, logs))
                .anyMatch(message -> message.contains("sequentially in chunks"));
    }

    @Test
    void aLargeTextKeyWithNonEmptyTargetAlsoUsesOneSequentialScan() throws SQLException {
        // A non-MySQL family: MySQL now keeps keyset chunks (clustered PK order) instead.
        sourceCfg.setType(DatabaseType.ORACLE);
        exec(source, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(source, "INSERT INTO ITEMS VALUES ('k01','v1'), ('k02','v2'), ('k03','v3'),"
                + " ('k04','v4'), ('k05','v5')");
        exec(target, "INSERT INTO ITEMS VALUES ('k01','stale'), ('k02','v2')");
        List<String> sourceSql = new ArrayList<>();
        Connection sourceProxy = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if ("prepareStatement".equals(method.getName()) && args != null
                            && args.length > 0 && args[0] instanceof String sql) {
                        if (sql.contains("NTILE")) {
                            throw new SQLException(
                                    "ERROR: canceling statement due to user request");
                        }
                        sourceSql.add(sql);
                    }
                    return invoke(source, method, args);
                });
        GenericSqlDialect insertFirstDialect = new GenericSqlDialect() {
            @Override
            public boolean supportsInsertFirstInitialLoad() {
                return true;
            }
        };
        SyncContext custom = ctx.toBuilder()
                .sourceDialect(insertFirstDialect)
                .targetDialect(insertFirstDialect)
                .build();
        TableMeta table = textItemsMeta();
        table.setApproximateRowCount(2_000_000L);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        DataSyncService.TableSyncResult result;
        try {
            result = service(4, 2).syncTable(sourceProxy, target, table,
                    CursorStrategy.none("full load only"), new SyncProgress(), custom);
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
        }

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "ITEMS")).isEqualTo(5);
        assertThat(queryString(target, "SELECT NAME FROM ITEMS WHERE ID = 'k01'"))
                .isEqualTo("v1");
        assertThat(sourceSql).noneMatch(sql -> sql.toUpperCase(java.util.Locale.ROOT)
                .contains("ORDER BY"));
        assertThat(LogCapture.messagesAt(Level.WARN, logs))
                .anyMatch(message -> message.contains("one sequential scan"));
    }

    @Test
    void physicalRangeResumeSkipsDoneBlockRangesAndCheckpointsTheRest() throws SQLException {
        exec(source, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(source, "INSERT INTO ITEMS VALUES ('k01','v1'), ('k02','v2'), ('k03','v3'),"
                + " ('k04','v4'), ('k05','v5')");
        exec(target, "INSERT INTO ITEMS VALUES ('k01','v1'), ('k02','v2')");
        List<String> sourceSql = java.util.Collections.synchronizedList(new ArrayList<>());
        Connection wrappedSource = wrapPostgresProbe(source, sourceSql, 0.02d);
        SyncContext pgCtx = ctx.toBuilder()
                .sourceType(DatabaseType.POSTGRESQL)
                .connectionProvider(cfg -> {
                    Connection real = DriverManager.getConnection(
                            cfg == sourceCfg ? SRC_URL : TGT_URL, "sa", "");
                    return cfg == sourceCfg ? wrapPostgresProbe(real, sourceSql, 0.02d) : real;
                })
                .build();
        when(checkpoints.findByProjectIdAndTableName(7L, "ITEMS")).thenReturn(List.of(
                new ChunkCheckpoint(7L, "ITEMS", 0, 0, "PHYSICAL_CTID:77", 2,
                        ChunkCheckpoint.STATUS_RANGE_DONE, 0L, 1L)));
        TableMeta table = textItemsMeta();
        table.setApproximateRowCount(2_000_000L);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        DataSyncService.TableSyncResult result;
        try {
            result = service(2, 2).syncTable(wrappedSource, target, table,
                    CursorStrategy.none("full load only"), new SyncProgress(), pgCtx);
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
        }

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "ITEMS")).isEqualTo(5);
        assertThat(result.getResumableLoad()).isTrue();
        assertThat(logs.list.stream()
                .map(ILoggingEvent::getFormattedMessage)
                .filter(message -> message.contains("1 pending, 1 resumed")))
                .hasSize(1);
        ArgumentCaptor<ChunkCheckpoint> saved = ArgumentCaptor.forClass(ChunkCheckpoint.class);
        verify(checkpoints).save(saved.capture());
        assertThat(saved.getValue().getLastPkJson()).isEqualTo("PHYSICAL_CTID:77");
        assertThat(saved.getValue().getRangeLower()).isEqualTo(1L);
        assertThat(saved.getValue().getRangeUpper()).isEqualTo(2L);
        verify(checkpoints).deleteByProjectIdAndTableName(7L, "ITEMS");
    }

    @Test
    void aSingleWorkerStreamsALargeLowCorrelationTextKey() throws SQLException {
        exec(source, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(source, "INSERT INTO ITEMS VALUES ('k01','v1'), ('k02','v2'), ('k03','v3'),"
                + " ('k04','v4'), ('k05','v5')");
        List<String> sourceSql = new ArrayList<>();
        Connection wrappedSource = wrapPostgresProbe(source, sourceSql, 0.02d);
        GenericSqlDialect insertFirstDialect = new GenericSqlDialect() {
            @Override
            public boolean supportsInsertFirstInitialLoad() {
                return true;
            }
        };
        SyncContext pgCtx = ctx.toBuilder()
                .sourceType(DatabaseType.POSTGRESQL)
                .sourceDialect(insertFirstDialect)
                .targetDialect(insertFirstDialect)
                .build();
        TableMeta table = textItemsMeta();
        table.setApproximateRowCount(2_000_000L);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        DataSyncService.TableSyncResult result;
        try {
            result = service(1, 2).syncTable(wrappedSource, target, table,
                    CursorStrategy.none("full load only"), new SyncProgress(), pgCtx);
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
        }

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "ITEMS")).isEqualTo(5);
        assertThat(result.getResumableLoad()).isFalse();
        assertThat(sourceSql).noneMatch(sql -> sql.toUpperCase(java.util.Locale.ROOT)
                .contains("ORDER BY"));
        assertThat(LogCapture.messagesAt(Level.WARN, logs))
                .anyMatch(message -> message.contains("one sequential scan"));
    }

    @Test
    void aLargeRandomBigintKeyFallsBackToSequentialScanOnKingbase() throws SQLException {
        exec(source, "CREATE TABLE ITEMS (ID BIGINT PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID BIGINT PRIMARY KEY, NAME VARCHAR(50))");
        exec(source, "INSERT INTO ITEMS VALUES (1,'v1'), (2,'v2'), (3,'v3'),"
                + " (4,'v4'), (5,'v5')");
        List<String> sourceSql = new ArrayList<>();
        Connection wrappedSource = wrapPostgresProbe(source, sourceSql, 0.02d, false);
        GenericSqlDialect insertFirstDialect = new GenericSqlDialect() {
            @Override
            public boolean supportsInsertFirstInitialLoad() {
                return true;
            }
        };
        SyncContext kbCtx = ctx.toBuilder()
                .sourceType(DatabaseType.KINGBASE)
                .sourceDialect(insertFirstDialect)
                .targetDialect(insertFirstDialect)
                .build();
        TableMeta table = itemsMeta();
        table.setApproximateRowCount(2_000_000L);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        DataSyncService.TableSyncResult result;
        try {
            result = service(2, 2).syncTable(wrappedSource, target, table,
                    CursorStrategy.none("full load only"), new SyncProgress(), kbCtx);
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
        }

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "ITEMS")).isEqualTo(5);
        assertThat(result.getResumableLoad()).isFalse();
        assertThat(LogCapture.messagesAt(Level.WARN, logs))
                .anyMatch(message -> message.contains("one sequential scan"));
    }

    @Test
    void lowCorrelationIsCheckedForOtherPostgresFamilyPresetsToo() throws SQLException {
        exec(source, "CREATE TABLE ITEMS (ID BIGINT PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID BIGINT PRIMARY KEY, NAME VARCHAR(50))");
        exec(source, "INSERT INTO ITEMS VALUES (1,'v1'), (2,'v2'), (3,'v3'),"
                + " (4,'v4'), (5,'v5')");
        List<String> sourceSql = new ArrayList<>();
        Connection wrappedSource = wrapPostgresProbe(source, sourceSql, 0.02d, false);
        GenericSqlDialect insertFirstDialect = new GenericSqlDialect() {
            @Override
            public boolean supportsInsertFirstInitialLoad() {
                return true;
            }
        };
        SyncContext hgCtx = ctx.toBuilder()
                .sourceType(DatabaseType.HIGHGO)
                .sourceDialect(insertFirstDialect)
                .targetDialect(insertFirstDialect)
                .build();
        TableMeta table = itemsMeta();
        table.setApproximateRowCount(2_000_000L);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        DataSyncService.TableSyncResult result;
        try {
            result = service(4, 2).syncTable(wrappedSource, target, table,
                    CursorStrategy.none("full load only"), new SyncProgress(), hgCtx);
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
        }

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "ITEMS")).isEqualTo(5);
        assertThat(LogCapture.messagesAt(Level.WARN, logs))
                .anyMatch(message -> message.contains("one sequential scan"));
    }

    @Test
    void pgStatsHistogramBoundsSplitATextKeyWithoutNtileSampling() throws SQLException {
        exec(source, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(source, "INSERT INTO ITEMS VALUES ('k01','v1'), ('k02','v2'), ('k03','v3'),"
                + " ('k04','v4'), ('k05','v5')");
        List<String> sourceSql = new ArrayList<>();
        Connection wrappedSource = wrapPostgresProbe(source, sourceSql, 0.9d);
        SyncContext pgCtx = ctx.toBuilder()
                .sourceType(DatabaseType.POSTGRESQL)
                .build();
        TableMeta table = textItemsMeta();
        table.setApproximateRowCount(2_000_000L);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        DataSyncService.TableSyncResult result;
        try {
            result = service(2, 2).syncTable(wrappedSource, target, table,
                    CursorStrategy.none("full load only"), new SyncProgress(), pgCtx);
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
        }

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "ITEMS")).isEqualTo(5);
        assertThat(result.getRowsWritten()).isEqualTo(5);
        assertThat(sourceSql).noneMatch(sql -> sql.contains("NTILE"));
        assertThat(logs.list.stream()
                .map(ILoggingEvent::getFormattedMessage)
                .filter(message -> message.contains("pg_stats histogram (1 cuts)")))
                .hasSize(1);
    }

    @Test
    void parallelWorkersCoverEveryRowExactlyOnce() throws SQLException {
        createItems(10);
        DataSyncService service = service(3, 2);

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "ITEMS")).isEqualTo(10);
        assertThat(result.getRowsWritten()).isEqualTo(10);
        assertThat(result.getNewCursorValue()).isEqualTo("10");
        verify(checkpoints).deleteByProjectIdAndTableName(7L, "ITEMS");
    }

    @Test
    void completedAndPartialRangesResumeWhereTheyStopped() throws SQLException {
        createItems(10);
        // Crash leftovers for the 3-way split (0,4] (4,8] (8,10]: range 0 finished, range 1
        // committed one chunk covering ids 5-6. Rows 1-6 are already on the target.
        exec(target, "INSERT INTO ITEMS VALUES (1,'a'), (2,'b'), (3,'c'), (4,'d'),"
                + " (5,'e'), (6,'f')");
        when(checkpoints.findByProjectIdAndTableName(7L, "ITEMS")).thenReturn(List.of(
                new ChunkCheckpoint(7L, "ITEMS", 0, 2, null, 0,
                        ChunkCheckpoint.STATUS_RANGE_DONE, 0L, 4L),
                new ChunkCheckpoint(7L, "ITEMS", 1, 1, "[6]", 2,
                        ChunkCheckpoint.STATUS_CHUNK, 4L, 8L)));
        DataSyncService service = service(3, 2);

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        // Only the tail is re-read: 7-8 finishing range 1, 9-10 filling range 2.
        assertThat(result.getRowsWritten()).isEqualTo(4);
        assertThat(count(target, "ITEMS")).isEqualTo(10);
        verify(checkpoints).deleteByProjectIdAndTableName(7L, "ITEMS");
    }

    /**
     * A range invalidated at resume restarts at chunk 0, so its old checkpoint rows must be
     * deleted first. Leaving them behind makes the new checkpoint INSERT collide on
     * {@code (project, table, rangeIndex, chunkIndex)} — a permanent failure loop for the
     * table — and without that constraint a stale later chunk could seed a resume that
     * skips the reloaded prefix.
     */
    @Test
    void anInvalidatedRangeDropsItsCheckpointsBeforeRestarting() throws SQLException {
        createItems(8);
        // The range's recorded count no longer matches the source between its lower edge and
        // the boundary (rows changed under the interrupted attempt), so it cannot resume and
        // must restart at chunk 0.
        exec(target, "INSERT INTO ITEMS VALUES (1,'a'), (2,'b'), (3,'c'), (4,'d')");
        when(checkpoints.findByProjectIdAndTableName(7L, "ITEMS")).thenReturn(List.of(
                new ChunkCheckpoint(7L, "ITEMS", 0, 0, "[2]", 4,
                        ChunkCheckpoint.STATUS_CHUNK, 0L, 4L)));
        DataSyncService service = service(2, 2);

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        verify(checkpoints).deleteByProjectIdAndTableNameAndRangeIndex(7L, "ITEMS", 0);
        assertThat(count(target, "ITEMS")).isEqualTo(8);
    }

    /**
     * The reported production failure: a source of more than ten million rows that keeps
     * growing. The split used to be recomputed from the current MIN/MAX on every attempt, so
     * one appended row shifted every boundary of the arithmetic split, the recorded ranges no
     * longer matched, and the whole table was dropped and reloaded — on every retry, forever.
     * The recorded split must be reused instead, with its tail extended to the new MAX.
     */
    @Test
    void aSourceThatGrewBetweenAttemptsResumesInsteadOfReloading() throws SQLException {
        createItems(12);
        // Split taken over [1,8] as (0,4] (4,8]; range 0 finished, range 1 stopped after id 6.
        exec(target, "INSERT INTO ITEMS VALUES (1,'a'), (2,'b'), (3,'c'), (4,'d'),"
                + " (5,'e'), (6,'f')");
        when(checkpoints.findByProjectIdAndTableName(7L, "ITEMS")).thenReturn(List.of(
                new ChunkCheckpoint(7L, "ITEMS", 0, 1, "[4]", 2,
                        ChunkCheckpoint.STATUS_RANGE_DONE, 0L, 4L),
                new ChunkCheckpoint(7L, "ITEMS", 1, 0, "[6]", 2,
                        ChunkCheckpoint.STATUS_CHUNK, 4L, 8L)));
        DataSyncService service = service(2, 2);

        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        DataSyncService.TableSyncResult result;
        try {
            result = service.syncTable(
                    source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
        }

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        // Only 7..12 are read: the finished range and the six copied rows are kept.
        assertThat(result.getRowsWritten()).isEqualTo(6);
        assertThat(count(target, "ITEMS")).isEqualTo(12);
        assertThat(LogCapture.messagesAt(Level.INFO, logs))
                .noneMatch(m -> m.startsWith("Discarding"));
    }

    /**
     * When the last recorded range had already finished, it cannot simply be widened: its
     * RANGE_DONE marker covers only the old upper edge. The rows above it are read by one
     * appended range instead, so they are delivered by this attempt rather than left to a
     * later cycle.
     */
    @Test
    void rowsAddedAfterTheLastRangeFinishedAreReadByAnAppendedRange() throws SQLException {
        createItems(12);
        exec(target, "INSERT INTO ITEMS VALUES (1,'a'), (2,'b'), (3,'c'), (4,'d'),"
                + " (5,'e'), (6,'f'), (7,'g'), (8,'h')");
        when(checkpoints.findByProjectIdAndTableName(7L, "ITEMS")).thenReturn(List.of(
                new ChunkCheckpoint(7L, "ITEMS", 0, 1, "[4]", 2,
                        ChunkCheckpoint.STATUS_RANGE_DONE, 0L, 4L),
                new ChunkCheckpoint(7L, "ITEMS", 1, 1, "[8]", 2,
                        ChunkCheckpoint.STATUS_RANGE_DONE, 4L, 8L)));
        DataSyncService service = service(2, 2);

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(result.getRowsWritten()).isEqualTo(4);
        assertThat(count(target, "ITEMS")).isEqualTo(12);
    }

    /**
     * An originally empty range is recorded as RANGE_DONE at chunk 0 with no chunk rows.
     * If rows later appear inside that gap (at or below the attempt's watermark), trusting
     * the empty marker would skip them forever; resume must re-count and reload the gap.
     */
    @Test
    void anEmptyDoneRangeIsRevalidatedAndReloadedWhenRowsAppear() throws SQLException {
        createItems(10);
        exec(target, "INSERT INTO ITEMS VALUES (5,'e'), (6,'f'), (7,'g'), (8,'h'),"
                + " (9,'i'), (10,'j')");
        // Recorded split (0,4] (4,8] (8,10]: range 0 finished empty at chunk 0; range 1
        // copied 5-6 (count 2 in (4,6]); range 2 copied 9-10 (count 2 in (8,10]).
        when(checkpoints.findByProjectIdAndTableName(7L, "ITEMS")).thenReturn(List.of(
                new ChunkCheckpoint(7L, "ITEMS", 0, 0, null, 0,
                        ChunkCheckpoint.STATUS_RANGE_DONE, 0L, 4L),
                new ChunkCheckpoint(7L, "ITEMS", 1, 1, "[6]", 2,
                        ChunkCheckpoint.STATUS_CHUNK, 4L, 8L),
                new ChunkCheckpoint(7L, "ITEMS", 2, 1, "[10]", 2,
                        ChunkCheckpoint.STATUS_CHUNK, 8L, 10L)));

        DataSyncService.TableSyncResult result = service(3, 2).syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(result.getRowsWritten()).isEqualTo(6);
        assertThat(count(target, "ITEMS")).isEqualTo(10);
        verify(checkpoints).deleteByProjectIdAndTableNameAndRangeIndex(7L, "ITEMS", 0);
    }

    /**
     * A range that wrote no checkpoint at all (an empty slice, or a worker the failed attempt
     * never got to) leaves a hole between its recorded neighbours. The hole is covered by one
     * fresh range instead of invalidating the whole layout.
     */
    @Test
    void aRangeThatWroteNothingIsCoveredByTheGapBetweenItsNeighbours() throws SQLException {
        createItems(10);
        exec(target, "INSERT INTO ITEMS VALUES (1,'a'), (2,'b'), (3,'c'), (4,'d'), (9,'i')");
        // 3-way split over [1,10]: (0,4] (4,8] (8,10]. Range 1 wrote nothing.
        when(checkpoints.findByProjectIdAndTableName(7L, "ITEMS")).thenReturn(List.of(
                new ChunkCheckpoint(7L, "ITEMS", 0, 1, "[4]", 2,
                        ChunkCheckpoint.STATUS_RANGE_DONE, 0L, 4L),
                new ChunkCheckpoint(7L, "ITEMS", 2, 0, "[9]", 1,
                        ChunkCheckpoint.STATUS_CHUNK, 8L, 10L)));
        DataSyncService service = service(2, 2);

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        // 5..8 refill the hole, 10 finishes range 2; ids 1..4 and 9 are already there.
        assertThat(result.getRowsWritten()).isEqualTo(5);
        assertThat(count(target, "ITEMS")).isEqualTo(10);
    }

    /**
     * The same growth problem for a sampled (non-integral key) split: its boundaries are
     * re-sampled on every attempt and move as soon as the data changes, so a text-keyed table
     * could never resume either. The recorded boundary tuples are reused, and the missing
     * unbounded tail is read by one appended range.
     */
    @Test
    void aGrownTextKeyResumesItsSampledSplit() throws SQLException {
        exec(source, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        StringBuilder insert = new StringBuilder("INSERT INTO ITEMS VALUES ");
        for (int i = 1; i <= 10; i++) {
            insert.append(i > 1 ? ", " : "").append("('").append(key(i)).append("', 'v")
                    .append(i).append("')");
        }
        exec(source, insert.toString());
        exec(target, "INSERT INTO ITEMS VALUES ('" + key(1) + "','v1'), ('" + key(2) + "','v2'),"
                + " ('" + key(3) + "','v3'), ('" + key(4) + "','v4'), ('" + key(5) + "','v5')");
        // Sampled split (unbounded, k04] (k04, k07] (k07, unbounded]; the third wrote nothing.
        when(checkpoints.findByProjectIdAndTableName(7L, "ITEMS")).thenReturn(List.of(
                new ChunkCheckpoint(7L, "ITEMS", 0, 1, "[\"" + key(4) + "\"]", 2,
                        ChunkCheckpoint.STATUS_RANGE_DONE, null, null, null,
                        "[\"" + key(4) + "\"]"),
                new ChunkCheckpoint(7L, "ITEMS", 1, 0, "[\"" + key(5) + "\"]", 1,
                        ChunkCheckpoint.STATUS_CHUNK, null, null,
                        "[\"" + key(4) + "\"]", "[\"" + key(7) + "\"]")));

        DataSyncService.TableSyncResult result = service(4, 2).syncTable(
                source, target, textItemsMeta(), CursorStrategy.none("full load only"),
                new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        // k06..k07 finish range 1, k08..k10 are the appended unbounded tail.
        assertThat(result.getRowsWritten()).isEqualTo(5);
        assertThat(count(target, "ITEMS")).isEqualTo(10);
    }

    /**
     * Scaling the project down must not throw away a load in progress. The recorded ranges
     * stay disjoint whatever the configured worker count, so they are reused as recorded —
     * the new value takes effect for the next load, not by restarting this one.
     */
    @Test
    void aChangedParallelismResumesTheRecordedSplit() throws SQLException {
        createItems(10);
        // Checkpoints from a 3-way split (0,4] (4,8] (8,10]; this project now asks for 2.
        exec(target, "INSERT INTO ITEMS VALUES (1,'a'), (2,'b'), (3,'c'), (4,'d'),"
                + " (5,'e'), (6,'f'), (7,'g'), (8,'h')");
        when(checkpoints.findByProjectIdAndTableName(7L, "ITEMS")).thenReturn(List.of(
                new ChunkCheckpoint(7L, "ITEMS", 0, 2, null, 0,
                        ChunkCheckpoint.STATUS_RANGE_DONE, 0L, 4L),
                new ChunkCheckpoint(7L, "ITEMS", 1, 1, "[8]", 4,
                        ChunkCheckpoint.STATUS_CHUNK, 4L, 8L)));
        DataSyncService service = service(2, 2);

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        // Range 0 is done and range 1 continues after id 8; only 9 and 10 are read.
        assertThat(result.getRowsWritten()).isEqualTo(2);
        assertThat(count(target, "ITEMS")).isEqualTo(10);
        verify(checkpoints).deleteByProjectIdAndTableName(7L, "ITEMS");
    }

    @Test
    void aRecordedFirstRangeKeepsItsProgressWhenTheSpanGrows() throws SQLException {
        createItems(10);
        // The split was taken when the table held ids 1..8 and only range 0 (0,4] finished.
        exec(target, "INSERT INTO ITEMS VALUES (1,'a'), (2,'b'), (3,'c'), (4,'d')");
        when(checkpoints.findByProjectIdAndTableName(7L, "ITEMS")).thenReturn(List.of(
                new ChunkCheckpoint(7L, "ITEMS", 0, 1, null, 0,
                        ChunkCheckpoint.STATUS_RANGE_DONE, 0L, 4L)));
        DataSyncService service = service(2, 2);

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        // The recorded (0,4] is kept and the rest is read by an appended range.
        assertThat(result.getRowsWritten()).isEqualTo(6);
        assertThat(count(target, "ITEMS")).isEqualTo(10);
        verify(checkpoints).deleteByProjectIdAndTableName(7L, "ITEMS");
    }

    /**
     * The reuse above is only as safe as the recorded layout is coherent. Two different
     * splits written over each other give one index two slices, and then nothing recorded
     * proves which rows were copied — the table must be reloaded instead of trusting it.
     */
    @Test
    void anIncoherentRecordedLayoutIsDiscardedNotTrusted() throws SQLException {
        createItems(10);
        when(checkpoints.findByProjectIdAndTableName(7L, "ITEMS")).thenReturn(List.of(
                new ChunkCheckpoint(7L, "ITEMS", 0, 1, "[4]", 2,
                        ChunkCheckpoint.STATUS_RANGE_DONE, 0L, 4L),
                new ChunkCheckpoint(7L, "ITEMS", 1, 0, "[6]", 2,
                        ChunkCheckpoint.STATUS_CHUNK, 5L, 9L),
                new ChunkCheckpoint(7L, "ITEMS", 1, 1, "[7]", 2,
                        ChunkCheckpoint.STATUS_CHUNK, 4L, 8L)));

        DataSyncService.TableSyncResult result = service(2, 2).syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(result.getRowsWritten()).isEqualTo(10);
        assertThat(count(target, "ITEMS")).isEqualTo(10);
        verify(checkpoints, atLeastOnce()).deleteByProjectIdAndTableName(7L, "ITEMS");
    }

    @Test
    void sequentialLoadDiscardsRangeZeroCheckpointCarryingParallelBounds() throws SQLException {
        createItems(10);
        // A parallel run's range 0 is a slice, not the whole table. The sequential path
        // must not resume from its boundary as if it covered the full key span.
        exec(target, "INSERT INTO ITEMS VALUES (1,'a'), (2,'b'), (3,'c'), (4,'d'), (5,'e')");
        when(checkpoints.findByProjectIdAndTableName(7L, "ITEMS")).thenReturn(List.of(
                new ChunkCheckpoint(7L, "ITEMS", 0, 0, "[5]", 5,
                        ChunkCheckpoint.STATUS_CHUNK, 0L, 5L)));
        DataSyncService service = service(1, 2);

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(result.getRowsWritten()).isEqualTo(10);
        assertThat(count(target, "ITEMS")).isEqualTo(10);
        verify(checkpoints, atLeastOnce()).deleteByProjectIdAndTableName(7L, "ITEMS");
    }

    /**
     * A range worker that cannot borrow a seat because another task holds the pool defers
     * the whole load: it must surface as a deferral, not as "this table failed" — the rows
     * were never attempted, and the next fire retries the unfinished ranges.
     */
    @Test
    void aWorkerThatCannotGetASeatDefersTheWholeLoad() throws SQLException {
        createItems(10);
        SyncContext contended = ctx.toBuilder()
                .connectionProvider(new ConnectionProvider() {
                    @Override
                    public Connection open(DatabaseConfig cfg) throws SQLException {
                        return DriverManager.getConnection(
                                cfg == sourceCfg ? SRC_URL : TGT_URL, "sa", "");
                    }

                    @Override
                    public Connection openWaiting(DatabaseConfig cfg) {
                        throw new PoolContentionException(
                                "Connection pool for 'orders' is fully in use by another task");
                    }
                })
                .build();

        Throwable thrown = catchThrowable(() -> service(3, 2).syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), contended));

        assertThat(thrown).isInstanceOf(PoolContentionException.class);
        assertThat(count(target, "ITEMS")).isZero();
    }

    @Test
    void interruptingTheCoordinatorStopsEveryWorker() throws Exception {
        createItems(2000);
        // One row per chunk keeps both workers busy long enough to interrupt mid-load.
        DataSyncService service = service(2, 1);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            Future<DataSyncService.TableSyncResult> run = caller.submit(() ->
                    service.syncTable(source, target, itemsMeta(), IDENTITY,
                            new SyncProgress(), ctx));
            awaitAtLeast(() -> connectionOpens.get() >= 2 && countQuietly(target) > 0, 10_000);

            // The only stop mechanism in production (CdcConsumerManager) interrupts the
            // thread running the load.
            caller.shutdownNow();

            Throwable failure = catchThrowable(() -> run.get(30, TimeUnit.SECONDS));
            assertThat(failure).isInstanceOf(ExecutionException.class);
            assertThat(failure.getCause()).isInstanceOf(StopRequestedException.class);

            // The core contract: once the call has returned, no worker is still writing.
            long settled = count(target, "ITEMS");
            Thread.sleep(300);
            assertThat(count(target, "ITEMS")).isEqualTo(settled);
        } finally {
            caller.shutdownNow();
        }
    }

    @Test
    void parallelAndSequentialLoadsDeliverIdenticalRowSets() throws SQLException {
        createItems(20);

        service(4, 3).syncTable(source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        // Second run, sequential, into a different target database.
        DatabaseConfig targetCfg2 = new DatabaseConfig();
        targetCfg2.setId(3L);
        SyncContext ctx2 = ctx.toBuilder()
                .targetConfig(targetCfg2)
                .connectionProvider(cfg -> DriverManager.getConnection(
                        cfg == sourceCfg ? SRC_URL : cfg == targetCfg ? TGT_URL : TGT2_URL,
                        "sa", ""))
                .build();
        exec(target2, "CREATE TABLE ITEMS (ID BIGINT PRIMARY KEY, NAME VARCHAR(50))");
        DataSyncService.TableSyncResult sequential = service(1, 3).syncTable(
                source, target2, itemsMeta(), IDENTITY, new SyncProgress(), ctx2);

        assertThat(sequential.isSuccess()).as(sequential.getError()).isTrue();
        assertThat(rows(target, "ITEMS")).isNotEmpty()
                .isEqualTo(rows(target2, "ITEMS"));
    }

    @Test
    void aCompositeKeyWhoseLeadingColumnIsIntegralLoadsInParallel() throws SQLException {
        exec(source, "CREATE TABLE LEDGER (ID BIGINT, TENANT VARCHAR(10), NAME VARCHAR(50),"
                + " PRIMARY KEY (ID, TENANT))");
        exec(target, "CREATE TABLE LEDGER (ID BIGINT, TENANT VARCHAR(10), NAME VARCHAR(50),"
                + " PRIMARY KEY (ID, TENANT))");
        exec(source, "INSERT INTO LEDGER VALUES (1,'a','x'), (2,'a','y'), (3,'a','z'),"
                + " (4,'b','p'), (5,'b','q'), (6,'b','r')");

        DataSyncService.TableSyncResult result = service(4, 2).syncTable(
                source, target, ledgerMeta(Types.BIGINT, Types.VARCHAR), IDENTITY,
                new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "LEDGER")).isEqualTo(6);
        // Ranges split on the leading column; a parallel load numbers them 0..n-1.
        ArgumentCaptor<ChunkCheckpoint> captor = ArgumentCaptor.forClass(ChunkCheckpoint.class);
        verify(checkpoints, atLeastOnce()).save(captor.capture());
        assertThat(captor.getAllValues())
                .anyMatch(c -> c.getRangeIndex() != null && c.getRangeIndex() > 0);
    }

    /**
     * The split line is what an operator reads while tuning parallelism, so its worker count
     * must be the workers that actually ran. A key span narrower than the requested split
     * yields fewer ranges than the configured parallelism, and the line used to print the
     * configured value anyway — claiming four workers where three threads ran.
     */
    @Test
    void theSplitLineCountsTheWorkersThatActuallyRan() throws SQLException {
        exec(source, "CREATE TABLE LEDGER (ID BIGINT, TENANT VARCHAR(10), NAME VARCHAR(50),"
                + " PRIMARY KEY (ID, TENANT))");
        exec(target, "CREATE TABLE LEDGER (ID BIGINT, TENANT VARCHAR(10), NAME VARCHAR(50),"
                + " PRIMARY KEY (ID, TENANT))");
        exec(source, "INSERT INTO LEDGER VALUES (1,'a','x'), (2,'a','y'), (3,'a','z'),"
                + " (4,'b','p'), (5,'b','q'), (6,'b','r')");

        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        DataSyncService.TableSyncResult result;
        try {
            result = service(4, 2).syncTable(
                    source, target, ledgerMeta(Types.BIGINT, Types.VARCHAR), IDENTITY,
                    new SyncProgress(), ctx);
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
        }

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(LogCapture.messagesAt(Level.INFO, logs))
                .filteredOn(m -> m.startsWith("Parallel full load of LEDGER"))
                .singleElement()
                .asString()
                .contains("split into 3 ranges (3 workers")
                .contains("parallelism 4 requested");
    }

    /**
     * Every worker of a table used to run under one thread name, and the throughput line names
     * its thread — so four concurrent lines were indistinguishable exactly when one range was
     * lagging and the operator needed to know which one. Each worker now carries its range.
     */
    @Test
    void eachWorkerThreadIsNamedAfterItsRange() throws SQLException {
        exec(source, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        StringBuilder insert = new StringBuilder("INSERT INTO ITEMS VALUES ");
        for (int i = 1; i <= 10; i++) {
            insert.append(i > 1 ? ", " : "").append("('k").append(i).append("', 'v").append(i)
                    .append("')");
        }
        exec(source, insert.toString());

        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.VARCHAR);
        ColumnMeta name = new ColumnMeta();
        name.setName("NAME");
        name.setJdbcType(Types.VARCHAR);
        TableMeta table = new TableMeta();
        table.setName("ITEMS");
        table.setPrimaryKeys(List.of("ID"));
        table.setColumns(List.of(id, name));

        Set<String> workers = ConcurrentHashMap.newKeySet();
        doAnswer(invocation -> {
            workers.add(Thread.currentThread().getName());
            return null;
        }).when(checkpoints).save(any());

        DataSyncService.TableSyncResult result = service(2, 2).syncTable(
                source, target, table, CursorStrategy.none("full load only"),
                new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(workers).containsExactlyInAnyOrder("full-load-ITEMS-1", "full-load-ITEMS-2");
    }

    @Test
    void compositeKeyChunksDoNotSkipRowsSharingTheLeadingKeyValue() throws SQLException {
        // The leading column alone is not a key: several tenants share an id. A chunk
        // boundary recorded as "id = 1" would resume at "id > 1" and drop (1,'c') forever.
        exec(source, "CREATE TABLE LEDGER (ID BIGINT, TENANT VARCHAR(10), NAME VARCHAR(50),"
                + " PRIMARY KEY (ID, TENANT))");
        exec(target, "CREATE TABLE LEDGER (ID BIGINT, TENANT VARCHAR(10), NAME VARCHAR(50),"
                + " PRIMARY KEY (ID, TENANT))");
        exec(source, "INSERT INTO LEDGER VALUES (1,'a','x'), (1,'b','y'), (1,'c','z'),"
                + " (2,'a','p'), (2,'b','q'), (3,'a','r')");

        DataSyncService.TableSyncResult result = service(2, 2).syncTable(
                source, target, ledgerMeta(Types.BIGINT, Types.VARCHAR), IDENTITY,
                new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "LEDGER")).isEqualTo(6);
        // Each row belongs to exactly one range. An OR-chain bound combined with the upper
        // edge without parentheses would let a worker read past its slice (and the row to be
        // counted twice), even though upserts mask it in the final table.
        assertThat(result.getRowsWritten()).isEqualTo(6);
    }

    @Test
    void aTextPrimaryKeyLoadsInParallelThroughSampledBoundaries() throws SQLException {
        exec(source, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        StringBuilder insert = new StringBuilder("INSERT INTO ITEMS VALUES ");
        for (int i = 1; i <= 10; i++) {
            insert.append(i > 1 ? ", " : "").append("('k").append(i).append("', 'v").append(i)
                    .append("')");
        }
        exec(source, insert.toString());

        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.VARCHAR);
        ColumnMeta name = new ColumnMeta();
        name.setName("NAME");
        name.setJdbcType(Types.VARCHAR);
        TableMeta table = new TableMeta();
        table.setName("ITEMS");
        table.setPrimaryKeys(List.of("ID"));
        table.setColumns(List.of(id, name));

        DataSyncService.TableSyncResult result = service(2, 2).syncTable(
                source, target, table, CursorStrategy.none("full load only"),
                new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "ITEMS")).isEqualTo(10);
        assertThat(result.getRowsWritten()).isEqualTo(10);
        ArgumentCaptor<ChunkCheckpoint> captor = ArgumentCaptor.forClass(ChunkCheckpoint.class);
        verify(checkpoints, atLeastOnce()).save(captor.capture());
        assertThat(captor.getAllValues())
                .anyMatch(c -> c.getRangeIndex() != null && c.getRangeIndex() > 0);
        // Sampled slices carry string bounds, which the long range columns cannot hold.
        assertThat(captor.getAllValues())
                .anyMatch(c -> c.getRangeUpperKey() != null);
    }

    /**
     * A sampled split asked NTILE for one bucket more than the configured parallelism, and a
     * boundary list of m yields m ranges — so a table configured for 2 workers ran 3, and one
     * configured for the documented pool cap of 4 would have tried 5 while the coordinator
     * still held its own source connection. The arithmetic split runs exactly the configured
     * number of ranges; sampling has to agree with it.
     */
    @Test
    void aSampledSplitRunsNoMoreRangesThanTheConfiguredParallelism() throws SQLException {
        exec(source, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID VARCHAR(20) PRIMARY KEY, NAME VARCHAR(50))");
        StringBuilder insert = new StringBuilder("INSERT INTO ITEMS VALUES ");
        for (int i = 1; i <= 10; i++) {
            insert.append(i > 1 ? ", " : "").append("('k").append(i).append("', 'v").append(i)
                    .append("')");
        }
        exec(source, insert.toString());

        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.VARCHAR);
        ColumnMeta name = new ColumnMeta();
        name.setName("NAME");
        name.setJdbcType(Types.VARCHAR);
        TableMeta table = new TableMeta();
        table.setName("ITEMS");
        table.setPrimaryKeys(List.of("ID"));
        table.setColumns(List.of(id, name));

        DataSyncService.TableSyncResult result = service(2, 2).syncTable(
                source, target, table, CursorStrategy.none("full load only"),
                new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "ITEMS")).isEqualTo(10);
        ArgumentCaptor<ChunkCheckpoint> captor = ArgumentCaptor.forClass(ChunkCheckpoint.class);
        verify(checkpoints, atLeastOnce()).save(captor.capture());
        assertThat(captor.getAllValues().stream()
                .map(ChunkCheckpoint::getRangeIndex)
                .filter(Objects::nonNull)
                .distinct()
                .count())
                .as("the pool cap counts workers, so the split must not add one of its own")
                .isEqualTo(2);
    }

    @Test
    void aCompositeKeyWithATextLeadingColumnLoadsInParallelThroughSampling() throws SQLException {
        exec(source, "CREATE TABLE LEDGER (TENANT VARCHAR(10), ID BIGINT, NAME VARCHAR(50),"
                + " PRIMARY KEY (TENANT, ID))");
        exec(target, "CREATE TABLE LEDGER (TENANT VARCHAR(10), ID BIGINT, NAME VARCHAR(50),"
                + " PRIMARY KEY (TENANT, ID))");
        exec(source, "INSERT INTO LEDGER VALUES ('a',1,'x'), ('a',2,'y'), ('a',3,'z'),"
                + " ('b',1,'p'), ('b',2,'q'), ('b',3,'r')");

        ColumnMeta tenant = new ColumnMeta();
        tenant.setName("TENANT");
        tenant.setJdbcType(Types.VARCHAR);
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.BIGINT);
        TableMeta table = new TableMeta();
        table.setName("LEDGER");
        table.setPrimaryKeys(List.of("TENANT", "ID"));
        table.setColumns(List.of(tenant, id));

        DataSyncService.TableSyncResult result = service(4, 2).syncTable(
                source, target, table, IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "LEDGER")).isEqualTo(6);
        assertThat(result.getRowsWritten()).isEqualTo(6);
        ArgumentCaptor<ChunkCheckpoint> captor = ArgumentCaptor.forClass(ChunkCheckpoint.class);
        verify(checkpoints, atLeastOnce()).save(captor.capture());
        assertThat(captor.getAllValues())
                .anyMatch(c -> c.getRangeIndex() != null && c.getRangeIndex() > 0);
        // A text-led key's slice bounds cannot live in the numeric columns.
        assertThat(captor.getAllValues())
                .anyMatch(c -> c.getRangeUpperKey() != null);
    }

    @Test
    void aZeroScaleNumberKeyIsRangeSplitLikeAnInteger() throws SQLException {
        // A real Oracle NUMBER(18) primary key reports as NUMERIC with scale 0 — an exact
        // integer domain. Without the gate accepting it, Oracle sources could never use
        // the parallel path at all (task book M5).
        exec(source, "CREATE TABLE ITEMS (ID NUMERIC(18) PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID NUMERIC(18) PRIMARY KEY, NAME VARCHAR(50))");
        exec(source, "INSERT INTO ITEMS VALUES (1,'a'), (2,'b'), (3,'c'), (4,'d'), (5,'e')");

        DataSyncService.TableSyncResult result = service(2, 2).syncTable(
                source, target, numericItemsMeta(18, 0), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "ITEMS")).isEqualTo(5);
        ArgumentCaptor<ChunkCheckpoint> captor = ArgumentCaptor.forClass(ChunkCheckpoint.class);
        verify(checkpoints, atLeastOnce()).save(captor.capture());
        assertThat(captor.getAllValues())
                .anyMatch(c -> c.getRangeIndex() != null && c.getRangeIndex() > 0);
    }

    @Test
    void aFractionalNumberKeyIsSplitOnExactSampledBoundaries() throws SQLException {
        // Scale > 0 forbids the arithmetic long split, but sampled boundaries keep the key's
        // exact type — no truncation — so the ranges stay disjoint and the parallel model
        // applies. Rows must be delivered exactly once.
        exec(source, "CREATE TABLE ITEMS (ID NUMERIC(10,2) PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID NUMERIC(10,2) PRIMARY KEY, NAME VARCHAR(50))");
        exec(source, "INSERT INTO ITEMS VALUES (1.5,'a'), (2.5,'b'), (3.5,'c'), (4.5,'d')");

        DataSyncService.TableSyncResult result = service(4, 2).syncTable(
                source, target, numericItemsMeta(10, 2), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "ITEMS")).isEqualTo(4);
        assertThat(result.getRowsWritten()).isEqualTo(4);
        ArgumentCaptor<ChunkCheckpoint> captor = ArgumentCaptor.forClass(ChunkCheckpoint.class);
        verify(checkpoints, atLeastOnce()).save(captor.capture());
        assertThat(captor.getAllValues())
                .anyMatch(c -> c.getRangeIndex() != null && c.getRangeIndex() > 0);
    }

    @Test
    void withoutAConnectionProviderTheLoadDegradesToSequential() throws SQLException {
        createItems(5);
        SyncContext noProvider = ctx.toBuilder().connectionProvider(null).build();

        DataSyncService.TableSyncResult result = service(4, 2).syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), noProvider);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(target, "ITEMS")).isEqualTo(5);
        verify(checkpoints, atLeastOnce()).save(any(ChunkCheckpoint.class));
        verify(checkpoints).deleteByProjectIdAndTableName(7L, "ITEMS");
    }

    @Test
    void anEmptyTableFinalizesCleanlyOnTheParallelPath() throws SQLException {
        exec(source, "CREATE TABLE ITEMS (ID BIGINT PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID BIGINT PRIMARY KEY, NAME VARCHAR(50))");

        DataSyncService.TableSyncResult result = service(3, 2).syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(result.getRowsWritten()).isZero();
        assertThat(result.getNewCursorValue()).isNull();
        verify(checkpoints).deleteByProjectIdAndTableName(7L, "ITEMS");
    }

    @Test
    void rangeSplittingIsContiguousAndOverflowSafe() {
        assertThat(DataSyncService.splitRanges(1, 10, 3))
                .containsExactly(new long[] {0, 4}, new long[] {4, 8}, new long[] {8, 10});
        assertThat(DataSyncService.splitRanges(5, 5, 4))
                .containsExactly(new long[] {4, 5});
        assertThat(DataSyncService.splitRanges(1, 10, 1))
                .containsExactly(new long[] {0, 10});
        // Spans too wide for safe arithmetic fall back to sequential instead of splitting wrong.
        assertThat(DataSyncService.splitRanges(Long.MIN_VALUE, Long.MAX_VALUE, 4)).isNull();
        assertThat(DataSyncService.splitRanges(0, Long.MAX_VALUE, 8)).isNull();
        // Sparse wide span: still contiguous, first lo = min-1, last hi = max.
        List<long[]> sparse = DataSyncService.splitRanges(1_000_000L, 900_000_000L, 8);
        assertThat(sparse).isNotNull();
        assertThat(sparse.get(0)[0]).isEqualTo(999_999L);
        assertThat(sparse.get(sparse.size() - 1)[1]).isEqualTo(900_000_000L);
        for (int i = 1; i < sparse.size(); i++) {
            assertThat(sparse.get(i)[0]).isEqualTo(sparse.get(i - 1)[1]);
        }
    }

    private static void awaitAtLeast(java.util.function.BooleanSupplier condition,
                                     long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("condition not met within " + timeoutMs + "ms");
            }
            Thread.sleep(10);
        }
    }

    private long countQuietly(Connection conn) {
        try {
            return count(conn, "ITEMS");
        } catch (SQLException e) {
            return -1;
        }
    }

    private DataSyncService service(int parallelism, int chunkSize) {
        SyncProperties properties = new SyncProperties();
        properties.setFullLoadParallelism(parallelism);
        properties.setChunkSize(chunkSize);
        return new DataSyncService(properties, checkpoints);
    }

    private void createItems(int rows) throws SQLException {
        exec(source, "CREATE TABLE ITEMS (ID BIGINT PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID BIGINT PRIMARY KEY, NAME VARCHAR(50))");
        StringBuilder insert = new StringBuilder("INSERT INTO ITEMS VALUES ");
        for (int i = 1; i <= rows; i++) {
            insert.append(i > 1 ? ", " : "").append('(').append(i).append(", '")
                    .append((char) ('a' + (i - 1) % 26)).append("')");
        }
        exec(source, insert.toString());
    }

    private TableMeta itemsMeta() {
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.BIGINT);
        ColumnMeta name = new ColumnMeta();
        name.setName("NAME");
        name.setJdbcType(Types.VARCHAR);

        TableMeta table = new TableMeta();
        table.setName("ITEMS");
        table.setPrimaryKeys(List.of("ID"));
        table.setColumns(List.of(id, name));
        return table;
    }

    /** Zero-padded so lexical and numeric order agree; sampled splits order by the raw key. */
    private static String key(int i) {
        return String.format("k%02d", i);
    }

    /** ITEMS whose single-column PK is a text key, split through sampled boundaries. */
    private static TableMeta textItemsMeta() {
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.VARCHAR);
        ColumnMeta name = new ColumnMeta();
        name.setName("NAME");
        name.setJdbcType(Types.VARCHAR);
        TableMeta table = new TableMeta();
        table.setName("ITEMS");
        table.setPrimaryKeys(List.of("ID"));
        table.setColumns(List.of(id, name));
        return table;
    }

    /** ITEMS whose single-column PK is NUMERIC(size, digits) — what Oracle NUMBER reports. */
    private static TableMeta numericItemsMeta(int size, int digits) {
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.NUMERIC);
        id.setSize(size);
        id.setDecimalDigits(digits);
        ColumnMeta name = new ColumnMeta();
        name.setName("NAME");
        name.setJdbcType(Types.VARCHAR);
        TableMeta table = new TableMeta();
        table.setName("ITEMS");
        table.setPrimaryKeys(List.of("ID"));
        table.setColumns(List.of(id, name));
        return table;
    }

    /** LEDGER metadata with a two-column PK {@code (ID, TENANT)}. */
    private static TableMeta ledgerMeta(int leadingType, int trailingType) {
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(leadingType);
        ColumnMeta tenant = new ColumnMeta();
        tenant.setName("TENANT");
        tenant.setJdbcType(trailingType);
        ColumnMeta name = new ColumnMeta();
        name.setName("NAME");
        name.setJdbcType(Types.VARCHAR);
        TableMeta table = new TableMeta();
        table.setName("LEDGER");
        table.setPrimaryKeys(List.of("ID", "TENANT"));
        table.setColumns(List.of(id, tenant, name));
        return table;
    }

    private long count(Connection conn, String tableName) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + tableName)) {
            return rs.next() ? rs.getLong(1) : -1;
        }
    }

    private List<String> rows(Connection conn, String tableName) throws SQLException {
        List<String> rows = new ArrayList<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT ID, NAME FROM " + tableName + " ORDER BY ID")) {
            while (rs.next()) {
                rows.add(rs.getLong(1) + ":" + rs.getString(2));
            }
        }
        return rows;
    }

    private void exec(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private String queryString(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args)
            throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    /**
     * Wraps an H2 connection so the PostgreSQL metadata probes used by the physical-scan
     * decision can be exercised without a PostgreSQL server. The ctid predicate itself is
     * rewritten to a plain SELECT so the worker write path runs on H2.
     */
    private static Connection wrapPostgresProbe(Connection real, List<String> sqlLog,
                                                double correlation) {
        return wrapPostgresProbe(real, sqlLog, correlation, true);
    }

    private static Connection wrapPostgresProbe(Connection real, List<String> sqlLog,
                                                double correlation, boolean tidRangeScan) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if ("prepareStatement".equals(method.getName()) && args != null
                            && args.length > 0 && args[0] instanceof String sql) {
                        if (sql.contains("FROM pg_stats")) {
                            if (sql.trim().toUpperCase(java.util.Locale.ROOT)
                                    .startsWith("SELECT CORRELATION")) {
                                return fakePreparedStatement(new Object[][]{{correlation}});
                            }
                            Object[][] rows = new Object[5][2];
                            for (int i = 0; i < 5; i++) {
                                rows[i][0] = String.format("k%02d", i + 1);
                                rows[i][1] = correlation;
                            }
                            return fakePreparedStatement(rows);
                        }
                        if (sql.contains("pg_relation_size")) {
                            return fakePreparedStatement(new Object[][]{{2L}});
                        }
                        if (sql.contains("pg_relation_filenode")) {
                            return fakePreparedStatement(new Object[][]{{77L}});
                        }
                        if (sql.contains("ctid >=")) {
                            sqlLog.add(sql);
                            return invoke(real, method, new Object[]{"SELECT * FROM ITEMS"});
                        }
                    }
                    if ("createStatement".equals(method.getName())
                            && (args == null || args.length == 0)) {
                        Statement delegate = real.createStatement();
                        return Proxy.newProxyInstance(Statement.class.getClassLoader(),
                                new Class<?>[]{Statement.class}, (sp, sm, sa) -> {
                                    if ("executeQuery".equals(sm.getName()) && sa != null
                                            && sa.length > 0 && sa[0] instanceof String sql) {
                                        if (sql.contains("EXPLAIN")) {
                                            return fakeResultSet(new Object[][]{{
                                                    tidRangeScan ? "Tid Range Scan" : "Seq Scan"}});
                                        }
                                        if (sql.contains("pg_export_snapshot")) {
                                            return fakeResultSet(new Object[][]{{"snap-test-1"}});
                                        }
                                    }
                                    if ("execute".equals(sm.getName()) && sa != null
                                            && sa.length > 0 && sa[0] instanceof String sql
                                            && sql.contains("SET TRANSACTION")) {
                                        return false;
                                    }
                                    return invoke(delegate, sm, sa);
                                });
                    }
                    return invoke(real, method, args);
                });
    }

    private static PreparedStatement fakePreparedStatement(Object[][] rows) {
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "executeQuery":
                            return fakeResultSet(rows);
                        case "close":
                        case "setString":
                        case "setInt":
                        case "setLong":
                        case "setNull":
                        case "setQueryTimeout":
                        case "setFetchSize":
                            return null;
                        default:
                            return defaultValue(method.getReturnType());
                    }
                });
    }

    private static ResultSet fakeResultSet(Object[][] rows) {
        int[] index = {-1};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(), new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "next":
                            index[0]++;
                            return index[0] < rows.length;
                        case "getString":
                            Object s = rows[index[0]][(Integer) args[0] - 1];
                            return s == null ? null : String.valueOf(s);
                        case "getDouble": {
                            Object d = rows[index[0]][(Integer) args[0] - 1];
                            return d == null ? 0d : ((Number) d).doubleValue();
                        }
                        case "getLong": {
                            Object l = rows[index[0]][(Integer) args[0] - 1];
                            return l == null ? 0L : ((Number) l).longValue();
                        }
                        case "wasNull":
                            return false;
                        case "close":
                            return null;
                        default:
                            return defaultValue(method.getReturnType());
                    }
                });
    }

    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == double.class) {
            return 0d;
        }
        if (type == float.class) {
            return 0f;
        }
        if (type == char.class) {
            return '\0';
        }
        return 0;
    }
}
