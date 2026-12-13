package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.LocalDateTime;
import java.util.List;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.ChunkCheckpoint;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.repository.ChunkCheckpointRepository;
import com.qqmu.jync.service.cdc.LogCapture;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.monitor.CursorStrategy;

/**
 * The chunked initial full load, end to end over H2: every row must arrive exactly as with the
 * classic streamed load, checkpoints must describe only an in-flight load, and a stored
 * boundary must make a restarted load skip the chunks it already committed.
 */
class DataSyncServiceChunkedLoadTest {

    private static final CursorStrategy IDENTITY =
            CursorStrategy.identity("ID", Types.BIGINT, "numeric primary key");
    private static final CursorStrategy UPDATED_AT =
            CursorStrategy.timestamp("UPDATED_AT", Types.TIMESTAMP, "modified column");

    private Connection source;
    private Connection target;
    private ChunkCheckpointRepository checkpoints;
    private SyncContext ctx;

    @BeforeEach
    void setUp() throws SQLException {
        source = DriverManager.getConnection("jdbc:h2:mem:chunk_src;DB_CLOSE_DELAY=-1", "sa", "");
        target = DriverManager.getConnection("jdbc:h2:mem:chunk_tgt;DB_CLOSE_DELAY=-1", "sa", "");
        checkpoints = mock(ChunkCheckpointRepository.class);

        Project project = new Project();
        project.setId(7L);
        ctx = SyncContext.builder()
                .project(project)
                .config(new SyncConfig())
                .sourceDialect(new GenericSqlDialect())
                .targetDialect(new GenericSqlDialect())
                .batchSize(50)
                .build();
    }

    @AfterEach
    void tearDown() throws SQLException {
        exec(source, "DROP ALL OBJECTS");
        exec(target, "DROP ALL OBJECTS");
        source.close();
        target.close();
    }

    @Test
    void aKeyedInitialLoadIsCopiedInChunksAndClearsItsCheckpoints() throws SQLException {
        createItems(5);
        DataSyncService service = service(2);

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(result.isInitialLoad()).isTrue();
        assertThat(count("ITEMS")).isEqualTo(5);
        assertThat(result.getRowsWritten()).isEqualTo(5);
        assertThat(result.getRowsCopied()).isEqualTo(5);
        // Cursor semantics are unchanged: identity watermark stored as-is.
        assertThat(result.getNewCursorValue()).isEqualTo("5");
        // The chunked path ran, so the UI may promise checkpointed resume for this table.
        assertThat(result.getResumableLoad()).isTrue();
        // Chunks of 2+2+1: one checkpoint per completed chunk, all cleared at the end.
        verify(checkpoints, times(3)).save(any(ChunkCheckpoint.class));
        verify(checkpoints).deleteByProjectIdAndTableName(7L, "ITEMS");
    }

    @Test
    void aClassicFallbackClearsStaleCheckpointsAndTheResumePromise() throws SQLException {
        createItems(2);
        DataSyncService service = service(0);
        when(checkpoints.findByProjectIdAndTableName(7L, "ITEMS"))
                .thenReturn(List.of(new ChunkCheckpoint(7L, "ITEMS", 0, 0, "[1]", 1,
                        ChunkCheckpoint.STATUS_CHUNK)));

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(result.isInitialLoad()).isTrue();
        assertThat(result.getResumableLoad()).isFalse();
        verify(checkpoints).deleteByProjectIdAndTableName(7L, "ITEMS");
    }

    @Test
    void aStoredBoundaryResumesAfterTheLastCompletedChunk() throws SQLException {
        createItems(5);
        // Simulate the state a crash left behind: chunks 0 and 1 (ids 1-4) already committed
        // on the target, the newest checkpoint recording the boundary at id 4.
        exec(target, "INSERT INTO ITEMS VALUES (1,'a'), (2,'b'), (3,'c'), (4,'d')");
        when(checkpoints.findByProjectIdAndTableName(7L, "ITEMS"))
                .thenReturn(List.of(
                        new ChunkCheckpoint(7L, "ITEMS", 0, 0, "[2]", 2,
                                ChunkCheckpoint.STATUS_CHUNK),
                        new ChunkCheckpoint(7L, "ITEMS", 0, 1, "[4]", 2,
                                ChunkCheckpoint.STATUS_CHUNK)));
        DataSyncService service = service(2);

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        // Only the tail (id 5) is re-read; the completed chunks are skipped. The load's
        // cumulative figure still covers the four rows the earlier attempt copied.
        assertThat(result.getRowsWritten()).isEqualTo(1);
        assertThat(result.getRowsCopied()).isEqualTo(5);
        assertThat(count("ITEMS")).isEqualTo(5);
        // The resumed load ran one more chunk (index 2) and then cleared everything.
        verify(checkpoints, times(1)).save(any(ChunkCheckpoint.class));
        verify(checkpoints).deleteByProjectIdAndTableName(7L, "ITEMS");
        assertThat(result.getNewCursorValue()).isEqualTo("5");
    }

    /**
     * A resumed load copies only the tail: the prefix was copied from the <em>first</em>
     * attempt's view of the source. A row below the resume boundary that changed during the
     * interruption was never re-read, so advancing the cursor to this cycle's watermark
     * covers that row up and the next incremental window never delivers it. The cursor must
     * rewind to the watermark the first attempt captured.
     */
    @Test
    void aResumedLoadRewindsTheCursorToTheFirstAttemptsWatermark() throws SQLException {
        exec(source, "CREATE TABLE EVENTS (ID BIGINT PRIMARY KEY, UPDATED_AT TIMESTAMP,"
                + " NAME VARCHAR(50))");
        exec(target, "CREATE TABLE EVENTS (ID BIGINT PRIMARY KEY, UPDATED_AT TIMESTAMP,"
                + " NAME VARCHAR(50))");
        // First attempt: only rows 1-2 existed, source watermark 00:00:02; it copied them and
        // died. Then rows 3-5 were inserted and row 1 was UPDATED at 00:00:04.
        exec(source, "INSERT INTO EVENTS VALUES"
                + " (1, TIMESTAMP '2025-01-01 00:00:04', 'a2'),"
                + " (2, TIMESTAMP '2025-01-01 00:00:02', 'b'),"
                + " (3, TIMESTAMP '2025-01-01 00:00:03', 'c'),"
                + " (4, TIMESTAMP '2025-01-01 00:00:04', 'd'),"
                + " (5, TIMESTAMP '2025-01-01 00:00:05', 'e')");
        exec(target, "INSERT INTO EVENTS VALUES"
                + " (1, TIMESTAMP '2025-01-01 00:00:01', 'a'),"
                + " (2, TIMESTAMP '2025-01-01 00:00:02', 'b')");
        // The watermark the first attempt captured: MAX(UPDATED_AT) as it stood then, in the
        // same Instant encoding readHighWatermark stores.
        String firstAttemptWatermark =
                instantOf("SELECT UPDATED_AT FROM EVENTS WHERE ID = 2");
        ChunkCheckpoint firstAttempt = new ChunkCheckpoint(7L, "EVENTS", 0, 0, "[2]", 2,
                ChunkCheckpoint.STATUS_CHUNK);
        firstAttempt.setWatermark(firstAttemptWatermark);
        when(checkpoints.findByProjectIdAndTableName(7L, "EVENTS"))
                .thenReturn(List.of(firstAttempt));

        SyncProperties properties = new SyncProperties();
        properties.setChunkSize(2);
        properties.setSafetyLagMs(0);
        DataSyncService service = new DataSyncService(properties, checkpoints);

        DataSyncService.TableSyncResult resumed = service.syncTable(source, target,
                eventsMeta(), UPDATED_AT, new SyncProgress(), ctx);
        assertThat(resumed.isSuccess()).as(resumed.getError()).isTrue();
        assertThat(count("EVENTS")).isEqualTo(5);
        // Row 1 is still the stale copy the first attempt made — the resume cannot fix it.
        assertThat(targetNameOf(1L)).isEqualTo("a");
        assertThat(resumed.getNewCursorValue()).isEqualTo(firstAttemptWatermark);

        // The next incremental window is what must repair it.
        SyncProgress progress = new SyncProgress();
        progress.setLastSyncValue(resumed.getNewCursorValue());
        progress.setInitialLoadDone(true);
        DataSyncService.TableSyncResult incremental = service.syncTable(source, target,
                eventsMeta(), UPDATED_AT, progress, ctx);
        assertThat(incremental.isSuccess()).as(incremental.getError()).isTrue();

        assertThat(targetNameOf(1L))
                .as("a change below the resume boundary must stay inside the next window")
                .isEqualTo("a2");
    }

    @Test
    void aResumedLoadOfABinaryKeySeeksWithTheStoredBytes() throws SQLException {
        exec(source, "CREATE TABLE BIN_ITEMS (ID VARBINARY(16) PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE BIN_ITEMS (ID VARBINARY(16) PRIMARY KEY, NAME VARCHAR(50))");
        for (int i = 1; i <= 5; i++) {
            exec(source, "INSERT INTO BIN_ITEMS VALUES (X'" + String.format("%02X", i)
                    + "', 'n" + i + "')");
        }
        // A crash left the first chunk (keys 01, 02) committed on the target, its last key
        // recorded through the checkpoint's JSON boundary.
        exec(target, "INSERT INTO BIN_ITEMS VALUES (X'01','n1'), (X'02','n2')");
        when(checkpoints.findByProjectIdAndTableName(7L, "BIN_ITEMS")).thenReturn(List.of(
                new ChunkCheckpoint(7L, "BIN_ITEMS", 0, 0,
                        KeysetChunker.encodePk(List.of(new byte[] {2})), 2,
                        ChunkCheckpoint.STATUS_CHUNK)));

        DataSyncService.TableSyncResult result = service(2).syncTable(source, target,
                binItemsMeta(), CursorStrategy.none("full load only"), new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        // Only the tail is re-read, and every row is present exactly once.
        assertThat(count("BIN_ITEMS")).isEqualTo(5);
        assertThat(result.getRowsWritten()).isEqualTo(3);
    }

    /**
     * A full-compare table is re-read in full on every poll interval. When every row is
     * absorbed by an upsert that changed nothing, the throughput line must stay off INFO: at
     * that level an idle pass reads as data still moving, which is exactly what an operator
     * watching the log concludes.
     *
     * <p>A key-only table is the H2 case where an absorbed write really reports zero changes;
     * with a non-key column H2 counts the no-op MERGE/UPDATE as a write.
     */
    @Test
    void anUnchangedFullComparePassKeepsThroughputOffInfo() throws SQLException {
        exec(source, "CREATE TABLE KEYONLY (ID BIGINT PRIMARY KEY)");
        exec(target, "CREATE TABLE KEYONLY (ID BIGINT PRIMARY KEY)");
        StringBuilder values = new StringBuilder();
        for (int i = 1; i <= 1200; i++) {
            values.append(i == 1 ? "" : ", ").append('(').append(i).append(')');
        }
        exec(source, "INSERT INTO KEYONLY VALUES " + values);

        TableMeta table = new TableMeta();
        table.setName("KEYONLY");
        table.setPrimaryKeys(List.of("ID"));
        DataSyncService service = service(2000);
        CursorStrategy fullCompare = CursorStrategy.fullCompare("no usable cursor");

        DataSyncService.TableSyncResult seed = service.syncTable(
                source, target, table, fullCompare, new SyncProgress(), ctx);
        assertThat(seed.getRowsChanged()).isEqualTo(1200);

        ListAppender<ILoggingEvent> logs = LogCapture.attach(ThroughputMeter.class);
        try {
            DataSyncService.TableSyncResult idle = service.syncTable(
                    source, target, table, fullCompare, new SyncProgress(), ctx);

            assertThat(idle.isSuccess()).as(idle.getError()).isTrue();
            assertThat(idle.getRowsWritten()).as("整表又被读了一遍").isEqualTo(1200);
            assertThat(idle.getRowsChanged()).as("目标一行都没动").isZero();
        } finally {
            LogCapture.detach(ThroughputMeter.class, logs);
        }

        assertThat(LogCapture.messagesAt(Level.INFO, logs))
                .as("an idle re-read must not look like data movement")
                .isEmpty();
    }

    @Test
    void aKeyedFullCompareSeedStoresTheRowCountFingerprintThroughTheChunkedPath()
            throws SQLException {
        createItems(5);
        DataSyncService service = service(2);
        CursorStrategy fullCompare = CursorStrategy.fullCompare("no usable cursor");

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, itemsMeta(), fullCompare, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count("ITEMS")).isEqualTo(5);
        assertThat(result.getNewCursorValue()).isEqualTo("fc:5");
        verify(checkpoints).deleteByProjectIdAndTableName(7L, "ITEMS");
    }

    @Test
    void aKeylessTableKeepsTheClassicStreamedLoadAndNeverTouchesCheckpoints() throws SQLException {
        exec(source, "CREATE TABLE LOGS (LINE VARCHAR(50))");
        exec(target, "CREATE TABLE LOGS (LINE VARCHAR(50))");
        exec(source, "INSERT INTO LOGS VALUES ('a'), ('b'), ('c'), ('d'), ('e')");
        DataSyncService service = service(2);

        TableMeta table = new TableMeta();
        table.setName("LOGS"); // deliberately no primary key

        DataSyncService.TableSyncResult result = service.syncTable(source, target, table,
                CursorStrategy.fullCompare("no usable cursor"), new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count("LOGS")).isEqualTo(5);
        // A classic load checks for stale checkpoints but has none to delete here.
        verify(checkpoints).findByProjectIdAndTableName(7L, "LOGS");
        verify(checkpoints, never()).deleteByProjectIdAndTableName(7L, "LOGS");
        // Task book A1: a PK-less table's streamed load cannot resume, and the UI must say so
        // explicitly instead of leaving the user to discover it after an interruption.
        assertThat(result.getResumableLoad()).isFalse();
    }

    @Test
    void aCdcBaselineSkipsAKeylessTableInsteadOfFailingTheWholeBaseline() throws SQLException {
        exec(source, "CREATE TABLE LOGS (LINE VARCHAR(50))");
        exec(target, "CREATE TABLE LOGS (LINE VARCHAR(50))");
        exec(source, "INSERT INTO LOGS VALUES ('a'), ('b')");
        exec(target, "INSERT INTO LOGS VALUES ('existing')");
        DataSyncService service = service(2);
        TableMeta table = new TableMeta();
        table.setName("LOGS");

        DataSyncService.TableSyncResult result = service.syncTable(source, target, table,
                CursorStrategy.fullCompare("no usable cursor"), new SyncProgress(),
                ctx.toBuilder().cdcBaselineRun(true).build());

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(result.isSkipped()).isTrue();
        assertThat(result.getSkipReason()).contains("keyless table");
        assertThat(count("LOGS")).isEqualTo(1);
    }

    @Test
    void chunkSizeZeroDisablesChunkingEntirely() throws SQLException {
        createItems(5);
        DataSyncService service = service(0);

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count("ITEMS")).isEqualTo(5);
        assertThat(result.getNewCursorValue()).isEqualTo("5");
        verify(checkpoints).findByProjectIdAndTableName(7L, "ITEMS");
        verify(checkpoints, never()).deleteByProjectIdAndTableName(7L, "ITEMS");
        // A classic streamed load cannot resume, so the panel must not keep a stale promise.
        assertThat(result.getResumableLoad()).isFalse();
    }

    /**
     * Final review FIX 2: the sequential chunk loop is the SHARED polling engine, but a
     * CDC disable/rebaseline/shutdown whose join budget expired INTERRUPTS the thread —
     * and the load must then abort at the next chunk boundary instead of writing for
     * hours after "stopped". Chunk 0 (ids 1-2) commits and checkpoints; the checkpoint
     * save flips the interrupt flag exactly like CdcConsumerManager.ensureStopped does;
     * the next boundary aborts before completion.
     */
    @Test
    void anInterruptedSequentialLoadAbortsAtTheNextChunkBoundary() throws SQLException {
        createItems(5);
        doAnswer(invocation -> {
            Thread.currentThread().interrupt();
            return null;
        }).when(checkpoints).save(any(ChunkCheckpoint.class));
        DataSyncService service = service(2);

        try {
            assertThatThrownBy(() -> service.syncTable(
                    source, target, itemsMeta(), IDENTITY, new SyncProgress(), ctx))
                    .isInstanceOf(StopRequestedException.class);

            // Aborted BEFORE completion: only chunk 0 reached the target, the checkpoints
            // were kept (the load resumes instead of reloading) and no done-cursor was
            // produced — the CDC baseline riding this engine therefore stays NOT done.
            assertThat(count("ITEMS")).isEqualTo(2);
            verify(checkpoints, times(1)).save(any(ChunkCheckpoint.class));
            verify(checkpoints, never()).deleteByProjectIdAndTableName(7L, "ITEMS");
            // The flag deliberately stays SET: CdcBaselineService/CdcConsumer read it to
            // classify the abort as stop-requested (no ERROR hat) — never cleared here.
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();  // clear, so later tests on this thread are unaffected
        }
    }

    @Test
    void theRowCountAuditBowsOutForAPseudoColumnCursor() throws SQLException {
        createItems(5);
        DataSyncService service = service(2);
        SyncProgress progress = new SyncProgress();
        progress.setLastSyncValue("1234567");

        // ORA_ROWSCN exists only on the source; the target (H2 here, any real target in
        // production) has no such column to bound the comparison with.
        assertThat(service.auditSyncedRowCounts(source, target, itemsMeta(),
                CursorStrategy.rowScn("row-level SCN"), progress, ctx)).isNull();
    }

    /**
     * The throughput line is the one piece of evidence a customer is asked to send in when a
     * first full load is slow. It must say how much of the write share was commit wait: a
     * target whose commits cost seconds is fixed by fewer, larger commits, while slow row
     * work needs a different answer entirely — the summary cannot leave the two merged.
     */
    @Test
    void theThroughputLineCarvesCommitWaitOutOfTheWriteShare() throws SQLException {
        // At or above the meter's INFO threshold, so the line is actually emitted.
        createItems(1200);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(ThroughputMeter.class);
        try {
            // A target whose COMMIT costs real time, like a redo-log-bound production one.
            DataSyncService.TableSyncResult result = service(2000).syncTable(
                    source, slowCommit(target), itemsMeta(), IDENTITY, new SyncProgress(), ctx);

            assertThat(result.isSuccess()).as(result.getError()).isTrue();
        } finally {
            LogCapture.detach(ThroughputMeter.class, logs);
        }

        assertThat(LogCapture.messagesAt(Level.INFO, logs))
                .as("commit waits must be booked into their own share of the throughput line")
                .anyMatch(line -> line.contains("commit=") && !line.contains("commit=0%"));
    }

    /**
     * Row mapping ({@code ResultSet} → map) belongs to the read share. It used to be charged
     * to the write share as well, because the write window started at the timestamp taken
     * before the mapping instead of after it: with an expensive mapping (wide tables, LOBs)
     * that halved the apparent read share and inflated write, understating the commit
     * remainder the customer is asked to read.
     */
    @Test
    void theThroughputLineDoesNotChargeRowMappingTimeToTheWriteShare() throws SQLException {
        createItems(1000);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(ThroughputMeter.class);
        try {
            DataSyncService.TableSyncResult result = service(2000).syncTable(
                    slowMapping(source), target, itemsMeta(), IDENTITY, new SyncProgress(), ctx);
            assertThat(result.isSuccess()).as(result.getError()).isTrue();
        } finally {
            LogCapture.detach(ThroughputMeter.class, logs);
        }

        String line = LogCapture.messagesAt(Level.INFO, logs).stream()
                .filter(l -> l.contains("read="))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no throughput line: " + logs.list));
        int readPct = Integer.parseInt(line.replaceAll(".*read=(\\d+)%.*", "$1"));
        assertThat(readPct)
                .as("mapping is read work; the write share is cleanse+bind+addBatch only: %s", line)
                .isGreaterThanOrEqualTo(75);
    }

    /**
     * A page query that takes seconds before it yields its first row — a plan that scans
     * instead of seeking, a busy source — leaves the row loop looking healthy. The wait used
     * to fall outside the meter entirely, so the only symptom was a gap between chunk lines
     * and no way to attribute it. It belongs in the line, and in the elapsed time that
     * {@code rows/s} divides by.
     */
    @Test
    void theThroughputLineReportsTheWaitBeforeTheFirstRow() throws SQLException {
        createItems(1000);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(ThroughputMeter.class);
        try {
            DataSyncService.TableSyncResult result = service(2000).syncTable(
                    slowExecuteQuery(source, 200L), target, itemsMeta(), IDENTITY,
                    new SyncProgress(), ctx);
            assertThat(result.isSuccess()).as(result.getError()).isTrue();
        } finally {
            LogCapture.detach(ThroughputMeter.class, logs);
        }

        String line = LogCapture.messagesAt(Level.INFO, logs).stream()
                .filter(l -> l.contains("read="))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no throughput line: " + logs.list));
        assertThat(line).contains("query=");
        int queryPct = Integer.parseInt(line.replaceAll(".*query=(\\d+)%.*", "$1"));
        assertThat(queryPct)
                .as("time spent before the first row must not vanish from the line: %s", line)
                .isGreaterThanOrEqualTo(50);
        double elapsed = Double.parseDouble(line.replaceAll(".*elapsed=([0-9.]+)s.*", "$1"));
        assertThat(elapsed)
                .as("rows/s must divide by the real pass time, query wait included: %s", line)
                .isGreaterThanOrEqualTo(0.2);
    }

    /** Delegates everything to the real source, but makes every page query take {@code millis}. */
    private static Connection slowExecuteQuery(Connection real, long millis) {
        return (Connection) java.lang.reflect.Proxy.newProxyInstance(
                DataSyncServiceChunkedLoadTest.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (proxy, method, args) -> {
                    Object result = invoke(real, method, args);
                    if (result instanceof java.sql.PreparedStatement ps) {
                        return slowExecutingStatement(ps, millis);
                    }
                    return result;
                });
    }

    private static java.sql.PreparedStatement slowExecutingStatement(
            java.sql.PreparedStatement real, long millis) {
        return (java.sql.PreparedStatement) java.lang.reflect.Proxy.newProxyInstance(
                DataSyncServiceChunkedLoadTest.class.getClassLoader(),
                new Class<?>[] {java.sql.PreparedStatement.class},
                (proxy, method, args) -> {
                    if ("executeQuery".equals(method.getName())) {
                        try {
                            Thread.sleep(millis);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return invoke(real, method, args);
                });
    }

    /**
     * Delegates everything to the real source, but makes every fifth column read take 3ms —
     * the mapping cost of a wide or LOB-heavy table, without a wide table in the fixture.
     */
    private static Connection slowMapping(Connection real) {
        java.util.concurrent.atomic.AtomicInteger calls =
                new java.util.concurrent.atomic.AtomicInteger();
        return (Connection) java.lang.reflect.Proxy.newProxyInstance(
                DataSyncServiceChunkedLoadTest.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (proxy, method, args) -> {
                    Object result = invoke(real, method, args);
                    if (result instanceof java.sql.PreparedStatement ps) {
                        return slowStatement(ps, calls, java.sql.PreparedStatement.class);
                    }
                    if (result instanceof Statement statement) {
                        return slowStatement(statement, calls, Statement.class);
                    }
                    return result;
                });
    }

    private static Statement slowStatement(Statement real,
                                           java.util.concurrent.atomic.AtomicInteger calls,
                                           Class<?> iface) {
        return (Statement) java.lang.reflect.Proxy.newProxyInstance(
                DataSyncServiceChunkedLoadTest.class.getClassLoader(),
                new Class<?>[] {iface},
                (proxy, method, args) -> {
                    Object result = invoke(real, method, args);
                    if (result instanceof ResultSet rs && "executeQuery".equals(method.getName())) {
                        return slowResultSet(rs, calls);
                    }
                    return result;
                });
    }

    private static ResultSet slowResultSet(ResultSet real,
                                           java.util.concurrent.atomic.AtomicInteger calls) {
        return (ResultSet) java.lang.reflect.Proxy.newProxyInstance(
                DataSyncServiceChunkedLoadTest.class.getClassLoader(),
                new Class<?>[] {ResultSet.class},
                (proxy, method, args) -> {
                    if (("getObject".equals(method.getName())
                            || "getString".equals(method.getName()))
                            && calls.incrementAndGet() % 5 == 0) {
                        try {
                            Thread.sleep(3L);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return invoke(real, method, args);
                });
    }

    private static Object invoke(Object real, java.lang.reflect.Method method, Object[] args)
            throws Throwable {
        try {
            return method.invoke(real, args);
        } catch (java.lang.reflect.InvocationTargetException e) {
            throw e.getCause();
        }
    }

    /** Delegates everything to the real target, but makes every COMMIT take {@code millis}. */
    private static Connection slowCommit(Connection real) {
        return (Connection) java.lang.reflect.Proxy.newProxyInstance(
                DataSyncServiceChunkedLoadTest.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (proxy, method, args) -> {
                    if ("commit".equals(method.getName()) && (args == null || args.length == 0)) {
                        try {
                            Thread.sleep(20L);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    try {
                        return method.invoke(real, args);
                    } catch (java.lang.reflect.InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    /**
     * 采样分裂读桶首键必须走与 PkCursor 相同的归一化:Oracle / SQL Server 的时间主键裸
     * getObject 返回驱动私有对象(oracle.sql.TIMESTAMP / microsoft.sql.DateTimeOffset),
     * encodePk 无法序列化,时间主键表的并行全量会每次失败且无法续跑。用一个「getObject 返回
     * 私有对象、typed getter 返回 LocalDateTime」的 ResultSet 钉住归一化路径。
     */
    @Test
    void sampledKeysNormalizeVendorTemporalTypesLikeTheCursor() throws SQLException {
        DataSyncService service = service(2);
        TableMeta table = new TableMeta();
        table.setName("T");
        table.setPrimaryKeys(List.of("TS"));
        CursorStrategy strategy = CursorStrategy.timestamp("TS", Types.TIMESTAMP, "ts column");

        Connection conn = mock(Connection.class);
        PreparedStatement st = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        ResultSetMetaData md = mock(ResultSetMetaData.class);
        when(conn.prepareStatement(anyString())).thenReturn(st);
        when(st.executeQuery()).thenReturn(rs);
        when(rs.getMetaData()).thenReturn(md);
        when(md.getColumnType(1)).thenReturn(Types.TIMESTAMP);
        when(md.getColumnTypeName(1)).thenReturn("TIMESTAMP");
        when(rs.next()).thenReturn(true, false);
        Object vendorPrivate = new Object();   // 替身:oracle.sql.TIMESTAMP 这类驱动私有对象
        LocalDateTime wall = LocalDateTime.of(2025, 1, 1, 0, 0, 0);
        when(rs.getObject(1)).thenReturn(vendorPrivate);
        when(rs.getObject(1, LocalDateTime.class)).thenReturn(wall);

        List<List<Object>> boundaries = service.sampleKeys(conn, table, strategy, null, ctx, 2);

        assertThat(boundaries).hasSize(1);
        assertThat(boundaries.get(0).get(0)).isEqualTo(wall);
    }

    /**
     * An Oracle default NUMBER reports catalog precision 38, which used to disqualify it
     * from the cheap [MIN, MAX] range split and forced the NTILE sampling scan (seconds on
     * a 10M-row source). The exact values are what matter: an integral span within a long
     * takes the arithmetic split, a fractional or oversized key falls back to sampling.
     */
    @Test
    void theSpanIsDecidedByTheExactMinMaxNotTheCatalogPrecision() throws SQLException {
        exec(source, "CREATE TABLE WIDE_KEY (ID NUMERIC(38) PRIMARY KEY)");
        exec(source, "INSERT INTO WIDE_KEY VALUES (1), (2), (3)");
        DataSyncService.PkSpan span = service(1000).readPkSpan(source,
                numericKeyMeta("WIDE_KEY", 38, 0), "ID", IDENTITY, null, ctx);
        assertThat(span).isNotNull();
        assertThat(span.empty()).isFalse();
        assertThat(span.min()).isEqualTo(1);
        assertThat(span.max()).isEqualTo(3);

        exec(source, "CREATE TABLE FRACTIONAL_KEY (ID NUMERIC(10,2) PRIMARY KEY)");
        exec(source, "INSERT INTO FRACTIONAL_KEY VALUES (1.5)");
        assertThat(service(1000).readPkSpan(source,
                numericKeyMeta("FRACTIONAL_KEY", 10, 2), "ID", IDENTITY, null, ctx))
                .as("a fractional key cannot be cut with long bounds; sampling must handle it")
                .isNull();

        exec(source, "CREATE TABLE EMPTY_KEY (ID NUMERIC(38) PRIMARY KEY)");
        DataSyncService.PkSpan empty = service(1000).readPkSpan(source,
                numericKeyMeta("EMPTY_KEY", 38, 0), "ID", IDENTITY, null, ctx);
        assertThat(empty).isNotNull();
        assertThat(empty.empty()).isTrue();
    }

    private static TableMeta numericKeyMeta(String name, int precision, int scale) {
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.NUMERIC);
        id.setTypeName("NUMERIC");
        id.setSize(precision);
        id.setDecimalDigits(scale);
        TableMeta table = new TableMeta();
        table.setName(name);
        table.setColumns(List.of(id));
        table.setPrimaryKeys(List.of("ID"));
        return table;
    }

    private DataSyncService service(int chunkSize) {
        SyncProperties properties = new SyncProperties();
        properties.setChunkSize(chunkSize);
        return new DataSyncService(properties, checkpoints);
    }

    private void createItems(int rows) throws SQLException {
        exec(source, "CREATE TABLE ITEMS (ID BIGINT PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID BIGINT PRIMARY KEY, NAME VARCHAR(50))");
        for (int i = 1; i <= rows; i++) {
            exec(source, "INSERT INTO ITEMS VALUES (" + i + ", '" + (char) ('a' + i - 1) + "')");
        }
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

    /** Same shape as {@link #itemsMeta()}, with a binary key the JSON boundary cannot hold. */
    /** ITEMS' shape plus a timestamp cursor column for the resume-window test. */
    private TableMeta eventsMeta() {
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.BIGINT);
        ColumnMeta updatedAt = new ColumnMeta();
        updatedAt.setName("UPDATED_AT");
        updatedAt.setJdbcType(Types.TIMESTAMP);
        ColumnMeta name = new ColumnMeta();
        name.setName("NAME");
        name.setJdbcType(Types.VARCHAR);

        TableMeta table = new TableMeta();
        table.setName("EVENTS");
        table.setPrimaryKeys(List.of("ID"));
        table.setColumns(List.of(id, updatedAt, name));
        return table;
    }

    /** One timestamp cell in the same Instant encoding {@code readHighWatermark} stores. */
    private String instantOf(String sql) throws SQLException {
        try (Statement st = source.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getTimestamp(1).toInstant().toString() : null;
        }
    }

    private String targetNameOf(long id) throws SQLException {
        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT NAME FROM EVENTS WHERE ID = " + id)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private TableMeta binItemsMeta() {
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.VARBINARY);
        ColumnMeta name = new ColumnMeta();
        name.setName("NAME");
        name.setJdbcType(Types.VARCHAR);

        TableMeta table = new TableMeta();
        table.setName("BIN_ITEMS");
        table.setPrimaryKeys(List.of("ID"));
        table.setColumns(List.of(id, name));
        return table;
    }

    private long count(String tableName) throws SQLException {
        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + tableName)) {
            return rs.next() ? rs.getLong(1) : -1;
        }
    }

    private void exec(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    @Test
    void aSmallTableSkipsChunkingAndItsCheckpoints() throws SQLException {
        createItems(5);
        TableMeta meta = itemsMeta();
        meta.setApproximateRowCount(10L);   // under the 50k fast-path threshold
        DataSyncService service = service(2);

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, meta, IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count("ITEMS")).isEqualTo(5);
        // One streamed read, no per-chunk checkpoints: nothing to save, nothing to clear.
        assertThat(result.getResumableLoad()).isFalse();
        verify(checkpoints, never()).save(any(ChunkCheckpoint.class));
        verify(checkpoints, never()).deleteByProjectIdAndTableName(anyLong(), anyString());
    }

    @Test
    void aTableAboveTheFastPathThresholdStillChunks() throws SQLException {
        createItems(5);
        TableMeta meta = itemsMeta();
        meta.setApproximateRowCount(9_000_000L);
        DataSyncService service = service(2);

        DataSyncService.TableSyncResult result = service.syncTable(
                source, target, meta, IDENTITY, new SyncProgress(), ctx);

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(result.getResumableLoad()).isTrue();
        verify(checkpoints, times(3)).save(any(ChunkCheckpoint.class));
    }
}
