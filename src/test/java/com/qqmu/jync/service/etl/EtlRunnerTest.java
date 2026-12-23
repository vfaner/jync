package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Types;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.converter.SqlDialectFactory;

/**
 * Runs the ETL copy loop against two H2 databases. The source is read through the customer's
 * SQL, the target is written row by row; nothing here touches the real-time sync engine.
 */
class EtlRunnerTest {

    private static final String SOURCE_URL =
            "jdbc:h2:mem:etl-src-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1";
    private static final String TARGET_URL =
            "jdbc:h2:mem:etl-dst-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1";

    private final MemoryCheckpoints checkpoints = new MemoryCheckpoints();
    private final EtlRunner runner = new EtlRunner(
            new SqlDialectFactory(List.of(), new GenericSqlDialect()), checkpoints);
    private final EtlConnectionProvider connections = config -> {
        String url = config.getId() == null ? TARGET_URL : config.getId() == 1L
                ? SOURCE_URL : TARGET_URL;
        return DriverManager.getConnection(url, "sa", "");
    };

    private DatabaseConfig source;
    private DatabaseConfig target;

    @BeforeEach
    void setUp() throws SQLException {
        reset(SOURCE_URL);
        reset(TARGET_URL);
        source = config(1L);
        target = config(2L);
    }

    @AfterEach
    void tearDown() {
        checkpoints.values.clear();
        checkpoints.failOnSave = false;
        checkpoints.failOnClear = false;
    }

    @Test
    void overwriteReplacesTheTargetContents() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'c')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO dst VALUES (99, 'stale')");

        EtlRunResult result = runner.run(task("SELECT id, name FROM src", "dst",
                EtlWriteMode.OVERWRITE), source, target, connections);

        assertThat(result.success()).isTrue();
        assertThat(result.rowsRead()).isEqualTo(3);
        assertThat(result.rowsWritten()).isEqualTo(3);
        assertThat(rows("SELECT id, name FROM dst ORDER BY id"))
                .containsExactly("1|a", "2|b", "3|c");
    }

    @Test
    void legacyTaskWithoutWriteModeOverwritesTheTargetContents() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'c')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO dst VALUES (99, 'stale')");
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.OVERWRITE);
        task.setWriteMode(null);

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isTrue();
        assertThat(rows("SELECT id, name FROM dst ORDER BY id"))
                .containsExactly("1|a", "2|b", "3|c");
    }

    @Test
    void anIdentityTargetColumnIsLeftToTheTarget() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (5, 'x')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,"
                + " name VARCHAR(20))");

        EtlRunResult result = runner.run(task("SELECT id, name FROM src", "dst",
                EtlWriteMode.APPEND), source, target, connections);

        assertThat(result.success()).isTrue();
        // Writing the source id into GENERATED ALWAYS would fail on SQL Server/PostgreSQL;
        // the target must generate it, and the remaining columns still load.
        assertThat(rows("SELECT name FROM dst")).containsExactly("x");
        assertThat(result.skippedColumns()).anySatisfy(column ->
                assertThat(column).isEqualToIgnoringCase("id"));
    }

    @Test
    void recordsTheSelectedWritePathAndRunFigures() throws SQLException {
        EtlPathStats.clear();
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))");
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.OVERWRITE);

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isTrue();
        EtlPathStats.Decision decision = EtlPathStats.snapshot(task.getId());
        assertThat(decision).isNotNull();
        assertThat(decision.path()).isEqualTo(EtlPathStats.Path.BATCH_INSERT);
        assertThat(decision.reason()).isEqualTo(EtlPathStats.Reason.WRITE_MODE);
        assertThat(decision.rowsRead()).isEqualTo(2);
        assertThat(decision.rowsWritten()).isEqualTo(2);
        assertThat(decision.durationNanos()).isGreaterThanOrEqualTo(0);
        EtlPathStats.clear();
    }

    @Test
    void appendKeepsExistingRows() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO dst VALUES (99, 'old')");

        EtlRunResult result = runner.run(task("SELECT id, name FROM src", "dst",
                EtlWriteMode.APPEND), source, target, connections);

        assertThat(result.success()).isTrue();
        assertThat(rows("SELECT id FROM dst ORDER BY id")).containsExactly("1", "2", "99");
    }

    /**
     * The extraction often selects more than the existing target carries. Writing only the
     * intersection keeps the run usable; the skipped labels are reported so an accidental typo
     * stays visible instead of turning into a silent subset.
     */
    @Test
    void aResultColumnTheExistingTargetLacksIsSkippedAndReported() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");

        EtlRunResult result = runner.run(task("SELECT id, name FROM src", "dst",
                EtlWriteMode.APPEND), source, target, connections);

        assertThat(result.success()).as("run failed: %s", result.errorMessage()).isTrue();
        assertThat(result.rowsWritten()).isEqualTo(1);
        assertThat(rows("SELECT id FROM dst")).containsExactly("1");
        assertThat(result.skippedColumns()).hasSize(1);
        assertThat(result.skippedColumns().get(0)).isEqualToIgnoringCase("name");
    }

    /**
     * Skipping unmatched columns must not degrade into writing nothing. An OVERWRITE whose
     * result shares no column with the target is a configuration error, and it is detected
     * before the pre-sql or the write-mode DELETE runs: otherwise the operator would lose the
     * old contents and gain no new ones.
     */
    @Test
    void aTargetSharingNoResultColumnFailsBeforeThePreSqlAndTheDelete() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a')");
        execute(TARGET_URL, "CREATE TABLE dst (other INT)", "INSERT INTO dst VALUES (99)");
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.OVERWRITE);
        task.setPreSql("DELETE FROM dst");

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        assertThat(result.errorMessage()).isEqualTo("error.etl.target.noColumns");
        assertThat(rows("SELECT other FROM dst")).as("neither pre-sql nor DELETE ran")
                .containsExactly("99");
    }

    /**
     * An upsert matches a row by its key, so a key column the target does not carry would
     * insert every row again on every run. That is a program error, raised before writing.
     */
    @Test
    void anUpsertKeyTheTargetLacksFailsBeforeAnyRowIsWritten() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a')");
        execute(TARGET_URL, "CREATE TABLE dst (name VARCHAR(20))");
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id");

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        assertThat(result.errorMessage())
                .contains("error.etl.upsertKey.targetMissing")
                .containsIgnoringCase("id");
        assertThat(rows("SELECT name FROM dst")).isEmpty();
    }

    @Test
    void createsTheTargetTableWhenItDoesNotExist() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a')");

        EtlRunResult result = runner.run(task("SELECT id, name FROM src", "dst",
                EtlWriteMode.OVERWRITE), source, target, connections);

        assertThat(result.success()).isTrue();
        assertThat(rows("SELECT id, name FROM dst")).containsExactly("1|a");
    }

    @Test
    void rangeOverwriteDeletesOnlyTheConfiguredRange() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'c')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT, name VARCHAR(20))",
                "INSERT INTO dst VALUES (1, 'old'), (2, 'old'), (99, 'keep')");

        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.RANGE_OVERWRITE);
        task.setRangeCondition("id < 4");
        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isTrue();
        assertThat(rows("SELECT id, name FROM dst ORDER BY id"))
                .containsExactly("1|a", "2|b", "3|c", "99|keep");
    }

    /**
     * A completed range refresh is one generation, not a high-water mark. If the checkpoint
     * survived a successful run, the next scheduled run would skip the range delete and read
     * only the keys above the last one — a source-side update or delete inside the range could
     * never reach the target again, and pre-sql would never run. The next run must therefore
     * start from zero, exactly like the first one.
     */
    @Test
    void aCompletedRangeOverwriteStartsTheNextRunFromScratch() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO dst VALUES (1, 'a'), (2, 'b'), (99, 'keep')");
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.RANGE_OVERWRITE);
        task.setResumeKeyColumn("id");
        task.setRangeCondition("id < 3");

        assertThat(runner.run(task, source, target, connections).success()).isTrue();
        assertThat(checkpoints.load(7L)).as("a finished generation leaves no checkpoint").isNull();

        // The source rewrites an in-range row after the first run; the scheduled refresh must
        // carry that change even though its key is below the first run's last key.
        execute(SOURCE_URL, "UPDATE src SET name = 'fresh' WHERE id = 1");

        assertThat(runner.run(task, source, target, connections).success()).isTrue();
        assertThat(rows("SELECT id, name FROM dst ORDER BY id"))
                .containsExactly("1|fresh", "2|b", "99|keep");
    }

    /**
     * Only APPEND and RANGE_OVERWRITE are resumable, and both insert plain rows: swallowing a
     * checkpoint save failure would report SUCCESS while the next resume replays the last
     * committed batch and duplicates it. Stop the run instead, keeping the target batch.
     */
    @Test
    void aCheckpointSaveFailureStopsTheResumableRunInsteadOfReportingSuccess()
            throws SQLException {
        for (EtlWriteMode mode : List.of(EtlWriteMode.APPEND, EtlWriteMode.RANGE_OVERWRITE)) {
            reset(SOURCE_URL);
            reset(TARGET_URL);
            execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                    "INSERT INTO src VALUES (1, 'a')");
            execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))");
            EtlTask task = task("SELECT id, name FROM src", "dst", mode);
            task.setResumeKeyColumn("id");
            if (mode == EtlWriteMode.RANGE_OVERWRITE) {
                task.setRangeCondition("id < 99");
            }
            checkpoints.values.clear();
            checkpoints.failOnSave = true;

            EtlRunResult result = runner.run(task, source, target, connections);

            assertThat(result.success()).as("%s: %s", mode, result.errorMessage()).isFalse();
            assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
            assertThat(result.errorMessage()).isEqualTo("error.etl.checkpoint.save");
            assertThat(result.rowsWritten()).isEqualTo(1);
            assertThat(rows("SELECT id FROM dst")).as("the committed batch stays")
                    .containsExactly("1");
            assertThat(checkpoints.load(7L)).as("no newer checkpoint was recorded").isNull();
        }
    }

    @Test
    void aLeaseLostBeforeInlineCommitRollsBackTheBatchAndSavesNoCheckpoint()
            throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))");
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.APPEND);
        task.setResumeKeyColumn("id");
        AtomicInteger checks = new AtomicInteger();

        EtlRunResult result = runnerWithBatchSize(2).run(task, source, target, connections,
                (read, written) -> { }, null, () -> checks.incrementAndGet() <= 2);

        assertThat(result.success()).isFalse();
        assertThat(result.errorMessage()).isEqualTo("error.etl.leaseLost");
        assertThat(result.rowsWritten()).isZero();
        assertThat(rows("SELECT id FROM dst")).isEmpty();
        assertThat(checkpoints.load(7L)).isNull();
    }

    @Test
    void aLeaseLostBeforeTrailingCommitRollsBackTheLastBatch() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))");
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.APPEND);
        task.setResumeKeyColumn("id");
        AtomicInteger checks = new AtomicInteger();

        EtlRunResult result = runnerWithBatchSize(10).run(task, source, target, connections,
                (read, written) -> { }, null, () -> checks.incrementAndGet() <= 1);

        assertThat(result.success()).isFalse();
        assertThat(result.errorMessage()).isEqualTo("error.etl.leaseLost");
        assertThat(result.rowsWritten()).isZero();
        assertThat(rows("SELECT id FROM dst")).isEmpty();
        assertThat(checkpoints.load(7L)).isNull();
    }

    @Test
    void aLeaseLostBeforeEmptySourceCommitRollsBackTheWriteModeDelete() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO dst VALUES (99, 'keep')");
        AtomicInteger checks = new AtomicInteger();

        EtlRunResult result = runnerWithBatchSize(10).run(
                task("SELECT id, name FROM src", "dst", EtlWriteMode.OVERWRITE),
                source, target, connections, (read, written) -> { }, null,
                () -> checks.incrementAndGet() <= 1);

        assertThat(result.success()).isFalse();
        assertThat(result.errorMessage()).isEqualTo("error.etl.leaseLost");
        assertThat(rows("SELECT id FROM dst")).containsExactly("99");
    }

    @Test
    void cancellationDuringFlushRollsBackTheBatchInsteadOfCommittingIt() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))");
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.APPEND);
        task.setResumeKeyColumn("id");
        EtlRunControl control = new EtlRunControl(0);
        EtlRunControl.Handle handle = control.registerTask(7L, null);
        EtlConnectionProvider cancelOnFlush = config -> {
            Connection real = DriverManager.getConnection(urlOf(config), "sa", "");
            if (config.getId() != null && config.getId() == 1L) {
                return real;
            }
            return (Connection) Proxy.newProxyInstance(
                    EtlRunnerTest.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        Object result = BatchCounter.invoke(method, real, args);
                        if (result instanceof PreparedStatement statement
                                && args != null && args.length > 0
                                && args[0] instanceof String sql
                                && sql.stripLeading().toLowerCase(Locale.ROOT)
                                        .startsWith("insert")) {
                            return Proxy.newProxyInstance(
                                    EtlRunnerTest.class.getClassLoader(),
                                    new Class<?>[]{PreparedStatement.class},
                                    (p, m, a) -> {
                                        Object out = BatchCounter.invoke(m, statement, a);
                                        if ("executeBatch".equals(m.getName())) {
                                            control.cancelTask(7L);
                                        }
                                        return out;
                                    });
                        }
                        return result;
                    });
        };

        EtlRunResult result = runnerWithBatchSize(10).run(task, source, target, cancelOnFlush,
                (read, written) -> { }, handle);

        assertThat(result.success()).isFalse();
        assertThat(result.canceled()).isTrue();
        assertThat(result.rowsWritten()).isZero();
        assertThat(rows("SELECT id FROM dst")).isEmpty();
        assertThat(checkpoints.load(7L)).isNull();
    }

    private EtlRunner runnerWithBatchSize(int batchSize) {
        SyncProperties properties = new SyncProperties();
        properties.setBatchSize(batchSize);
        return new EtlRunner(new SqlDialectFactory(List.of(), new GenericSqlDialect()),
                checkpoints,
                (config, conns) -> new JdbcEtlSource(conns.open(config), config),
                properties, Clock.systemDefaultZone());
    }

    @Test
    void aCompletedRangeMarkerStartsAFreshGenerationInsteadOfResuming() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO dst VALUES (1, 'old'), (2, 'old'), (99, 'keep')");
        checkpoints.save(7L, EtlCheckpointValue.COMPLETED,
                EtlCheckpointValue.COMPLETED_VALUE);
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.RANGE_OVERWRITE);
        task.setResumeKeyColumn("id");
        task.setRangeCondition("id < 3");

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).as("run failed: %s", result.errorMessage()).isTrue();
        assertThat(result.rowsRead()).isEqualTo(2);
        assertThat(rows("SELECT id, name FROM dst ORDER BY id"))
                .containsExactly("1|a", "2|b", "99|keep");
        assertThat(checkpoints.load(7L)).isNull();
    }

    @Test
    void aPreviousFailedCheckpointClearStillStartsTheNextRangeFresh()
            throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO dst VALUES (1, 'old'), (99, 'keep')");
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.RANGE_OVERWRITE);
        task.setResumeKeyColumn("id");
        task.setRangeCondition("id < 3");
        checkpoints.failOnClear = true;
        checkpoints.failOnMarker = true;

        EtlRunResult first = runner.run(task, source, target, connections);

        assertThat(first.success()).isFalse();
        assertThat(first.errorMessage()).isEqualTo("error.etl.checkpoint.clear");
        // Simulate the task history the service records for that failed run.
        task.setLastRunResult("FAILED side=PROGRAM error=error.etl.checkpoint.clear");
        checkpoints.failOnClear = false;
        checkpoints.failOnMarker = false;
        execute(SOURCE_URL, "UPDATE src SET name = 'fresh' WHERE id = 1");

        EtlRunResult second = runner.run(task, source, target, connections);

        assertThat(second.success()).as("run failed: %s", second.errorMessage()).isTrue();
        assertThat(second.rowsRead()).isEqualTo(2);
        assertThat(rows("SELECT id, name FROM dst ORDER BY id"))
                .containsExactly("1|fresh", "2|b", "99|keep");
    }

    @Test
    void aFailedRangeCheckpointClearLeavesACompletionMarkerForTheNextRun() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO dst VALUES (1, 'old'), (99, 'keep')");
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.RANGE_OVERWRITE);
        task.setResumeKeyColumn("id");
        task.setRangeCondition("id < 3");
        checkpoints.failOnClear = true;

        EtlRunResult first = runner.run(task, source, target, connections);

        assertThat(first.success()).as("run failed: %s", first.errorMessage()).isTrue();
        assertThat(rows("SELECT id, name FROM dst ORDER BY id"))
                .containsExactly("1|a", "99|keep");
        EtlCheckpointValue marker = checkpoints.load(7L);
        assertThat(marker).isNotNull();
        assertThat(marker.isCompleted()).isTrue();

        // The source rewrites a row after the failed clear. The next run must treat the
        // range as a new generation, not resume past id=1 and leave the stale value behind.
        checkpoints.failOnClear = false;
        execute(SOURCE_URL, "UPDATE src SET name = 'fresh' WHERE id = 1");

        EtlRunResult second = runner.run(task, source, target, connections);

        assertThat(second.success()).as("run failed: %s", second.errorMessage()).isTrue();
        assertThat(second.rowsRead()).isEqualTo(1);
        assertThat(rows("SELECT id, name FROM dst ORDER BY id"))
                .containsExactly("1|fresh", "99|keep");
        assertThat(checkpoints.load(7L)).isNull();
    }

    /** A connection edited after save must not feed quotes/semicolons into target SQL. */
    @Test
    void anUnsafeTargetSchemaIsRefusedBeforeConnecting() {
        DatabaseConfig unsafe = config(2L);
        unsafe.setSchemaName("public; DROP TABLE dst");

        EtlRunResult result = runner.run(
                task("SELECT id FROM src", "dst", EtlWriteMode.OVERWRITE),
                source, unsafe, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        assertThat(result.errorMessage()).isEqualTo("error.etl.targetSchema.invalid");
    }

    @Test
    void appendResumesAfterTheCheckpointedKey() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO dst VALUES (1, 'a'), (2, 'b'), (3, 'c')");
        checkpoints.save(7L, Types.INTEGER, "3");

        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.APPEND);
        task.setResumeKeyColumn("id");
        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isTrue();
        assertThat(result.rowsRead()).isEqualTo(2);
        assertThat(rows("SELECT id FROM dst ORDER BY id"))
                .containsExactly("1", "2", "3", "4", "5");
        assertThat(checkpoints.load(7L).value()).isEqualTo("5");
    }

    /**
     * A NULL resume key cannot be resumed: the continuation query is {@code WHERE key > ?},
     * and three-valued logic never matches NULL. A full run copies the row once, then every
     * later run silently excludes it while still reporting SUCCESS — permanent row loss.
     * The only run that can see the NULL key is the full one, so it must fail there.
     */
    @Test
    void aNullResumeKeyFailsTheFullRunInsteadOfLosingRowsOnEveryContinuation()
            throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (NULL, 'b')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT, name VARCHAR(20))");

        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.APPEND);
        task.setResumeKeyColumn("id");
        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        assertThat(result.errorMessage())
                .contains("error.etl.resumeKey.null")
                .containsIgnoringCase("id");
        assertThat(checkpoints.load(7L)).as("no checkpoint past a NULL key").isNull();
        assertThat(rows("SELECT id FROM dst")).as("the batch is rolled back").isEmpty();
    }

    /**
     * The resume key is only read by the modes that resume. The form hides it for the others
     * but still submits it, so a value left there must not make a run fail over a field the
     * mode never executes — and the run must agree with save, which accepts the same value.
     */
    @Test
    void aResumeKeyInAModeThatNeverReadsItDoesNotFailTheRun() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY)",
                "INSERT INTO src VALUES (1)");

        EtlTask task = task("SELECT id FROM src", "dst", EtlWriteMode.OVERWRITE);
        task.setResumeKeyColumn("id; DROP TABLE dst");
        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).as("run failed: %s", result.errorMessage()).isTrue();
        assertThat(rows("SELECT id FROM dst")).containsExactly("1");

        // The same value is a defect in a mode that does use the key.
        EtlTask appending = task("SELECT id FROM src", "dst", EtlWriteMode.APPEND);
        appending.setResumeKeyColumn("id; DROP TABLE dst");
        EtlRunResult refused = runner.run(appending, source, target, connections);

        assertThat(refused.success()).isFalse();
        assertThat(refused.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        assertThat(refused.errorMessage()).contains("error.etl.resumeKey.invalidDetail");
    }

    /**
     * The checkpoint column holds 1024 characters. A longer key would fail only at the JPA
     * flush, after the batch was committed — every retry then re-reads and re-inserts the same
     * batch. Detect it while reading the row, before anything is written.
     */
    @Test
    void aResumeKeyLongerThanTheCheckpointColumnFailsBeforeTheBatchIsCommitted()
            throws SQLException {
        String tooLong = "k".repeat(1100);
        execute(SOURCE_URL, "CREATE TABLE src (id VARCHAR(2000), name VARCHAR(20))",
                "INSERT INTO src VALUES ('" + tooLong + "', 'a')");
        execute(TARGET_URL, "CREATE TABLE dst (id VARCHAR(2000), name VARCHAR(20))");

        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.APPEND);
        task.setResumeKeyColumn("id");
        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        assertThat(result.errorMessage()).contains("error.etl.resumeKey.tooLong");
        assertThat(rows("SELECT id FROM dst")).as("nothing committed before the key check")
                .isEmpty();
        assertThat(checkpoints.load(7L)).isNull();
    }

    /**
     * A continuation reads only the keys after the checkpoint. Running the pre-sql again would
     * let its documented cleanup DELETE remove the rows the first run already committed, and the
     * continuation query would never bring them back.
     */
    @Test
    void aContinuationRunDoesNotReplayThePreSqlThatWouldDeleteItsCommittedRows()
            throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO dst VALUES (1, 'a'), (2, 'b'), (3, 'c')");
        checkpoints.save(7L, Types.INTEGER, "3");

        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.APPEND);
        task.setResumeKeyColumn("id");
        task.setPreSql("DELETE FROM dst");
        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).as("run failed: %s", result.errorMessage()).isTrue();
        assertThat(result.rowsRead()).isEqualTo(2);
        assertThat(rows("SELECT id FROM dst ORDER BY id"))
                .containsExactly("1", "2", "3", "4", "5");
    }

    /** The skip belongs to continuations only: a first run still relies on its pre-sql. */
    @Test
    void aFirstRunStillRunsThePreSql() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY)", "INSERT INTO src VALUES (4)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY)",
                "INSERT INTO dst VALUES (99)");

        EtlTask task = task("SELECT id FROM src", "dst", EtlWriteMode.APPEND);
        task.setResumeKeyColumn("id");
        task.setPreSql("DELETE FROM dst WHERE id = 99");
        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).as("run failed: %s", result.errorMessage()).isTrue();
        assertThat(rows("SELECT id FROM dst ORDER BY id")).containsExactly("4");
    }

    /**
     * The customer re-runs the same extraction to refresh a table: rows whose key already
     * exists must take the new values, the missing ones must be inserted, and rows outside the
     * result must survive.
     */
    @Test
    void upsertUpdatesExistingKeysAndInsertsTheMissingRows() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'c')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO dst VALUES (1, 'old'), (2, 'stale'), (99, 'keep')");

        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id");
        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isTrue();
        assertThat(result.rowsWritten()).isEqualTo(3);
        assertThat(rows("SELECT id, name FROM dst ORDER BY id"))
                .containsExactly("1|a", "2|b", "3|c", "99|keep");
    }

    /**
     * A resume key is documented for APPEND and RANGE_OVERWRITE only. Treating it as active
     * in UPSERT mode would read only the keys after the checkpoint, so a later run would
     * never re-apply a changed row whose key was already loaded — the exact opposite of the
     * mode's contract.
     */
    @Test
    void upsertIgnoresTheCheckpointAndReappliesEveryRow() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'fresh'), (2, 'b'), (3, 'c')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO dst VALUES (1, 'stale'), (2, 'b'), (3, 'c')");
        checkpoints.save(7L, Types.INTEGER, "3");

        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id");
        task.setResumeKeyColumn("id");
        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isTrue();
        assertThat(result.rowsRead()).isEqualTo(3);
        assertThat(rows("SELECT id, name FROM dst ORDER BY id"))
                .containsExactly("1|fresh", "2|b", "3|c");
        // The stale checkpoint is neither loaded nor advanced.
        assertThat(checkpoints.load(7L).value()).isEqualTo("3");
    }

    @Test
    void upsertMatchesOnEveryConfiguredKeyColumn() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (tenant INT, id INT, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 10, 'a'), (2, 10, 'b')");
        execute(TARGET_URL, "CREATE TABLE dst (tenant INT, id INT, name VARCHAR(20))",
                "INSERT INTO dst VALUES (1, 10, 'old'), (1, 11, 'keep')");

        EtlTask task = task("SELECT tenant, id, name FROM src", "dst", EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("tenant, id");
        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isTrue();
        assertThat(rows("SELECT tenant, id, name FROM dst ORDER BY tenant, id"))
                .containsExactly("1|10|a", "1|11|keep", "2|10|b");
    }

    /**
     * Pruning applies to every write mode, including the emulated upsert: the update and
     * insert statements must agree on the same column list, or the key positions bind the
     * wrong values.
     */
    @Test
    void anUpsertSkipsANonKeyColumnTheExistingTargetLacks() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY)", "INSERT INTO dst VALUES (1)");
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id");

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).as("run failed: %s", result.errorMessage()).isTrue();
        assertThat(rows("SELECT id FROM dst ORDER BY id")).containsExactly("1", "2");
        assertThat(result.skippedColumns()).hasSize(1);
    }

    /**
     * An extraction can repeat a label without meaning to (`SELECT a.id, b.id` from a join).
     * The INSERT cannot name the same column twice, so the run could only fail after the
     * write-mode DELETE had already emptied the target. The metadata is read before anything is
     * deleted, so the run stops there instead.
     */
    @Test
    void aRepeatedResultColumnLabelFailsBeforeThePreSqlAndTheDelete() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)", "INSERT INTO dst VALUES (99)");
        EtlTask task = task("SELECT id, name AS id FROM src", "dst", EtlWriteMode.OVERWRITE);
        task.setPreSql("DELETE FROM dst");

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        assertThat(result.errorMessage()).contains("error.etl.column.duplicate")
                .containsIgnoringCase("id");
        assertThat(rows("SELECT id FROM dst")).as("neither pre-sql nor DELETE ran")
                .containsExactly("99");
    }

    /**
     * The NULL-key guard indexes the written row, which is pruned. Naming the column from the
     * full extraction result would blame an unrelated source-only column.
     */
    @Test
    void aNullUpsertKeyIsNamedByItsWrittenColumnEvenWhenAnEarlierColumnWasSkipped()
            throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (extra VARCHAR(20), id INT)",
                "INSERT INTO src VALUES ('x', NULL)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");
        EtlTask task = task("SELECT extra, id FROM src", "dst", EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id");

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        assertThat(result.errorMessage())
                .isEqualToIgnoringCase("error.etl.upsertKey.null:id");
    }

    @Test
    void aUpsertKeyConfiguredTwiceIsAppliedOnce() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a')");
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id, id");

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).as("run failed: %s", result.errorMessage()).isTrue();
        assertThat(rows("SELECT id, name FROM dst")).containsExactly("1|a");
    }

    @Test
    void upsertCreatesTheTargetTableWithTheConfiguredPrimaryKey() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a')");
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id");

        assertThat(runner.run(task, source, target, connections).success()).isTrue();

        // The key the upsert matches on must actually be enforced: a second row with the
        // same key cannot slip in.
        assertThatThrownBy(() -> execute(TARGET_URL, "INSERT INTO dst VALUES (1, 'dup')"))
                .isInstanceOf(SQLException.class);
    }

    /**
     * A NULL key can never match a row: the UPDATE predicate is never true and a MySQL unique
     * index accepts repeated NULLs, so the emulation would insert another copy on every run.
     * The run must say which column is at fault instead of duplicating rows silently.
     */
    @Test
    void upsertRejectsARowWhoseConfiguredKeyIsNull() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))",
                "INSERT INTO src VALUES (NULL, 'a'), (1, 'b')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT, name VARCHAR(20))");
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id");

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        // The label is the driver's: H2 folds an unquoted result label to upper case.
        assertThat(result.errorMessage())
                .contains("error.etl.upsertKey.null")
                .containsIgnoringCase("id");
        assertThat(rows("SELECT id FROM dst")).isEmpty();
    }

    @Test
    void upsertWithoutAKeyColumnIsRejectedBeforeTheTargetIsTouched() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)", "INSERT INTO src VALUES (1)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)", "INSERT INTO dst VALUES (7)");

        EtlRunResult result = runner.run(task("SELECT id FROM src", "dst",
                EtlWriteMode.UPSERT), source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        assertThat(rows("SELECT id FROM dst")).containsExactly("7");
    }

    @Test
    void upsertWithAKeyMissingFromTheResultFailsBeforeTheTableIsCreated() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)", "INSERT INTO src VALUES (1)");
        EtlTask task = task("SELECT id FROM src", "dst", EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("tenant_id");

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        assertThat(result.errorMessage()).contains("tenant_id");
        try (Connection targetConnection = DriverManager.getConnection(TARGET_URL, "sa", "")) {
            assertThat(EtlSqlSupport.exists(targetConnection, "dst")).isFalse();
        }
    }

    /**
     * A steady-state upsert touches mostly existing keys, and the emulation used to run one
     * UPDATE round trip per row. The UPDATEs are sent as one batch per transaction instead;
     * rows whose update matched nothing (or whose count the driver will not report) are then
     * probed and inserted individually, so correctness does not depend on the count alone.
     */
    @Test
    void emulatedUpsertSendsTheUpdatesAsOneBatch() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'c')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO dst VALUES (1, 'old'), (2, 'old')");

        BatchCounter counter = new BatchCounter();
        EtlConnectionProvider counting = config -> counter.wrap(
                DriverManager.getConnection(urlOf(config), "sa", ""));

        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id");
        EtlRunResult result = runner.run(task, source, target, counting);

        assertThat(result.success()).as("run failed: %s", result.errorMessage()).isTrue();
        assertThat(rows("SELECT id, name FROM dst ORDER BY id"))
                .containsExactly("1|a", "2|b", "3|c");
        assertThat(counter.calls("update", "addBatch"))
                .as("one batched UPDATE per source row")
                .isEqualTo(3);
        assertThat(counter.calls("update", "executeBatch"))
                .as("the batch is sent once, not once per row")
                .isEqualTo(1);
        assertThat(counter.calls("update", "executeUpdate"))
                .as("no per-row UPDATE round trips")
                .isZero();
    }

    /**
     * A source query may legitimately return the same key twice. Sequential writes end with the
     * last row's values, and batching must not change that: the first occurrence's update finds
     * no row, and inserting both would either duplicate the key or keep the first row.
     */
    @Test
    void aDuplicateKeyInsideOneBatchKeepsTheLastRow() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'first'), (2, 'x'), (1, 'last')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))");

        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id");
        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).as("run failed: %s", result.errorMessage()).isTrue();
        assertThat(rows("SELECT id, name FROM dst ORDER BY id"))
                .containsExactly("1|last", "2|x");
    }

    /**
     * "Last row wins" must not depend on Java's equality of the key values. A case-insensitive
     * collation, a padded CHAR or a DECIMAL scale makes two values collide in the target whose
     * in-memory forms differ, so a de-duplication map keyed by {@code equals} would keep the
     * first row where the old sequential writes ended with the last one.
     */
    @Test
    void theLastDuplicateWinsEvenWhenTheTargetComparesKeysLoosely() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id VARCHAR(20), name VARCHAR(20))",
                "INSERT INTO src VALUES ('a', 'first'), ('A', 'last')");
        execute(TARGET_URL,
                "CREATE TABLE dst (id VARCHAR_IGNORECASE(20) PRIMARY KEY, name VARCHAR(20))");

        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id");
        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).as("run failed: %s", result.errorMessage()).isTrue();
        assertThat(rows("SELECT id, name FROM dst")).containsExactly("A|last");
    }

    @Test
    void overwriteIgnoresAndClearsTheCheckpoint() throws SQLException {        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))");
        checkpoints.save(7L, Types.INTEGER, "99");

        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.OVERWRITE);
        task.setResumeKeyColumn("id");
        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isTrue();
        assertThat(result.rowsWritten()).isEqualTo(2);
        assertThat(checkpoints.load(7L)).isNull();
    }

    @Test
    void aScriptPreparesTheSourceBeforeTheLastSelect() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a'), (2, 'b')");

        EtlRunResult result = runner.run(task(
                "CREATE TEMP TABLE picked (id INT, name VARCHAR(20));"
                        + " INSERT INTO picked SELECT id, name FROM src WHERE id > 1;"
                        + " SELECT id, name FROM picked",
                "dst", EtlWriteMode.OVERWRITE), source, target, connections);

        assertThat(result.success()).isTrue();
        assertThat(result.rowsRead()).isEqualTo(1);
        assertThat(rows("SELECT id, name FROM dst")).containsExactly("2|b");
    }

    @Test
    void aBrokenSourceSqlIsAttributedToTheSource() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");

        EtlRunResult result = runner.run(task("SELECT missing FROM nowhere", "dst",
                EtlWriteMode.OVERWRITE), source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.SOURCE);
        assertThat(result.errorMessage()).isNotBlank();
    }

    @Test
    void aTargetThatCannotTakeTheRowIsAttributedToTheTarget() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'a')");
        // The NOT NULL column exists only on the target, so the skipped-column rule does not
        // apply to it and the INSERT itself must fail.
        execute(TARGET_URL, "CREATE TABLE dst (id INT, tenant INT NOT NULL)");

        EtlRunResult result = runner.run(task("SELECT id, name FROM src", "dst",
                EtlWriteMode.OVERWRITE), source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.TARGET);
    }

    /**
     * Pre-sql runs on the target connection, so its failure is the target's. Reporting it as a
     * program error sends the operator looking at the wrong side of the copy.
     */
    /**
     * The documented pre-sql example is a cleanup DELETE against the target. On a first run
     * the target table does not exist yet, so the run must create it before the pre-sql
     * executes; otherwise the very example the form suggests fails every first run.
     */
    @Test
    void preSqlMayCleanATargetTableTheRunItselfCreates() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)", "INSERT INTO src VALUES (1), (2)");
        EtlTask task = task("SELECT id FROM src", "dst", EtlWriteMode.OVERWRITE);
        task.setPreSql("DELETE FROM dst");

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).as("run failed: %s", result.errorMessage()).isTrue();
        assertThat(result.rowsRead()).isEqualTo(2);
        assertThat(result.rowsWritten()).isEqualTo(2);
    }

    @Test
    void aFailingPreSqlIsAttributedToTheTarget() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)", "INSERT INTO src VALUES (1)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");
        EtlTask task = task("SELECT id FROM src", "dst", EtlWriteMode.OVERWRITE);
        task.setPreSql("DELETE FROM not_there");

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.TARGET);
    }

    /** Post-sql is target-side too, including after the last batch was flushed. */
    @Test
    void aFailingPostSqlIsAttributedToTheTarget() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)", "INSERT INTO src VALUES (1)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");
        EtlTask task = task("SELECT id FROM src", "dst", EtlWriteMode.OVERWRITE);
        task.setPostSql("UPDATE not_there SET id = 1");

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.TARGET);
    }

    /**
     * With no rows the copy loop never runs, so the stage would still read as the source. The
     * post-sql statement still executes on the target and its failure belongs there.
     */
    @Test
    void aFailingPostSqlAfterAnEmptySourceIsStillAttributedToTheTarget() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");
        EtlTask task = task("SELECT id FROM src", "dst", EtlWriteMode.OVERWRITE);
        task.setPostSql("UPDATE not_there SET id = 1");

        EtlRunResult result = runner.run(task, source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.TARGET);
    }

    /**
     * A driver that fails while closing the source must not turn a finished copy into a thrown
     * exception: the caller would then never record the run and the operator would see the task
     * as never having run.
     */
    @Test
    void aSourceThatCannotBeClosedDoesNotDiscardTheRun() throws SQLException {
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");
        EtlSourceFactory factory = (config, provider) -> new EtlSource() {
            @Override
            public EtlSourceCursor query(EtlTask task, EtlCheckpointValue checkpoint) {
                return new EtlSourceCursor() {
                    @Override
                    public List<EtlSourceColumn> columns() {
                        return List.of(new EtlSourceColumn(
                                "id", Types.INTEGER, "INTEGER", null, null, true));
                    }

                    @Override
                    public int resumeKeyIndex() {
                        return -1;
                    }

                    @Override
                    public boolean next() {
                        return false;
                    }

                    @Override
                    public Object getObject(int oneBasedIndex) {
                        return null;
                    }

                    @Override
                    public String getString(int oneBasedIndex) {
                        return null;
                    }

                    @Override
                    public void close() {
                    }
                };
            }

            @Override
            public EtlSourceProbe probe(EtlTask task, int timeoutSeconds) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void close() {
                throw new IllegalStateException("driver went away");
            }
        };
        EtlRunner guarded = new EtlRunner(
                new SqlDialectFactory(List.of(), new GenericSqlDialect()), checkpoints, factory);

        EtlRunResult result = guarded.run(task("SELECT id FROM src", "dst",
                EtlWriteMode.OVERWRITE), source, target, connections);

        assertThat(result.success()).isTrue();
    }

    /**
     * A driver error raised while fetching the next row is a source failure. The loop leaves the
     * stage at TARGET after each row's insert, so a next() that throws was reported as the
     * target side and sent the operator to the wrong connection.
     */
    @Test
    void aSourceFailureWhileFetchingTheNextRowIsAttributedToTheSource() throws SQLException {
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");
        EtlSourceFactory factory = (config, provider) -> new EtlSource() {
            @Override
            public EtlSourceCursor query(EtlTask task, EtlCheckpointValue checkpoint) {
                return new EtlSourceCursor() {
                    private int row;

                    @Override
                    public List<EtlSourceColumn> columns() {
                        return List.of(new EtlSourceColumn(
                                "id", Types.INTEGER, "INTEGER", null, null, true));
                    }

                    @Override
                    public int resumeKeyIndex() {
                        return -1;
                    }

                    @Override
                    public boolean next() throws SQLException {
                        if (row++ == 0) {
                            return true;
                        }
                        throw new SQLException("source connection lost");
                    }

                    @Override
                    public Object getObject(int oneBasedIndex) {
                        return 1;
                    }

                    @Override
                    public String getString(int oneBasedIndex) {
                        return "1";
                    }

                    @Override
                    public void close() {
                    }
                };
            }

            @Override
            public EtlSourceProbe probe(EtlTask task, int timeoutSeconds) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void close() {
            }
        };
        EtlRunner guarded = new EtlRunner(
                new SqlDialectFactory(List.of(), new GenericSqlDialect()), checkpoints, factory);

        EtlRunResult result = guarded.run(task("SELECT id FROM src", "dst",
                EtlWriteMode.OVERWRITE), source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.SOURCE);
    }

    @Test
    void aRangeOverwriteWithoutAConditionIsRejectedBeforeTouchingTheTarget() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)", "INSERT INTO dst VALUES (1)");

        EtlRunResult result = runner.run(task("SELECT id FROM src", "dst",
                EtlWriteMode.RANGE_OVERWRITE), source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        assertThat(rows("SELECT id FROM dst")).containsExactly("1");
    }

    @Test
    void aResumeKeyMissingFromTheSourceResultFailsOnTheSourceQuery() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)", "INSERT INTO src VALUES (1)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");

        EtlTask task = task("SELECT id FROM src", "dst", EtlWriteMode.APPEND);
        task.setResumeKeyColumn("not_there");
        EtlRunResult result = runner.run(task, source, target, connections);

        // The continuation wrapper is itself a source query, so the database rejects the
        // unknown column there. Nothing was read and, crucially, nothing was deleted.
        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.SOURCE);
        assertThat(result.errorMessage()).containsIgnoringCase("not_there");
        assertThat(rows("SELECT id FROM dst")).isEmpty();
    }

    /**
     * PostgreSQL-family drivers abort the whole transaction when any statement fails. The probe
     * for a missing target is expected to fail, so without a rollback the CREATE TABLE that
     * follows would answer "current transaction is aborted" and auto-create would never work on
     * those targets. The probe runs before anything is written, so the rollback costs nothing.
     */
    @Test
    void aFailedExistenceProbeRollsBackTheAbortedTargetTransaction() throws SQLException {
        Connection connection = mock(Connection.class);
        Statement statement = mock(Statement.class);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString()))
                .thenThrow(new SQLException("relation \"dst\" does not exist", "42P01", 0));

        assertThat(EtlSqlSupport.exists(connection, "dst")).isFalse();
        verify(connection).rollback();
    }

    @Test
    void aPrivilegeErrorOnTheProbeSurfacesInsteadOfCreatingTheTable() throws SQLException {
        // "Table does not exist" and "you may not read it" are the same boolean unless the
        // error is classified. Treating the second as the first sends the runner into
        // CREATE TABLE over an object the account cannot even see — and turns a permission
        // problem into a confusing "table already exists" or DDL failure.
        Connection connection = mock(Connection.class);
        Statement statement = mock(Statement.class);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString()))
                .thenThrow(new SQLException("permission denied for table dst", "42501", 0));

        assertThatThrownBy(() -> EtlSqlSupport.exists(connection, "dst"))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("permission denied");
        verify(connection).rollback();
    }

    @Test
    void theDriversMissingTableStatesAllCountAsAbsent() throws SQLException {
        // MySQL/SQL Server/DB2/Oracle each spell "no such table" differently; the probe has
        // to recognise all of them, otherwise a perfectly normal auto-create is refused.
        for (SQLException missing : List.of(
                new SQLException("Table 'db.dst' doesn't exist", "42S02", 1146),
                new SQLException("Invalid object name 'dst'.", "S0002", 208),
                new SQLException("table or view does not exist", "42000", 942),
                new SQLException("undefined name", "42704", -204),
                new SQLException("Table \"DST\" not found", "42S02", 42102))) {
            Connection connection = mock(Connection.class);
            Statement statement = mock(Statement.class);
            when(connection.createStatement()).thenReturn(statement);
            when(statement.executeQuery(anyString())).thenThrow(missing);

            assertThat(EtlSqlSupport.exists(connection, "dst")).as(missing.getMessage()).isFalse();
        }
    }

    @Test
    void analysisEngineTargetsAlsoCountAsAbsentWhenTheTableIsMissing() throws SQLException {
        // ClickHouse, Hive, Impala and HANA are all ETL-writable, and the documented first
        // run creates the target table. Their "no such table" errors do not carry the
        // SQL-standard states the probe knows, so they must be read from the message.
        for (SQLException missing : List.of(
                new SQLException("Code: 60. DB::Exception: Table default.dst does not exist."
                        + " (UNKNOWN_TABLE)", null, 60),
                new SQLException("Error while compiling statement: FAILED: SemanticException"
                        + " [Error 10001]: Table not found dst", "42000", 10001),
                new SQLException("AnalysisException: Table does not exist: dst"),
                new SQLException("SAP DBTech JDBC: [259]: invalid table name: dst"))) {
            Connection connection = mock(Connection.class);
            Statement statement = mock(Statement.class);
            when(connection.createStatement()).thenReturn(statement);
            when(statement.executeQuery(anyString())).thenThrow(missing);

            assertThat(EtlSqlSupport.exists(connection, "dst")).as(missing.getMessage()).isFalse();
        }
    }

    @Test
    void aDeadlockIsNotAnAbsentTable() throws SQLException {
        // Oracle ORA-00060 shares the numeric code ClickHouse gives UNKNOWN_TABLE. The
        // vendor code alone must never classify an error as a missing table.
        Connection connection = mock(Connection.class);
        Statement statement = mock(Statement.class);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenThrow(
                new SQLException("ORA-00060: deadlock detected while waiting for resource",
                        "60000", 60));

        assertThatThrownBy(() -> EtlSqlSupport.exists(connection, "dst"))
                .isInstanceOf(SQLException.class);
        verify(connection).rollback();
    }

    @Test
    void aMissingDatabaseIsNotAnAbsentTable() throws SQLException {
        // Hive says "Database does not exist" and ClickHouse "Database foo doesn't exist".
        // Reading either as a missing table sends the run into CREATE TABLE over a schema
        // that is not there, after a precheck already promised the table would be created.
        for (SQLException missingDatabase : List.of(
                new SQLException("Error while compiling statement: FAILED: SemanticException"
                        + " [Error 10072]: Database does not exist: reporting", "42000", 10072),
                new SQLException("Code: 81. DB::Exception: Database reporting doesn't exist."
                        + " (UNKNOWN_DATABASE)", null, 81))) {
            Connection connection = mock(Connection.class);
            Statement statement = mock(Statement.class);
            when(connection.createStatement()).thenReturn(statement);
            when(statement.executeQuery(anyString())).thenThrow(missingDatabase);

            assertThatThrownBy(() -> EtlSqlSupport.exists(connection, "dst"))
                    .as(missingDatabase.getMessage())
                    .isInstanceOf(SQLException.class);
        }
    }

    @Test
    void aSourceThatCannotOpenIsBlamedOnTheSource() {
        // The stage still said PROGRAM when the source connection was opened, so an
        // unreachable source database was reported as a program error. The operator then
        // hunts for a bad query instead of checking the source endpoint.
        EtlRunner failing = new EtlRunner(
                new SqlDialectFactory(List.of(), new GenericSqlDialect()), checkpoints,
                (config, conns) -> {
                    throw new SQLException("source refused");
                });

        EtlRunResult result = failing.run(task("SELECT 1", "dst", EtlWriteMode.APPEND),
                source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.SOURCE);
    }

    @Test
    void aTargetThatCannotOpenIsBlamedOnTheTarget() {
        EtlRunner failing = new EtlRunner(
                new SqlDialectFactory(List.of(), new GenericSqlDialect()), checkpoints,
                (config, conns) -> mock(EtlSource.class));

        EtlConnectionProvider targetDown = config -> {
            throw new SQLException("target refused");
        };
        EtlRunResult result = failing.run(task("SELECT 1", "dst", EtlWriteMode.APPEND),
                source, target, targetDown);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.TARGET);
    }

    @Test
    void aMissingTdengineTargetFailsInsteadOfCreatingOne() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)", "INSERT INTO src VALUES (1)");
        DatabaseConfig tdengine = new DatabaseConfig();
        tdengine.setId(2L);
        tdengine.setType(DatabaseType.TDENGINE);

        EtlRunResult result = runner.run(task("SELECT id FROM src", "dst",
                EtlWriteMode.APPEND), source, tdengine, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.errorMessage()).contains("error.etl.tdengine.targetTableMissing");
    }

    /**
     * The refusal message tells the operator to create the table first or put its DDL in the
     * pre-SQL. The second half has to work: the runner must not refuse a missing TDengine
     * target before the pre-SQL had its chance to create it.
     */
    @Test
    void aTdenginePreSqlMayCreateTheMissingTarget() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)", "INSERT INTO src VALUES (1)");
        DatabaseConfig tdengine = new DatabaseConfig();
        tdengine.setId(2L);
        tdengine.setType(DatabaseType.TDENGINE);
        EtlTask task = task("SELECT id FROM src", "dst", EtlWriteMode.APPEND);
        task.setPreSql("CREATE TABLE dst (id INT)");

        EtlRunResult result = runner.run(task, source, tdengine, connections);

        assertThat(result.success()).as(String.valueOf(result.errorMessage())).isTrue();
        assertThat(result.rowsWritten()).isEqualTo(1);
        assertThat(rows("SELECT id FROM dst")).containsExactly("1");
    }

    @Test
    void aTdengineSuperTableTargetFailsBeforeAnyDeleteOrPreSql() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)", "INSERT INTO src VALUES (1)");
        Connection targetConn = mock(Connection.class);
        Statement statement = mock(Statement.class);
        ResultSet exists = mock(ResultSet.class);
        ResultSet stable = mock(ResultSet.class);
        when(stable.next()).thenReturn(true);
        when(targetConn.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenAnswer(inv ->
                inv.getArgument(0).toString().contains("ins_stables") ? stable : exists);
        EtlConnectionProvider mocked = config -> config.getId() != null && config.getId() == 1L
                ? DriverManager.getConnection(SOURCE_URL, "sa", "") : targetConn;
        DatabaseConfig tdengine = new DatabaseConfig();
        tdengine.setId(2L);
        tdengine.setType(DatabaseType.TDENGINE);
        EtlTask task = task("SELECT id FROM src", "dst", EtlWriteMode.OVERWRITE);
        task.setPreSql("DELETE FROM dst");

        EtlRunResult result = runner.run(task, source, tdengine, mocked);

        assertThat(result.success()).isFalse();
        assertThat(result.errorMessage()).contains("error.etl.tdengine.stableTarget");
        verify(targetConn, never()).prepareStatement(anyString());
    }

    /**
     * A pre-SQL may create the target, and what it creates may be a super table. The
     * post-pre-SQL check must refuse that before the write-mode DELETE, with the friendly
     * message, instead of letting the first INSERT surface the server's raw error.
     */
    @Test
    void aTdenginePreSqlThatCreatesASuperTableFailsWithTheFriendlyMessage() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)", "INSERT INTO src VALUES (1)");
        Connection targetConn = mock(Connection.class);
        Statement statement = mock(Statement.class);
        ResultSet exists = mock(ResultSet.class);
        ResultSet stable = mock(ResultSet.class);
        when(stable.next()).thenReturn(true);
        when(targetConn.createStatement()).thenReturn(statement);
        AtomicInteger probes = new AtomicInteger();
        when(statement.executeQuery(anyString())).thenAnswer(inv -> {
            String sql = inv.getArgument(0).toString();
            if (sql.contains("ins_stables")) {
                return stable;
            }
            if (probes.getAndIncrement() == 0) {
                // The target does not exist until the pre-SQL creates it.
                throw new SQLException("Table \"DST\" not found", "42S02", 42102);
            }
            return exists;
        });
        EtlConnectionProvider mocked = config -> config.getId() != null && config.getId() == 1L
                ? DriverManager.getConnection(SOURCE_URL, "sa", "") : targetConn;
        DatabaseConfig tdengine = new DatabaseConfig();
        tdengine.setId(2L);
        tdengine.setType(DatabaseType.TDENGINE);
        EtlTask task = task("SELECT id FROM src", "dst", EtlWriteMode.OVERWRITE);
        task.setPreSql("CREATE STABLE dst (ts TIMESTAMP, id INT) TAGS (name VARCHAR(16))");

        EtlRunResult result = runner.run(task, source, tdengine, mocked);

        assertThat(result.success()).isFalse();
        assertThat(result.errorMessage()).contains("error.etl.tdengine.stableTarget");
        verify(targetConn, never()).prepareStatement(anyString());
    }

    @Test
    void anIotdbTargetRefusesNonAppendModesBeforeOpeningEitherConnection() {
        DatabaseConfig iotdb = new DatabaseConfig();
        iotdb.setId(2L);
        iotdb.setType(DatabaseType.IOTDB);
        AtomicInteger opens = new AtomicInteger();
        EtlConnectionProvider none = config -> {
            opens.incrementAndGet();
            throw new SQLException("no connection expected");
        };

        for (EtlWriteMode mode : List.of(EtlWriteMode.UPSERT, EtlWriteMode.OVERWRITE,
                EtlWriteMode.RANGE_OVERWRITE)) {
            EtlTask task = task("SELECT 1", "dst", mode);
            if (mode == EtlWriteMode.RANGE_OVERWRITE) {
                task.setRangeCondition("id > 0");
            }

            EtlRunResult result = runner.run(task, source, iotdb, none);

            assertThat(result.success()).as(mode.name()).isFalse();
            assertThat(result.errorMessage()).as(mode.name())
                    .contains("error.etl.iotdb.writeMode");
        }
        assertThat(opens).hasValue(0);
    }

    @Test
    void anIotdbTargetWithMicrosecondPrecisionFailsBeforeWriting() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)", "INSERT INTO src VALUES (1)");
        Connection targetConn = mock(Connection.class);
        Statement statement = mock(Statement.class);
        ResultSet vars = mock(ResultSet.class);
        when(vars.next()).thenReturn(true, false);
        when(vars.getString(1)).thenReturn("TimestampPrecision");
        when(vars.getString(2)).thenReturn("us");
        when(targetConn.createStatement()).thenReturn(statement);
        when(statement.executeQuery("SHOW VARIABLES")).thenReturn(vars);
        EtlConnectionProvider mocked = config -> config.getId() != null && config.getId() == 1L
                ? DriverManager.getConnection(SOURCE_URL, "sa", "") : targetConn;
        DatabaseConfig iotdb = new DatabaseConfig();
        iotdb.setId(2L);
        iotdb.setType(DatabaseType.IOTDB);

        EtlRunResult result = runner.run(task("SELECT id FROM src", "dst", EtlWriteMode.APPEND),
                source, iotdb, mocked);

        assertThat(result.success()).isFalse();
        assertThat(String.valueOf(result.errorMessage())).contains("timestamp_precision=us");
    }

    @Test
    void aMissingIotdbTargetFailsInsteadOfBeingCreated() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)", "INSERT INTO src VALUES (1)");
        Connection targetConn = mock(Connection.class);
        Statement statement = mock(Statement.class);
        ResultSet vars = mock(ResultSet.class);
        when(vars.next()).thenReturn(true, false);
        when(vars.getString(1)).thenReturn("TimestampPrecision");
        when(vars.getString(2)).thenReturn("ms");
        when(targetConn.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenAnswer(inv -> {
            if ("SHOW VARIABLES".equals(inv.getArgument(0).toString())) {
                return vars;
            }
            throw new SQLException("550: Table 'dst' does not exist.", null, 550);
        });
        EtlConnectionProvider mocked = config -> config.getId() != null && config.getId() == 1L
                ? DriverManager.getConnection(SOURCE_URL, "sa", "") : targetConn;
        DatabaseConfig iotdb = new DatabaseConfig();
        iotdb.setId(2L);
        iotdb.setType(DatabaseType.IOTDB);

        EtlRunResult result = runner.run(
                task("SELECT id FROM src", "dst", EtlWriteMode.APPEND),
                source, iotdb, mocked);

        assertThat(result.success()).isFalse();
        assertThat(String.valueOf(result.errorMessage()))
                .contains("error.etl.iotdb.targetTableMissing");
        verify(targetConn, never()).prepareStatement(anyString());
    }

    @Test
    void aPostgresEmulatedUpsertConflictRollsBackToSavepointBeforeRetrying() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))",
                "INSERT INTO src VALUES (1, 'ours')");
        execute(TARGET_URL, "CREATE TABLE \"dst\" (id INT, name VARCHAR(20))");
        DatabaseConfig pgTarget = new DatabaseConfig();
        pgTarget.setId(2L);
        pgTarget.setType(DatabaseType.POSTGRESQL);

        AtomicInteger savepoints = new AtomicInteger();
        AtomicInteger savepointRollbacks = new AtomicInteger();
        AtomicInteger conflicts = new AtomicInteger();
        EtlConnectionProvider provider = config -> {
            Connection real = DriverManager.getConnection(urlOf(config), "sa", "");
            if (config.getId() != null && config.getId() == 1L) {
                return real;
            }
            return (Connection) Proxy.newProxyInstance(
                    EtlRunnerTest.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        if ("setSavepoint".equals(method.getName())
                                && (args == null || args.length == 0)) {
                            savepoints.incrementAndGet();
                            return BatchCounter.invoke(method, real, args);
                        }
                        if ("rollback".equals(method.getName()) && args != null
                                && args.length == 1 && args[0] instanceof Savepoint) {
                            savepointRollbacks.incrementAndGet();
                            return BatchCounter.invoke(method, real, args);
                        }
                        if ("prepareStatement".equals(method.getName()) && args != null
                                && args.length > 0 && args[0] instanceof String sql) {
                            String flat = sql.stripLeading().toUpperCase(Locale.ROOT);
                            if (flat.startsWith("UPDATE")) {
                                PreparedStatement update =
                                        (PreparedStatement) BatchCounter.invoke(method, real, args);
                                return Proxy.newProxyInstance(
                                        EtlRunnerTest.class.getClassLoader(),
                                        new Class<?>[]{PreparedStatement.class},
                                        (p, m, a) -> "executeBatch".equals(m.getName())
                                                ? new int[]{0}
                                                : BatchCounter.invoke(m, update, a));
                            }
                            if (flat.startsWith("INSERT INTO")) {
                                PreparedStatement insert =
                                        (PreparedStatement) BatchCounter.invoke(method, real, args);
                                return Proxy.newProxyInstance(
                                        EtlRunnerTest.class.getClassLoader(),
                                        new Class<?>[]{PreparedStatement.class},
                                        (p, m, a) -> {
                                            if ("executeUpdate".equals(m.getName())) {
                                                conflicts.incrementAndGet();
                                                try (Connection winner =
                                                             DriverManager.getConnection(
                                                                     TARGET_URL, "sa", "");
                                                     Statement statement =
                                                             winner.createStatement()) {
                                                    statement.executeUpdate("INSERT INTO "
                                                            + "\"dst\" (id, name) VALUES "
                                                            + "(1, 'winner')");
                                                }
                                                throw new SQLException("duplicate key value "
                                                        + "violates unique constraint", "23505",
                                                        0);
                                            }
                                            return BatchCounter.invoke(m, insert, a);
                                        });
                            }
                        }
                        return BatchCounter.invoke(method, real, args);
                    });
        };
        EtlTask task = task("SELECT id, name FROM src", "dst", EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id");

        EtlRunResult result = runner.run(task, source, pgTarget, provider);

        assertThat(result.success()).as("run failed: %s", result.errorMessage()).isTrue();
        assertThat(savepoints.get()).isEqualTo(1);
        assertThat(savepointRollbacks.get()).isEqualTo(1);
        assertThat(conflicts.get()).isEqualTo(1);
        assertThat(rows("SELECT id, name FROM \"dst\"")).containsExactly("1|ours");
    }

    // --- helpers ------------------------------------------------------------------------

    private static EtlTask task(String sql, String table, EtlWriteMode mode) {
        EtlTask task = new EtlTask();
        task.setId(7L);
        task.setSourceSql(sql);
        task.setTargetTable(table);
        task.setWriteMode(mode);
        return task;
    }

    private static DatabaseConfig config(Long id) {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(id);
        config.setType(DatabaseType.H2);
        return config;
    }

    private static String urlOf(DatabaseConfig config) {
        return config.getId() == 1L ? SOURCE_URL : TARGET_URL;
    }

    private static void reset(String url) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, "sa", "");
             Statement s = c.createStatement()) {
            s.execute("DROP ALL OBJECTS");
        }
    }

    private static void execute(String url, String... statements) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, "sa", "");
             Statement s = c.createStatement()) {
            for (String sql : statements) {
                s.execute(sql);
            }
        }
    }

    private static List<String> rows(String sql) throws SQLException {
        List<String> values = new ArrayList<>();
        try (Connection c = DriverManager.getConnection(TARGET_URL, "sa", "");
             Statement s = c.createStatement();
             ResultSet rs = s.executeQuery(sql)) {
            int columns = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                StringBuilder row = new StringBuilder();
                for (int i = 1; i <= columns; i++) {
                    if (i > 1) {
                        row.append('|');
                    }
                    row.append(rs.getString(i));
                }
                values.add(row.toString());
            }
        }
        return values;
    }

    /**
     * Counts the JDBC calls the runner makes, by statement kind and method, while passing
     * everything through to the real H2 driver — the assertions stay on behavior, not on a mock.
     */
    private static final class BatchCounter {

        private final Map<String, Integer> calls = new HashMap<>();

        Connection wrap(Connection delegate) {
            return (Connection) Proxy.newProxyInstance(
                    BatchCounter.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        Object result = invoke(method, delegate, args);
                        if (result instanceof PreparedStatement statement
                                && args != null && args.length > 0 && args[0] instanceof String sql) {
                            return counting(statement, kind(sql));
                        }
                        return result;
                    });
        }

        private PreparedStatement counting(PreparedStatement delegate, String kind) {
            return (PreparedStatement) Proxy.newProxyInstance(
                    BatchCounter.class.getClassLoader(),
                    new Class<?>[]{PreparedStatement.class},
                    (proxy, method, args) -> {
                        calls.merge(kind + "." + method.getName(), 1, Integer::sum);
                        return invoke(method, delegate, args);
                    });
        }

        int calls(String kind, String method) {
            return calls.getOrDefault(kind + "." + method, 0);
        }

        private static String kind(String sql) {
            String flat = sql.stripLeading().toLowerCase(Locale.ROOT);
            if (flat.startsWith("update")) {
                return "update";
            }
            if (flat.startsWith("insert")) {
                return "insert";
            }
            if (flat.startsWith("select")) {
                return "select";
            }
            return "other";
        }

        private static Object invoke(Method method, Object target, Object[] args) throws Throwable {
            try {
                return method.invoke(target, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }
    }

    private static final class MemoryCheckpoints implements EtlCheckpointStore {
        private final Map<Long, EtlCheckpointValue> values = new HashMap<>();
        private boolean failOnSave;
        private boolean failOnClear;
        private boolean failOnMarker;

        @Override
        public EtlCheckpointValue load(Long taskId) {
            return values.get(taskId);
        }

        @Override
        public void save(Long taskId, int jdbcType, String value) {
            if (failOnSave || (failOnMarker && jdbcType == EtlCheckpointValue.COMPLETED)) {
                throw new IllegalStateException("checkpoint store unavailable");
            }
            values.put(taskId, new EtlCheckpointValue(jdbcType, value));
        }

        @Override
        public void clear(Long taskId) {
            if (failOnClear) {
                throw new IllegalStateException("checkpoint store unavailable");
            }
            values.remove(taskId);
        }
    }
}
