package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlProgressRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.service.etl.EtlRunRecovery;
import com.qqmu.jync.service.etl.EtlTaskService;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Real-database fault matrix for ETL parallel batches:
 * <ul>
 *   <li>cancel while running members are active and later members are queued; retry of the
 *       canceled run must include both canceled and never-started members;</li>
 *   <li>a target worker connection is terminated before the first batch commits; the other
 *       member completes and retrying only the failed member lands all rows;</li>
 *   <li>more members than the in-flight window after a failure (adaptive gate shrink) still
 *       complete and the failed member retries cleanly.</li>
 * </ul>
 *
 * Env: JYNC_PG_INC_SRC_URL, USER (default jync_app), PASSWORD, SCHEMA (default public).
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:etlparfaultmatrix;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.batch-size=100", "sync.etl.batch-parallelism=1",
        "sync.etl.run-timeout-seconds=0"
})
@EnabledIfEnvironmentVariable(named = "JYNC_PG_INC_SRC_URL", matches = ".+")
class EtlBatchParallelFaultMatrixIT {
    static {
        System.clearProperty("socksProxyHost");
        System.clearProperty("socksProxyPort");
    }

    @Autowired private EtlBatchService batchService;
    @Autowired private EtlBatchRepository batchRepository;
    @Autowired private EtlBatchRunRepository runRepository;
    @Autowired private EtlTaskRepository taskRepository;
    @Autowired private DatabaseConfigRepository configRepository;
    @Autowired private EtlProgressRepository progressRepository;
    @Autowired private EtlRunRecovery runRecovery;
    @Autowired private EtlTaskService taskService;
    @Autowired private CryptoUtil crypto;

    @Test
    void cancelStopsQueuedMembersAndRetryOfCanceledRunIncludesThem() throws Exception {
        String url = System.getenv("JYNC_PG_INC_SRC_URL");
        String user = env("JYNC_PG_INC_USER", "jync_app");
        String pass = env("JYNC_PG_INC_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_PG_INC_PASSWORD is required");
        String schema = env("JYNC_PG_INC_SCHEMA", "public");
        String[] sources = new String[4];
        String[] targets = new String[4];
        for (int i = 0; i < 4; i++) {
            sources[i] = "jync_etl_cancel_src" + (i + 1);
            targets[i] = "jync_etl_cancel_dst" + (i + 1);
        }
        String fn = "jync_etl_cancel_slow";
        String[] tables = concat(sources, targets);
        clean(url, user, pass, schema, tables, new String[]{fn}, new String[]{targets[0],
                targets[1], targets[2], targets[3]}, 4);
        DatabaseConfig source = saved("etl-cancel-src", url, schema, user, pass,
                ConnectionRole.SOURCE);
        DatabaseConfig target = saved("etl-cancel-dst", url, schema, user, pass,
                ConnectionRole.TARGET);
        EtlBatch batch = null;
        List<EtlTask> members = new ArrayList<>();
        try {
            createTablesAndRows(url, user, pass, schema, sources, targets, 2);
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + fn
                        + "\"() RETURNS trigger AS $$ BEGIN"
                        + " PERFORM pg_sleep(0.5); RETURN NEW; END; $$ LANGUAGE plpgsql");
                for (String dst : targets) {
                    st.execute("CREATE TRIGGER \"" + fn + "\" BEFORE INSERT OR UPDATE ON \""
                            + schema + "\".\"" + dst + "\" FOR EACH ROW EXECUTE FUNCTION \""
                            + schema + "\".\"" + fn + "\"()");
                }
            }
            batch = createBatch("etl-cancel-parallel", source, target, 2);
            members = createMembers(batch, source, target, schema, sources, targets, "id", 2);
            assertThat(batchService.submit(batch.getId())).isTrue();
            assertThat(awaitActiveTargetQueries(url, user, pass, 2)).isTrue();
            assertThat(batchService.cancel(batch.getId())).isTrue();
            EtlBatchRun canceled = awaitRunFinished(batch.getId(), null);
            assertThat(canceled.getCanceled()).isTrue();
            assertThat(canceled.getSuccess()).isFalse();
            assertThat(count(url, user, pass, schema, targets[2])).isZero();
            assertThat(count(url, user, pass, schema, targets[3])).isZero();

            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                for (String dst : targets) {
                    st.execute("DROP TRIGGER IF EXISTS \"" + fn + "\" ON \"" + schema
                            + "\".\"" + dst + "\"");
                }
            }
            assertThat(batchService.submitRetryFailed(batch.getId(), canceled.getRunId()))
                    .isTrue();
            EtlBatchRun retry = awaitRunFinished(batch.getId(), canceled.getRunId());
            assertThat(retry.getTriggerType()).isEqualTo("RETRY");
            assertThat(retry.getRetryOfRunId()).isEqualTo(canceled.getRunId());
            assertThat(retry.getSuccess()).isTrue();
            assertThat(retry.getOkCount()).isEqualTo(retry.getMembers());
            assertThat(retry.getMembers()).isBetween(1, 4);
            for (String dst : targets) {
                assertThat(count(url, user, pass, schema, dst)).isEqualTo(2L);
                assertThat(duplicates(url, user, pass, schema, dst)).isZero();
            }
        } finally {
            deleteBatch(batch, members);
            clean(url, user, pass, schema, tables, new String[]{fn}, targets, 4);
        }
    }

    @Test
    void targetConnectionDropBeforeCommitIsIsolatedAndRetried() throws Exception {
        String url = System.getenv("JYNC_PG_INC_SRC_URL");
        String user = env("JYNC_PG_INC_USER", "jync_app");
        String pass = env("JYNC_PG_INC_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_PG_INC_PASSWORD is required");
        String schema = env("JYNC_PG_INC_SCHEMA", "public");
        String[] sources = {"jync_etl_drop_src1", "jync_etl_drop_src2"};
        String[] targets = {"jync_etl_drop_dst1", "jync_etl_drop_dst2"};
        String fn = "jync_etl_drop_once";
        String seq = "jync_etl_drop_seq";
        String[] tables = concat(sources, targets);
        clean(url, user, pass, schema, tables, new String[]{fn}, targets, 2, seq);
        DatabaseConfig source = saved("etl-drop-src", url, schema, user, pass,
                ConnectionRole.SOURCE);
        DatabaseConfig target = saved("etl-drop-dst", url, schema, user, pass,
                ConnectionRole.TARGET);
        EtlBatch batch = null;
        List<EtlTask> members = new ArrayList<>();
        try {
            createTablesAndRows(url, user, pass, schema, sources, targets, 5);
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                st.execute("CREATE SEQUENCE \"" + schema + "\".\"" + seq + "\"");
                st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + fn
                        + "\"() RETURNS trigger AS $$ BEGIN"
                        + " IF nextval('\"" + schema + "\".\"" + seq + "\"') = 1 THEN"
                        + " PERFORM pg_terminate_backend(pg_backend_pid());"
                        + " END IF; RETURN NEW; END; $$ LANGUAGE plpgsql");
                st.execute("CREATE TRIGGER \"" + fn + "\" BEFORE INSERT ON \"" + schema
                        + "\".\"" + targets[1] + "\" FOR EACH ROW EXECUTE FUNCTION \""
                        + schema + "\".\"" + fn + "\"()");
            }
            batch = createBatch("etl-target-drop", source, target, 2);
            members = createMembers(batch, source, target, schema, sources, targets, "id", 5);

            batchService.execute(batch.getId());

            EtlBatchRun first = awaitRunFinished(batch.getId(), null);
            assertThat(first.getFailedCount()).isEqualTo(1);
            assertThat(first.getOkCount()).isEqualTo(1);
            assertThat(count(url, user, pass, schema, targets[0])).isEqualTo(5L);
            assertThat(count(url, user, pass, schema, targets[1])).isZero();

            assertThat(batchService.submitRetryFailed(batch.getId(), first.getRunId())).isTrue();
            EtlBatchRun retry = awaitRunFinished(batch.getId(), first.getRunId());
            assertThat(retry.getSuccess()).isTrue();
            assertThat(retry.getMembers()).isEqualTo(1);
            assertThat(retry.getOkCount()).isEqualTo(1);
            assertThat(count(url, user, pass, schema, targets[1])).isEqualTo(5L);
            assertThat(duplicates(url, user, pass, schema, targets[1])).isZero();
        } finally {
            deleteBatch(batch, members);
            clean(url, user, pass, schema, tables, new String[]{fn}, targets, 2, seq);
        }
    }

    @Test
    void sourceQueryTimeoutIsIsolatedAndRetried() throws Exception {
        String url = System.getenv("JYNC_PG_INC_SRC_URL");
        String user = env("JYNC_PG_INC_USER", "jync_app");
        String pass = env("JYNC_PG_INC_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_PG_INC_PASSWORD is required");
        String schema = env("JYNC_PG_INC_SCHEMA", "public");
        String[] sources = {"jync_etl_timeout_src1", "jync_etl_timeout_src2"};
        String[] targets = {"jync_etl_timeout_dst1", "jync_etl_timeout_dst2"};
        String[] tables = concat(sources, targets);
        clean(url, user, pass, schema, tables, new String[0], targets, 2);
        DatabaseConfig source = saved("etl-timeout-src", url, schema, user, pass,
                ConnectionRole.SOURCE);
        DatabaseConfig target = saved("etl-timeout-dst", url, schema, user, pass,
                ConnectionRole.TARGET);
        EtlBatch batch = null;
        List<EtlTask> members = new ArrayList<>();
        try {
            createTablesAndRows(url, user, pass, schema, sources, targets, 3);
            batch = createBatch("etl-timeout-parallel", source, target, 2);
            members = createMembers(batch, source, target, schema, sources, targets, "id", 3);
            EtlTask slow = members.get(1);
            slow.setTimeoutSeconds(1);
            slow.setSourceSql("SELECT id, name FROM \"" + schema + "\".\"" + sources[1]
                    + "\" CROSS JOIN (SELECT pg_sleep(3)) waited ORDER BY id");
            taskRepository.save(slow);

            batchService.execute(batch.getId());

            EtlBatchRun first = awaitRunFinished(batch.getId(), null);
            assertThat(first.getFailedCount()).isEqualTo(1);
            assertThat(first.getOkCount()).isEqualTo(1);
            assertThat(count(url, user, pass, schema, targets[0])).isEqualTo(3L);
            assertThat(count(url, user, pass, schema, targets[1])).isZero();

            EtlTask retryTask = taskRepository.findById(slow.getId()).orElseThrow();
            retryTask.setTimeoutSeconds(null);
            retryTask.setSourceSql("SELECT id, name FROM \"" + schema + "\".\"" + sources[1]
                    + "\" ORDER BY id");
            taskRepository.save(retryTask);
            assertThat(batchService.submitRetryFailed(batch.getId(), first.getRunId())).isTrue();
            EtlBatchRun retry = awaitRunFinished(batch.getId(), first.getRunId());
            assertThat(retry.getSuccess()).isTrue();
            assertThat(retry.getMembers()).isEqualTo(1);
            assertThat(count(url, user, pass, schema, targets[1])).isEqualTo(3L);
            assertThat(duplicates(url, user, pass, schema, targets[1])).isZero();
        } finally {
            deleteBatch(batch, members);
            clean(url, user, pass, schema, tables, new String[0], targets, 2);
        }
    }

    @Test
    void interruptedParallelBatchIsRecoveredWithLinkedMemberHistory() {
        DatabaseConfig source = new DatabaseConfig();
        source.setId(1L);
        source.setName("recovery-src");
        source.setType(DatabaseType.POSTGRESQL);
        source.setRole(ConnectionRole.SOURCE);
        DatabaseConfig target = new DatabaseConfig();
        target.setId(2L);
        target.setName("recovery-dst");
        target.setType(DatabaseType.POSTGRESQL);
        target.setRole(ConnectionRole.TARGET);
        EtlBatch batch = createBatch("etl-recovery", source, target, 2);
        List<EtlTask> members = new ArrayList<>();
        Instant old = Instant.now().minus(java.time.Duration.ofMinutes(10));
        try {
            for (int i = 0; i < 2; i++) {
                EtlTask task = new EtlTask();
                task.setName("recovery-member-" + i);
                task.setBatchId(batch.getId());
                task.setSourceDbId(1L);
                task.setTargetDbId(2L);
                task.setSourceSql("SELECT 1");
                task.setTargetTable("unused" + i);
                task.setWriteMode(EtlWriteMode.APPEND);
                task.setEnabled(false);
                members.add(taskRepository.save(task));
            }
            String runId = "run-crash-" + System.nanoTime();
            EtlProgress aggregate = new EtlProgress();
            aggregate.setProgressKey("batch:" + batch.getId());
            aggregate.setBatchId(batch.getId());
            aggregate.setBatchRunId(runId);
            aggregate.setRunToken("batch-token");
            aggregate.setTriggerType("SCHEDULE");
            aggregate.setStartedAt(old);
            aggregate.setHeartbeatAt(old);
            aggregate.setPhase("RUNNING");
            aggregate.setTotalMembers(2);
            aggregate.setCompletedMembers(0);
            progressRepository.save(aggregate);
            for (EtlTask task : members) {
                EtlProgress member = new EtlProgress();
                member.setProgressKey("task:" + task.getId());
                member.setTaskId(task.getId());
                member.setBatchId(batch.getId());
                member.setBatchRunId(runId);
                member.setRunToken("member-token-" + task.getId());
                member.setTriggerType("SCHEDULE");
                member.setStartedAt(old);
                member.setHeartbeatAt(old);
                member.setPhase("COPY");
                progressRepository.save(member);
            }

            runRecovery.recover();

            List<EtlBatchRun> runs = runRepository
                    .findTop20ByBatchIdOrderByStartedAtDesc(batch.getId());
            assertThat(runs).singleElement().satisfies(run -> {
                assertThat(run.getRunId()).isEqualTo(runId);
                assertThat(run.getSuccess()).isFalse();
                assertThat(run.getTriggerType()).isEqualTo("SCHEDULE");
                assertThat(run.getFailedCount()).isEqualTo(2);
            });
            assertThat(taskService.runsForBatchRun(runId)).hasSize(2)
                    .allSatisfy(run -> {
                        assertThat(run.getSuccess()).isFalse();
                        assertThat(run.getBatchRunId()).isEqualTo(runId);
                    });
            assertThat(progressRepository.findById("batch:" + batch.getId())).isEmpty();
            for (EtlTask task : members) {
                assertThat(progressRepository.findById("task:" + task.getId())).isEmpty();
            }
        } finally {
            deleteBatch(batch, members);
        }
    }

    @Test
    void moreMembersThanTheInFlightWindowCompleteAfterAFailure() throws Exception {
        String url = System.getenv("JYNC_PG_INC_SRC_URL");
        String user = env("JYNC_PG_INC_USER", "jync_app");
        String pass = env("JYNC_PG_INC_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_PG_INC_PASSWORD is required");
        String schema = env("JYNC_PG_INC_SCHEMA", "public");
        String[] sources = new String[6];
        String[] targets = new String[6];
        for (int i = 0; i < 6; i++) {
            sources[i] = "jync_etl_window_src" + (i + 1);
            targets[i] = "jync_etl_window_dst" + (i + 1);
        }
        String fn = "jync_etl_window_fail";
        String seq = "jync_etl_window_seq";
        String[] tables = concat(sources, targets);
        clean(url, user, pass, schema, tables, new String[]{fn}, targets, 6, seq);
        DatabaseConfig source = saved("etl-window-src", url, schema, user, pass,
                ConnectionRole.SOURCE);
        DatabaseConfig target = saved("etl-window-dst", url, schema, user, pass,
                ConnectionRole.TARGET);
        EtlBatch batch = null;
        List<EtlTask> members = new ArrayList<>();
        try {
            createTablesAndRows(url, user, pass, schema, sources, targets, 3);
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                st.execute("CREATE SEQUENCE \"" + schema + "\".\"" + seq + "\"");
                st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + fn
                        + "\"() RETURNS trigger AS $$ BEGIN"
                        + " IF nextval('\"" + schema + "\".\"" + seq + "\"') = 1 THEN"
                        + " RAISE EXCEPTION 'window member failure once';"
                        + " END IF; RETURN NEW; END; $$ LANGUAGE plpgsql");
                st.execute("CREATE TRIGGER \"" + fn + "\" BEFORE INSERT ON \"" + schema
                        + "\".\"" + targets[1] + "\" FOR EACH ROW EXECUTE FUNCTION \""
                        + schema + "\".\"" + fn + "\"()");
            }
            batch = createBatch("etl-window-refill", source, target, 2);
            members = createMembers(batch, source, target, schema, sources, targets, "id", 3);

            batchService.execute(batch.getId());

            EtlBatchRun first = awaitRunFinished(batch.getId(), null);
            assertThat(first.getMembers()).isEqualTo(6);
            assertThat(first.getOkCount()).isEqualTo(5);
            assertThat(first.getFailedCount()).isEqualTo(1);
            for (int i = 0; i < 6; i++) {
                assertThat(count(url, user, pass, schema, targets[i]))
                        .isEqualTo(i == 1 ? 0L : 3L);
            }

            assertThat(batchService.submitRetryFailed(batch.getId(), first.getRunId())).isTrue();
            EtlBatchRun retry = awaitRunFinished(batch.getId(), first.getRunId());
            assertThat(retry.getSuccess()).isTrue();
            assertThat(retry.getMembers()).isEqualTo(1);
            assertThat(count(url, user, pass, schema, targets[1])).isEqualTo(3L);
            assertThat(duplicates(url, user, pass, schema, targets[1])).isZero();
        } finally {
            deleteBatch(batch, members);
            clean(url, user, pass, schema, tables, new String[]{fn}, targets, 6, seq);
        }
    }

    private static void createTablesAndRows(String url, String user, String pass, String schema,
                                            String[] sources, String[] targets, int rows)
            throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            for (int i = 0; i < sources.length; i++) {
                st.execute("CREATE TABLE \"" + schema + "\".\"" + sources[i]
                        + "\" (id BIGINT PRIMARY KEY, name TEXT)");
                st.execute("CREATE TABLE \"" + schema + "\".\"" + targets[i]
                        + "\" (id BIGINT PRIMARY KEY, name TEXT)");
            }
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO \""
                    + schema + "\".\"" + sources[0] + "\" VALUES (?, ?)")) {
                for (int i = 1; i <= rows; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "n" + i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            for (int i = 1; i < sources.length; i++) {
                st.execute("INSERT INTO \"" + schema + "\".\"" + sources[i]
                        + "\" SELECT id, name FROM \"" + schema + "\".\"" + sources[0] + "\"");
            }
        }
    }

    private EtlBatch createBatch(String name, DatabaseConfig source, DatabaseConfig target,
                                 int parallelism) {
        EtlBatch batch = new EtlBatch();
        batch.setName(name + "-" + System.nanoTime());
        batch.setSourceDbId(source.getId());
        batch.setTargetDbId(target.getId());
        batch.setEnabled(false);
        batch.setParallelism(parallelism);
        return batchRepository.save(batch);
    }

    private List<EtlTask> createMembers(EtlBatch batch, DatabaseConfig source,
                                        DatabaseConfig target, String schema, String[] sources,
                                        String[] targets, String resumeKey, int rows) {
        List<EtlTask> members = new ArrayList<>();
        for (int i = 0; i < sources.length; i++) {
            EtlTask task = new EtlTask();
            task.setName("member-" + (i + 1) + "-" + System.nanoTime());
            task.setBatchId(batch.getId());
            task.setSourceDbId(source.getId());
            task.setTargetDbId(target.getId());
            task.setSourceSql("SELECT id, name FROM \"" + schema + "\".\"" + sources[i]
                    + "\" ORDER BY id");
            task.setTargetTable(targets[i]);
            task.setWriteMode(EtlWriteMode.APPEND);
            task.setResumeKeyColumn(resumeKey);
            task.setEnabled(false);
            members.add(taskRepository.save(task));
        }
        return members;
    }

    private static boolean awaitActiveTargetQueries(String url, String user, String pass,
                                                    int minActive) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000L;
        while (System.currentTimeMillis() < deadline) {
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement();
                 ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM pg_stat_activity"
                         + " WHERE datname = current_database() AND state = 'active'"
                         + " AND query LIKE '%INSERT INTO \"public\".\"jync_etl_cancel_dst%'")) {
                if (rs.next() && rs.getLong(1) >= minActive) {
                    return true;
                }
            }
            Thread.sleep(5L);
        }
        return false;
    }

    private EtlBatchRun awaitRunFinished(Long batchId, String retryOfRunId) throws Exception {
        long deadline = System.currentTimeMillis() + 25_000L;
        while (System.currentTimeMillis() < deadline) {
            for (EtlBatchRun run : runRepository
                    .findTop20ByBatchIdOrderByStartedAtDesc(batchId)) {
                if (run.getFinishedAt() == null) {
                    continue;
                }
                if (retryOfRunId == null) {
                    return run;
                }
                if (retryOfRunId.equals(run.getRetryOfRunId())) {
                    return run;
                }
            }
            Thread.sleep(25L);
        }
        throw new AssertionError("no finished batch run recorded for batch " + batchId);
    }

    private static long count(String url, String user, String pass, String schema,
                              String table) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM \"" + schema + "\".\""
                     + table + "\"")) {
            return rs.next() ? rs.getLong(1) : 0L;
        }
    }

    private static long duplicates(String url, String user, String pass, String schema,
                                   String table) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) - COUNT(DISTINCT id) FROM \""
                     + schema + "\".\"" + table + "\"")) {
            return rs.next() ? rs.getLong(1) : 0L;
        }
    }

    private void deleteBatch(EtlBatch batch, List<EtlTask> members) {
        if (batch == null) {
            return;
        }
        for (EtlTask member : members) {
            try {
                taskRepository.deleteById(member.getId());
            } catch (RuntimeException ignored) {
                // best effort
            }
        }
        try {
            batchRepository.deleteById(batch.getId());
        } catch (RuntimeException ignored) {
            // best effort
        }
    }

    private static void clean(String url, String user, String pass, String schema,
                              String[] tables, String[] functions, String[] targets,
                              int targetCount) {
        clean(url, user, pass, schema, tables, functions, targets, targetCount, null);
    }

    private static void clean(String url, String user, String pass, String schema,
                              String[] tables, String[] functions, String[] targets,
                              int targetCount, String seq) {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            for (String fn : functions) {
                if (fn == null) {
                    continue;
                }
                for (String target : targets) {
                    if (target != null) {
                        try {
                            st.execute("DROP TRIGGER IF EXISTS \"" + fn + "\" ON \""
                                    + schema + "\".\"" + target + "\"");
                        } catch (Exception ignored) {
                            // table may not exist yet
                        }
                    }
                }
                st.execute("DROP FUNCTION IF EXISTS \"" + schema + "\".\"" + fn + "\"()");
            }
            for (String table : tables) {
                try {
                    st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + table + "\"");
                } catch (Exception ignored) {
                    // best effort
                }
            }
            if (seq != null) {
                st.execute("DROP SEQUENCE IF EXISTS \"" + schema + "\".\"" + seq + "\"");
            }
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static String[] concat(String[] first, String[] second) {
        String[] out = new String[first.length + second.length];
        System.arraycopy(first, 0, out, 0, first.length);
        System.arraycopy(second, 0, out, first.length, second.length);
        return out;
    }

    private DatabaseConfig saved(String name, String url, String schema, String user,
                                 String pass, ConnectionRole role) {
        DatabaseConfig c = new DatabaseConfig();
        c.setName(name + "-" + System.nanoTime());
        c.setType(DatabaseType.POSTGRESQL);
        c.setRole(role);
        c.setCustomUrl(url);
        c.setSchemaName(schema);
        c.setUsername(user);
        c.setPassword(crypto.encrypt(pass));
        return configRepository.save(c);
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
