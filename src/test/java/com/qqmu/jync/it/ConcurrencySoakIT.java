package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlProgressRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.service.sync.IncrementalPathStats;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Bounded soak regression for the parallel paths: repeated incremental windows and repeated
 * ETL parallel failure/retry rounds must not leak worker threads, PostgreSQL connections,
 * staging tables or live ETL progress rows. Heap used is printed for comparison but not
 * asserted against a tight bound (GC timing is non-deterministic).
 *
 * Env: JYNC_PG_INC_SRC_URL, JYNC_PG_INC_USER (default jync_app), JYNC_PG_INC_PASSWORD,
 * JYNC_PG_INC_SCHEMA (default public), JYNC_SOAK_WINDOWS (default 6),
 * JYNC_SOAK_ROWS (default 1000), JYNC_SOAK_ETL_ROUNDS (default 4).
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:concurrencysoke;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.batch-size=500", "sync.bulk-merge-min-rows=0",
        "sync.incremental-pg-copy-min-rows=1", "sync.incremental-bulk-min-rows=0",
        "sync.incremental-parallel-min-rows=0", "sync.full-load-parallelism=2",
        "sync.same-instance-server-baseline=false",
        "sync.etl.batch-parallelism=1", "sync.etl.run-timeout-seconds=0"
})
@EnabledIfEnvironmentVariable(named = "JYNC_PG_INC_SRC_URL", matches = ".+")
class ConcurrencySoakIT {
    static {
        System.clearProperty("socksProxyHost");
        System.clearProperty("socksProxyPort");
    }

    @Autowired private ProjectRepository projects;
    @Autowired private DatabaseConfigRepository configs;
    @Autowired private SyncContextFactory factory;
    @Autowired private SyncEngine engine;
    @Autowired private SyncProperties properties;
    @Autowired private CryptoUtil crypto;
    @Autowired private EtlBatchService batchService;
    @Autowired private EtlBatchRepository batchRepository;
    @Autowired private EtlBatchRunRepository runRepository;
    @Autowired private EtlTaskRepository taskRepository;
    @Autowired private EtlProgressRepository progressRepository;

    @Test
    void repeatedParallelIncrementalWindowsDoNotLeakResources() throws Exception {
        String url = System.getenv("JYNC_PG_INC_SRC_URL");
        String user = env("JYNC_PG_INC_USER", "jync_app");
        String pass = System.getenv("JYNC_PG_INC_PASSWORD");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_PG_INC_PASSWORD is required");
        String schema = env("JYNC_PG_INC_SCHEMA", "public");
        int windows = Math.max(1, Integer.parseInt(env("JYNC_SOAK_WINDOWS", "6")));
        int rows = Math.max(1, Integer.parseInt(env("JYNC_SOAK_ROWS", "1000")));
        String src = "jync_soak_inc_src";
        String dst = "jync_soak_inc_dst";
        cleanPair(url, user, pass, schema, src, dst);
        DatabaseConfig source = saved("soak-inc-src-" + System.nanoTime(), url, schema, user,
                pass, ConnectionRole.SOURCE);
        DatabaseConfig target = saved("soak-inc-dst-" + System.nanoTime(), url, schema, user,
                pass, ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src));
        config.setTableNameMapping(Map.of(src, dst));
        config.setCursorColumns(Map.of(src, "updated_seq"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("soak-inc-" + System.nanoTime());
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        project = projects.save(project);
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            String ddl = " (id BIGINT PRIMARY KEY, name TEXT, payload TEXT,"
                    + " updated_seq BIGINT NOT NULL)";
            st.execute("CREATE TABLE \"" + schema + "\".\"" + src + "\"" + ddl);
            st.execute("CREATE TABLE \"" + schema + "\".\"" + dst + "\"" + ddl);
            st.execute("CREATE INDEX jync_soak_inc_upd ON \"" + schema + "\".\"" + src
                    + "\" (updated_seq)");
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO \""
                    + schema + "\".\"" + src + "\" VALUES (?,?,?,?)")) {
                for (int i = 1; i <= 2; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "old" + i);
                    ps.setString(3, "x".repeat(64));
                    ps.setLong(4, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            st.execute("ANALYZE \"" + schema + "\".\"" + src + "\"");
        }
        long connectionsAfterWarmup = -1;
        long maxConnections = 0;
        long heapBefore = usedHeap();
        try {
            properties.setIncrementalPgCopyMinRows(1);
            properties.setIncrementalBulkMinRows(0);
            properties.setIncrementalParallelMinRows(1);
            properties.setFullLoadParallelism(2);
            SyncResult initial = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(initial.isSuccess()).as("%s", initial.getErrors()).isTrue();
            long nextId = 1000;
            long nextCursor = 1000;
            for (int w = 0; w < windows; w++) {
                boolean copy = (w % 2) == 0;
                properties.setIncrementalPgCopyMinRows(copy ? 1 : 0);
                properties.setIncrementalParallelMinRows(1);
                properties.setFullLoadParallelism(2);
                try (Connection c = DriverManager.getConnection(url, user, pass);
                     PreparedStatement ps = c.prepareStatement("INSERT INTO \""
                             + schema + "\".\"" + src + "\" VALUES (?,?,?,?)")) {
                    String payload = "y".repeat(128);
                    for (int i = 0; i < rows; i++) {
                        ps.setLong(1, nextId++);
                        ps.setString(2, "w" + w + "-" + i);
                        ps.setString(3, payload);
                        ps.setLong(4, nextCursor++);
                        ps.addBatch();
                        if ((i + 1) % 500 == 0) {
                            ps.executeBatch();
                        }
                    }
                    ps.executeBatch();
                }
                IncrementalPathStats.clear();
                SyncResult result = engine.runCycle(factory.build(project, "it-lock", null));
                assertThat(result.isSuccess()).as("window %s: %s", w, result.getErrors())
                        .isTrue();
                long expected = 2L + (long) (w + 1) * rows;
                try (Connection c = DriverManager.getConnection(url, user, pass);
                     Statement st = c.createStatement();
                     ResultSet rs = st.executeQuery("SELECT COUNT(*), COUNT(DISTINCT id) FROM \""
                             + schema + "\".\"" + dst + "\"")) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getLong(1)).as("row count window " + w).isEqualTo(expected);
                    assertThat(rs.getLong(2)).as("duplicates window " + w).isEqualTo(expected);
                }
                assertThat(stagingTables(url, user, pass, schema)).as("staging tables window " + w)
                        .isZero();
                assertThat(IncrementalPathStats.snapshot(project.getId())
                        .get(src.toUpperCase()).path().name())
                        .isEqualTo(copy ? "PARALLEL_COPY" : "PARALLEL_BATCH");
                long connections = activeConnections(url, user, pass, user);
                maxConnections = Math.max(maxConnections, connections);
                if (w == 0) {
                    connectionsAfterWarmup = connections;
                }
                assertThat(liveThreads("jync-inc-")).as("incremental worker threads window " + w)
                        .isZero();
                System.out.println("[SOAK incremental] window=" + w + " mode="
                        + (copy ? "COPY" : "DIRECT_BATCH") + " rows=" + rows
                        + " connections=" + connections + " heapUsed=" + usedHeap());
            }
            assertThat(maxConnections).as("PostgreSQL connections during soak")
                    .isLessThanOrEqualTo(connectionsAfterWarmup + 8);
            long heapAfter = usedHeap();
            System.out.println("[SOAK incremental] windows=" + windows + " baselineConnections="
                    + connectionsAfterWarmup + " maxConnections=" + maxConnections
                    + " heapBefore=" + heapBefore + " heapAfter=" + heapAfter);
        } finally {
            IncrementalPathStats.clear();
            properties.setIncrementalParallelMinRows(0);
            properties.setIncrementalPgCopyMinRows(1);
            properties.setIncrementalBulkMinRows(0);
            properties.setFullLoadParallelism(2);
            cleanPair(url, user, pass, schema, src, dst);
        }
    }

    @Test
    void repeatedEtlParallelFailureRetryRoundsDoNotLeakResources() throws Exception {
        String url = System.getenv("JYNC_PG_INC_SRC_URL");
        String user = env("JYNC_PG_INC_USER", "jync_app");
        String pass = System.getenv("JYNC_PG_INC_PASSWORD");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_PG_INC_PASSWORD is required");
        String schema = env("JYNC_PG_INC_SCHEMA", "public");
        int rounds = Math.max(1, Math.min(8, Integer.parseInt(env("JYNC_SOAK_ETL_ROUNDS",
                "4"))));
        int rows = 100;
        String h2Url = "jdbc:h2:mem:soaketl" + System.nanoTime()
                + ";DB_CLOSE_DELAY=-1;MODE=PostgreSQL";
        String srcTable = "SOAK_ETL_SRC";
        try (Connection h = DriverManager.getConnection(h2Url, "sa", "");
             Statement st = h.createStatement()) {
            st.execute("CREATE TABLE " + srcTable
                    + " (id BIGINT PRIMARY KEY, payload VARCHAR(512), seq BIGINT)");
            h.setAutoCommit(false);
            try (PreparedStatement ps = h.prepareStatement("INSERT INTO " + srcTable
                    + " VALUES (?,?,?)")) {
                for (int i = 1; i <= rows; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "p" + i);
                    ps.setLong(3, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            h.commit();
        }
        DatabaseConfig source = saved("soak-etl-src-" + System.nanoTime(), h2Url, "PUBLIC", "sa",
                "", ConnectionRole.SOURCE, DatabaseType.H2);
        DatabaseConfig target = saved("soak-etl-dst-" + System.nanoTime(), url, schema, user,
                pass, ConnectionRole.TARGET);
        String[] targets = new String[4];
        for (int i = 0; i < 4; i++) {
            targets[i] = "jync_soak_etl_dst" + (i + 1);
        }
        String fn = "jync_soak_etl_fail";
        dropTargets(url, user, pass, schema, targets, fn);
        createTargets(url, user, pass, schema, targets);
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + fn
                    + "\"() RETURNS trigger AS $$ BEGIN"
                    + " RAISE EXCEPTION 'soak injected failure'; END; $$ LANGUAGE plpgsql");
            st.execute("CREATE TRIGGER \"" + fn + "\" BEFORE INSERT ON \"" + schema
                    + "\".\"" + targets[1] + "\" FOR EACH ROW EXECUTE FUNCTION \""
                    + schema + "\".\"" + fn + "\"()");
        }
        EtlBatch batch = new EtlBatch();
        batch.setName("soak-etl-" + System.nanoTime());
        batch.setSourceDbId(source.getId());
        batch.setTargetDbId(target.getId());
        batch.setEnabled(false);
        batch.setParallelism(2);
        batch = batchRepository.save(batch);
        List<EtlTask> members = new ArrayList<>();
        for (String targetTable : targets) {
            EtlTask task = new EtlTask();
            task.setName("soak-etl-" + targetTable);
            task.setBatchId(batch.getId());
            task.setSourceDbId(source.getId());
            task.setTargetDbId(target.getId());
            task.setSourceSql("SELECT id, payload, seq FROM " + srcTable + " ORDER BY id");
            task.setTargetTable(targetTable);
            task.setWriteMode(EtlWriteMode.APPEND);
            task.setEnabled(false);
            members.add(taskRepository.save(task));
        }
        long connectionsAfterWarmup = -1;
        long maxConnections = 0;
        long heapBefore = usedHeap();
        try {
            for (int round = 0; round < rounds; round++) {
                truncateTargets(url, user, pass, schema, targets);
                setFailFunction(url, user, pass, schema, fn, true);
                batchService.execute(batch.getId());
                EtlBatchRun first = awaitLatestRun(batch.getId(), null, round * 2 + 1);
                assertThat(first.getFailedCount()).isEqualTo(1);
                assertThat(first.getOkCount()).isEqualTo(3);
                setFailFunction(url, user, pass, schema, fn, false);
                assertThat(batchService.submitRetryFailed(batch.getId(), first.getRunId()))
                        .isTrue();
                EtlBatchRun retry = awaitLatestRun(batch.getId(), first.getRunId(),
                        round * 2 + 2);
                assertThat(retry.getSuccess()).isTrue();
                assertThat(retry.getMembers()).isEqualTo(1);
                for (String targetTable : targets) {
                    assertThat(count(url, user, pass, schema, targetTable)).isEqualTo(rows);
                }
                assertThat(batchService.isRunning(batch.getId())).isFalse();
                assertThat(progressRepository.findById("batch:" + batch.getId())).isEmpty();
                for (EtlTask member : members) {
                    assertThat(progressRepository.findById("task:" + member.getId())).isEmpty();
                }
                assertThat(liveThreads("etl-batch-")).as("ETL member threads round " + round)
                        .isZero();
                long connections = activeConnections(url, user, pass, user);
                maxConnections = Math.max(maxConnections, connections);
                if (round == 0) {
                    connectionsAfterWarmup = connections;
                }
                System.out.println("[SOAK etl] round=" + round + " rowsPerTask=" + rows
                        + " connections=" + connections + " heapUsed=" + usedHeap());
            }
            assertThat(maxConnections).as("PostgreSQL connections during ETL soak")
                    .isLessThanOrEqualTo(connectionsAfterWarmup + 8);
            System.out.println("[SOAK etl] rounds=" + rounds + " baselineConnections="
                    + connectionsAfterWarmup + " maxConnections=" + maxConnections
                    + " heapBefore=" + heapBefore + " heapAfter=" + usedHeap());
        } finally {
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
            dropTargets(url, user, pass, schema, targets, fn);
        }
    }

    private void setFailFunction(String url, String user, String pass, String schema,
                                 String fn, boolean fail) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + fn
                    + "\"() RETURNS trigger AS $$ BEGIN"
                    + (fail ? " RAISE EXCEPTION 'soak injected failure';" : " RETURN NEW;")
                    + " END; $$ LANGUAGE plpgsql");
        }
    }

    private EtlBatchRun awaitLatestRun(Long batchId, String retryOfRunId, int minRuns)
            throws Exception {
        long deadline = System.currentTimeMillis() + 30_000L;
        while (System.currentTimeMillis() < deadline) {
            List<EtlBatchRun> runs = runRepository
                    .findTop20ByBatchIdOrderByStartedAtDesc(batchId);
            if (runs.size() >= minRuns) {
                for (EtlBatchRun run : runs) {
                    if (run.getFinishedAt() == null) {
                        continue;
                    }
                    if (retryOfRunId == null && run.getRetryOfRunId() == null) {
                        return run;
                    }
                    if (retryOfRunId != null && retryOfRunId.equals(run.getRetryOfRunId())) {
                        return run;
                    }
                }
            }
            Thread.sleep(25L);
        }
        throw new AssertionError("expected batch run not recorded for batch " + batchId);
    }

    private static void createTargets(String url, String user, String pass, String schema,
                                      String[] targets) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            for (String target : targets) {
                st.execute("CREATE TABLE \"" + schema + "\".\"" + target
                        + "\" (\"ID\" BIGINT PRIMARY KEY, \"PAYLOAD\" TEXT, \"SEQ\" BIGINT)");
            }
        }
    }

    private static void truncateTargets(String url, String user, String pass, String schema,
                                        String[] targets) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            for (String target : targets) {
                st.execute("TRUNCATE TABLE \"" + schema + "\".\"" + target + "\"");
            }
        }
    }

    private static void dropTargets(String url, String user, String pass, String schema,
                                    String[] targets, String fn) {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            for (String target : targets) {
                try {
                    st.execute("DROP TRIGGER IF EXISTS \"" + fn + "\" ON \"" + schema
                            + "\".\"" + target + "\"");
                } catch (Exception ignored) {
                    // table may not exist
                }
                st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + target + "\"");
            }
            st.execute("DROP FUNCTION IF EXISTS \"" + schema + "\".\"" + fn + "\"()");
        } catch (Exception ignored) {
            // best effort
        }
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

    private static long stagingTables(String url, String user, String pass, String schema)
            throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM pg_class c"
                     + " JOIN pg_namespace n ON n.oid = c.relnamespace"
                     + " WHERE n.nspname = '" + schema + "'"
                     + " AND c.relname LIKE 'jy_stg_%' AND c.relkind = 'r'")) {
            return rs.next() ? rs.getLong(1) : 0L;
        }
    }

    private static long activeConnections(String url, String user, String pass, String role)
            throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM pg_stat_activity"
                     + " WHERE datname = current_database() AND usename = '" + role
                     + "' AND state IS NOT NULL")) {
            return rs.next() ? rs.getLong(1) : 0L;
        }
    }

    private static long liveThreads(String prefix) {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .filter(thread -> thread.getName().startsWith(prefix))
                .count();
    }

    private static long usedHeap() {
        Runtime runtime = Runtime.getRuntime();
        return runtime.totalMemory() - runtime.freeMemory();
    }

    private DatabaseConfig saved(String name, String url, String schema, String user,
                                 String pass, ConnectionRole role) {
        return saved(name, url, schema, user, pass, role, DatabaseType.POSTGRESQL);
    }

    private DatabaseConfig saved(String name, String url, String schema, String user,
                                 String pass, ConnectionRole role, DatabaseType type) {
        DatabaseConfig c = new DatabaseConfig();
        c.setName(name);
        c.setType(type);
        c.setRole(role);
        c.setCustomUrl(url);
        c.setSchemaName(schema);
        c.setUsername(user);
        c.setPassword(crypto.encrypt(pass));
        return configs.save(c);
    }

    private static void cleanPair(String url, String user, String pass, String schema,
                                  String src, String dst) {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + dst + "\"");
            st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + src + "\"");
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
