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
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Regression benchmark for ETL batch parallelism and failed-member retry overhead.
 * The source is an in-memory H2 table scoped to the test JVM; the target is the configured
 * PostgreSQL server so the measured work is the real parallel load path.
 *
 * Env: JYNC_BENCH_PG_URL, JYNC_BENCH_PG_USER (default jync_app), JYNC_BENCH_PG_PASSWORD,
 * JYNC_BENCH_PG_SCHEMA (default public), JYNC_BENCH_ETL_ROWS (default 20000),
 * JYNC_BENCH_ETL_PAYLOAD (default 256).
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:etlparbench;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "app.tls.enabled=false", "app.tls.directory=target/benchmark-tls",
        "jync.node-id=benchmark-node",
        "sync.etl.batch-parallelism=1", "sync.batch-size=1000",
        "sync.etl.run-timeout-seconds=0"
})
@EnabledIfEnvironmentVariable(named = "JYNC_BENCH_PG_URL", matches = ".+")
class EtlBatchParallelBenchmarkIT {
    static {
        System.clearProperty("socksProxyHost");
        System.clearProperty("socksProxyPort");
    }

    @Autowired private EtlBatchService batchService;
    @Autowired private EtlBatchRepository batchRepository;
    @Autowired private EtlBatchRunRepository runRepository;
    @Autowired private EtlTaskRepository taskRepository;
    @Autowired private DatabaseConfigRepository configRepository;
    @Autowired private CryptoUtil crypto;

    @Test
    void batchParallelismAndRetryOverhead() throws Exception {
        String pgUrl = System.getenv("JYNC_BENCH_PG_URL");
        String user = env("JYNC_BENCH_PG_USER", "jync_app");
        String pass = System.getenv("JYNC_BENCH_PG_PASSWORD");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_BENCH_PG_PASSWORD is required");
        String schema = env("JYNC_BENCH_PG_SCHEMA", "public");
        int rows = Integer.parseInt(env("JYNC_BENCH_ETL_ROWS", "20000"));
        int payload = Integer.parseInt(env("JYNC_BENCH_ETL_PAYLOAD", "256"));
        String h2Url = "jdbc:h2:mem:etlbenchsrc" + System.nanoTime()
                + ";DB_CLOSE_DELAY=-1;MODE=PostgreSQL";
        String srcTable = "ETL_BENCH_SRC";
        try (Connection h = DriverManager.getConnection(h2Url, "sa", "");
             Statement st = h.createStatement()) {
            st.execute("CREATE TABLE " + srcTable
                    + " (id BIGINT PRIMARY KEY, payload VARCHAR(1024), seq BIGINT)");
            h.setAutoCommit(false);
            try (PreparedStatement ps = h.prepareStatement("INSERT INTO " + srcTable
                    + " VALUES (?,?,?)")) {
                String p = "x".repeat(payload);
                for (int i = 1; i <= rows; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, p + i);
                    ps.setLong(3, i);
                    ps.addBatch();
                    if (i % 1000 == 0) {
                        ps.executeBatch();
                    }
                }
                ps.executeBatch();
            }
            h.commit();
        }
        DatabaseConfig source = saved("etl-bench-src-" + System.nanoTime(), DatabaseType.H2,
                h2Url, "PUBLIC", "sa", "", ConnectionRole.SOURCE);
        DatabaseConfig target = saved("etl-bench-dst-" + System.nanoTime(),
                DatabaseType.POSTGRESQL, pgUrl, schema, user, pass, ConnectionRole.TARGET);

        for (int par : new int[]{1, 2, 4}) {
            String[] targets = new String[4];
            for (int i = 0; i < 4; i++) {
                targets[i] = "etl_bench_p" + par + "_t" + (i + 1);
            }
            dropTargets(pgUrl, user, pass, schema, targets);
            createTargets(pgUrl, user, pass, schema, targets);
            EtlBatch batch = createBatch("etl-bench-par" + par, source, target, par, targets,
                    schema, srcTable);
            long start = System.nanoTime();
            batchService.execute(batch.getId());
            long ms = (System.nanoTime() - start) / 1_000_000L;
            EtlBatchRun run = awaitLatestRun(batch.getId(), null);
            long total = 0;
            for (String table : targets) {
                total += count(pgUrl, user, pass, schema, table);
            }
            assertThat(run.getSuccess()).isTrue();
            assertThat(total).isEqualTo(rows * 4L);
            System.out.println("[BENCH etl] scenario=par" + par + " workers=" + par
                    + " rowsPerTask=" + rows + " tasks=4"
                    + " ms=" + ms
                    + " rowsPerSec=" + Math.round(rows * 4 * 1000.0 / Math.max(1, ms)));
            deleteBatch(batch, taskRepository.findByBatchIdOrderByIdAsc(batch.getId()));
            dropTargets(pgUrl, user, pass, schema, targets);
        }

        // Failure + retry: four members, one target trigger rejects the first run; after the
        // trigger is relaxed, retry only the failed member (and checkpoint/retry overhead is
        // measured separately from the clean parallel run above).
        String[] retryTargets = {
                "etl_bench_retry_t1", "etl_bench_retry_t2",
                "etl_bench_retry_t3", "etl_bench_retry_t4"};
        String fn = "etl_bench_fail_once";
        dropTargets(pgUrl, user, pass, schema, retryTargets);
        createTargets(pgUrl, user, pass, schema, retryTargets);
        try (Connection c = DriverManager.getConnection(pgUrl, user, pass);
             Statement st = c.createStatement()) {
            st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + fn
                    + "\"() RETURNS trigger AS $$ BEGIN"
                    + " RAISE EXCEPTION 'etl benchmark injected failure'; END;"
                    + " $$ LANGUAGE plpgsql");
            st.execute("CREATE TRIGGER \"" + fn + "\" BEFORE INSERT ON \"" + schema
                    + "\".\"" + retryTargets[1] + "\" FOR EACH ROW EXECUTE FUNCTION \""
                    + schema + "\".\"" + fn + "\"()");
        }
        EtlBatch retryBatch = createBatch("etl-bench-retry", source, target, 2, retryTargets,
                schema, srcTable);
        long firstStart = System.nanoTime();
        batchService.execute(retryBatch.getId());
        long firstMs = (System.nanoTime() - firstStart) / 1_000_000L;
        EtlBatchRun first = awaitLatestRun(retryBatch.getId(), null);
        assertThat(first.getFailedCount()).isEqualTo(1);
        assertThat(first.getOkCount()).isEqualTo(3);
        try (Connection c = DriverManager.getConnection(pgUrl, user, pass);
             Statement st = c.createStatement()) {
            st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + fn
                    + "\"() RETURNS trigger AS $$ BEGIN RETURN NEW; END;"
                    + " $$ LANGUAGE plpgsql");
        }
        long retryStart = System.nanoTime();
        assertThat(batchService.submitRetryFailed(retryBatch.getId(), first.getRunId()))
                .isTrue();
        EtlBatchRun retry = awaitLatestRun(retryBatch.getId(), first.getRunId());
        long retryMs = (System.nanoTime() - retryStart) / 1_000_000L;
        assertThat(retry.getSuccess()).isTrue();
        assertThat(retry.getMembers()).isEqualTo(1);
        long retryTotal = 0;
        for (String table : retryTargets) {
            retryTotal += count(pgUrl, user, pass, schema, table);
        }
        assertThat(retryTotal).isEqualTo(rows * 4L);
        System.out.println("[BENCH etl-retry] members=4 failed=1 parallel=2 rowsPerTask=" + rows
                + " initialMs=" + firstMs
                + " retryMs=" + retryMs
                + " retryRows=" + rows);
        deleteBatch(retryBatch, taskRepository.findByBatchIdOrderByIdAsc(retryBatch.getId()));
        try (Connection c = DriverManager.getConnection(pgUrl, user, pass);
             Statement st = c.createStatement()) {
            st.execute("DROP FUNCTION IF EXISTS \"" + schema + "\".\"" + fn + "\"() CASCADE");
        }
        dropTargets(pgUrl, user, pass, schema, retryTargets);
    }

    private EtlBatch createBatch(String name, DatabaseConfig source, DatabaseConfig target,
                                 int parallelism, String[] targets, String schema,
                                 String srcTable) {
        EtlBatch batch = new EtlBatch();
        batch.setName(name + "-" + System.nanoTime());
        batch.setSourceDbId(source.getId());
        batch.setTargetDbId(target.getId());
        batch.setEnabled(false);
        batch.setParallelism(parallelism);
        batch = batchRepository.save(batch);
        for (int i = 0; i < targets.length; i++) {
            EtlTask task = new EtlTask();
            task.setName(name + "-" + (i + 1));
            task.setBatchId(batch.getId());
            task.setSourceDbId(source.getId());
            task.setTargetDbId(target.getId());
            task.setSourceSql("SELECT id, payload, seq FROM " + srcTable + " ORDER BY id");
            task.setTargetTable(targets[i]);
            task.setWriteMode(EtlWriteMode.APPEND);
            task.setEnabled(false);
            taskRepository.save(task);
        }
        return batch;
    }

    private EtlBatchRun awaitLatestRun(Long batchId, String retryOfRunId) throws Exception {
        long deadline = System.currentTimeMillis() + 30_000L;
        while (System.currentTimeMillis() < deadline) {
            for (EtlBatchRun run : runRepository
                    .findTop20ByBatchIdOrderByStartedAtDesc(batchId)) {
                if (run.getFinishedAt() == null) {
                    continue;
                }
                if (retryOfRunId == null || retryOfRunId.equals(run.getRetryOfRunId())) {
                    return run;
                }
            }
            Thread.sleep(25L);
        }
        throw new AssertionError("batch run not recorded for batch " + batchId);
    }

    private void deleteBatch(EtlBatch batch, List<EtlTask> members) {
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

    private static void dropTargets(String url, String user, String pass, String schema,
                                    String[] targets) {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            for (String target : targets) {
                st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + target + "\"");
            }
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

    private DatabaseConfig saved(String name, DatabaseType type, String url, String schema,
                                 String user, String pass, ConnectionRole role) {
        DatabaseConfig c = new DatabaseConfig();
        c.setName(name);
        c.setType(type);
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
