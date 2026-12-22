package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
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
 * Real-database acceptance for ETL parallel member isolation, failed-member retry and
 * checkpoint resume. One member (dst2) commits its first 2-row batch and then fails on row 3;
 * the other two members finish. The retry re-runs only the failed member from its checkpoint
 * and fills the remaining rows without duplicating the rows already committed.
 *
 * Env: JYNC_PG_INC_SRC_URL, USER (default jync_app), PASSWORD, SCHEMA (default public).
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:etlbatchrealfault;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.batch-size=2", "sync.etl.batch-parallelism=1",
        "sync.etl.run-timeout-seconds=0"
})
@EnabledIfEnvironmentVariable(named = "JYNC_PG_INC_SRC_URL", matches = ".+")
class EtlBatchParallelRealFaultIT {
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
    void failedMemberRetriesFromCheckpointWhileOtherMembersAreNotRepeated() throws Exception {
        String url = System.getenv("JYNC_PG_INC_SRC_URL");
        String user = env("JYNC_PG_INC_USER", "jync_app");
        String pass = env("JYNC_PG_INC_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_PG_INC_PASSWORD is required");
        String schema = env("JYNC_PG_INC_SCHEMA", "public");
        String[] sources = {"jync_etl_par_src1", "jync_etl_par_src2", "jync_etl_par_src3"};
        String[] targets = {"jync_etl_par_dst1", "jync_etl_par_dst2", "jync_etl_par_dst3"};
        String fn = "jync_etl_fail_second_batch";
        String seq = "jync_etl_fail_seq";
        clean(url, user, pass, schema, sources, targets, fn, seq);
        DatabaseConfig source = saved("etl-real-src", url, schema, user, pass,
                ConnectionRole.SOURCE);
        DatabaseConfig target = saved("etl-real-dst", url, schema, user, pass,
                ConnectionRole.TARGET);
        EtlBatch batch = null;
        List<EtlTask> members = List.of();
        try {
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                for (int i = 0; i < 3; i++) {
                    st.execute("CREATE TABLE \"" + schema + "\".\"" + sources[i]
                            + "\" (id BIGINT PRIMARY KEY, name TEXT)");
                    st.execute("CREATE TABLE \"" + schema + "\".\"" + targets[i]
                            + "\" (id BIGINT PRIMARY KEY, name TEXT)");
                }
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO \""
                        + schema + "\".\"" + sources[0] + "\" VALUES (?, ?)")) {
                    for (int i = 1; i <= 5; i++) {
                        ps.setLong(1, i);
                        ps.setString(2, "n" + i);
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }
                for (int i = 1; i < 3; i++) {
                    try (PreparedStatement ins = c.prepareStatement("INSERT INTO \""
                            + schema + "\".\"" + sources[i] + "\" SELECT id, name FROM \""
                            + schema + "\".\"" + sources[0] + "\"")) {
                        ins.executeUpdate();
                    }
                }
                st.execute("CREATE SEQUENCE \"" + schema + "\".\"" + seq + "\"");
                st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + fn
                        + "\"() RETURNS trigger AS $$ BEGIN"
                        + " IF NEW.id = 3 AND nextval('\"" + schema + "\".\"" + seq
                        + "\"') = 1 THEN"
                        + " RAISE EXCEPTION 'injected etl member failure';"
                        + " END IF; RETURN NEW; END; $$ LANGUAGE plpgsql");
                st.execute("CREATE TRIGGER \"" + fn + "\" BEFORE INSERT ON \"" + schema
                        + "\".\"" + targets[1] + "\" FOR EACH ROW EXECUTE FUNCTION \""
                        + schema + "\".\"" + fn + "\"()");
            }

            batch = new EtlBatch();
            batch.setName("etl-parallel-real-fault");
            batch.setSourceDbId(source.getId());
            batch.setTargetDbId(target.getId());
            batch.setEnabled(false);
            batch.setParallelism(2);
            batch = batchRepository.save(batch);
            Long batchId = batch.getId();
            java.util.List<EtlTask> created = new java.util.ArrayList<>();
            for (int i = 0; i < 3; i++) {
                EtlTask task = new EtlTask();
                task.setName("member-" + (i + 1));
                task.setBatchId(batchId);
                task.setSourceDbId(source.getId());
                task.setTargetDbId(target.getId());
                task.setSourceSql("SELECT id, name FROM \"" + schema + "\".\"" + sources[i]
                        + "\" ORDER BY id");
                task.setTargetTable(targets[i]);
                task.setWriteMode(EtlWriteMode.APPEND);
                task.setResumeKeyColumn("id");
                task.setEnabled(false);
                created.add(taskRepository.save(task));
            }
            members = created;

            batchService.execute(batchId);

            List<EtlBatchRun> runs = runRepository
                    .findTop20ByBatchIdOrderByStartedAtDesc(batchId);
            assertThat(runs).hasSize(1);
            EtlBatchRun first = runs.get(0);
            assertThat(first.getParallelism()).isEqualTo(2);
            assertThat(first.getFailedCount()).isEqualTo(1);
            assertThat(first.getOkCount()).isEqualTo(2);
            assertThat(first.getSuccess()).isFalse();
            assertThat(count(url, user, pass, schema, targets[0])).isEqualTo(5L);
            assertThat(count(url, user, pass, schema, targets[1])).isEqualTo(2L);
            assertThat(count(url, user, pass, schema, targets[2])).isEqualTo(5L);
            assertThat(scalar(url, user, pass, "SELECT is_called FROM \"" + schema
                    + "\".\"" + seq + "\"")).isEqualTo("t");

            assertThat(batchService.submitRetryFailed(batchId, first.getRunId())).isTrue();
            EtlBatchRun retry = awaitRetryRun(batchId, first.getRunId());
            assertThat(retry.getTriggerType()).isEqualTo("RETRY");
            assertThat(retry.getRetryOfRunId()).isEqualTo(first.getRunId());
            assertThat(retry.getMembers()).isEqualTo(1);
            assertThat(retry.getOkCount()).isEqualTo(1);
            assertThat(retry.getFailedCount()).isZero();
            assertThat(retry.getSuccess()).isTrue();

            assertThat(count(url, user, pass, schema, targets[0])).isEqualTo(5L);
            assertThat(count(url, user, pass, schema, targets[1])).isEqualTo(5L);
            assertThat(countDistinctOrTotalDifference(url, user, pass, schema, targets[1]))
                    .isZero();
            assertThat(count(url, user, pass, schema, targets[2])).isEqualTo(5L);
            assertThat(scalar(url, user, pass, "SELECT COUNT(*) FROM \"" + schema + "\".\""
                    + targets[1] + "\" WHERE id BETWEEN 1 AND 5")).isEqualTo("5");
        } finally {
            if (batch != null) {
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
            clean(url, user, pass, schema, sources, targets, fn, seq);
        }
    }

    private EtlBatchRun awaitRetryRun(Long batchId, String sourceRunId)
            throws Exception {
        long deadline = System.currentTimeMillis() + 20_000L;
        while (System.currentTimeMillis() < deadline) {
            for (EtlBatchRun run : runRepository
                    .findTop20ByBatchIdOrderByStartedAtDesc(batchId)) {
                if (sourceRunId.equals(run.getRetryOfRunId())
                        && run.getFinishedAt() != null) {
                    return run;
                }
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("retry run for " + sourceRunId + " was not recorded");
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

    private static long count(String url, String user, String pass, String schema,
                              String table) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM \"" + schema + "\".\""
                     + table + "\"")) {
            return rs.next() ? rs.getLong(1) : 0L;
        }
    }

    private static long countDistinctOrTotalDifference(String url, String user, String pass,
                                                       String schema, String table)
            throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) - COUNT(DISTINCT id) FROM \""
                     + schema + "\".\"" + table + "\"")) {
            return rs.next() ? rs.getLong(1) : 0L;
        }
    }

    private static String scalar(String url, String user, String pass, String sql)
            throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private static void clean(String url, String user, String pass, String schema,
                              String[] sources, String[] targets, String fn, String seq) {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            st.execute("DROP TRIGGER IF EXISTS \"" + fn + "\" ON \"" + schema + "\".\""
                    + targets[1] + "\"");
            for (int i = 0; i < sources.length; i++) {
                st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + targets[i] + "\"");
                st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + sources[i] + "\"");
            }
            st.execute("DROP FUNCTION IF EXISTS \"" + schema + "\".\"" + fn + "\"()");
            st.execute("DROP SEQUENCE IF EXISTS \"" + schema + "\".\"" + seq + "\"");
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
