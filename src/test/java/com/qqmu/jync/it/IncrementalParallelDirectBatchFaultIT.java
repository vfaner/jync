package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.sync.IncrementalPathStats;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Fault injection for the parallel incremental DIRECT_BATCH path (no PG COPY passthrough):
 * <ul>
 *   <li>a worker target connection is terminated mid-batch; the window falls back to the
 *       sequential writer, records the fallback and lands every row without duplicates;</li>
 *   <li>a stop request arrives while a worker batch is blocked in a target trigger; the
 *       cycle aborts at the commit boundary and a later normal cycle completes the window
 *       idempotently with no duplicate rows.</li>
 * </ul>
 *
 * Env: JYNC_PG_INC_SRC_URL, USER (default jync_app), PASSWORD, SCHEMA (default public).
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:pgpdbatchfault;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.batch-size=2",
        "sync.bulk-merge-min-rows=0", "sync.incremental-pg-copy-min-rows=0",
        "sync.incremental-bulk-min-rows=0", "sync.incremental-parallel-min-rows=1",
        "sync.full-load-parallelism=2",
        "sync.same-instance-server-baseline=false"
})
@EnabledIfEnvironmentVariable(named = "JYNC_PG_INC_SRC_URL", matches = ".+")
class IncrementalParallelDirectBatchFaultIT {
    static {
        System.clearProperty("socksProxyHost");
        System.clearProperty("socksProxyPort");
    }

    @Autowired private ProjectRepository projects;
    @Autowired private DatabaseConfigRepository configs;
    @Autowired private SyncContextFactory factory;
    @Autowired private SyncEngine engine;
    @Autowired private CryptoUtil crypto;

    @Test
    void workerConnectionDropFallsBackToSequentialBatchAndCompletes() throws Exception {
        String url = System.getenv("JYNC_PG_INC_SRC_URL");
        String user = env("JYNC_PG_INC_USER", "jync_app");
        String pass = env("JYNC_PG_INC_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_PG_INC_PASSWORD is required");
        String schema = env("JYNC_PG_INC_SCHEMA", "public");
        String src = "jync_pdb_drop_src";
        String dst = "jync_pdb_drop_dst";
        String fn = "jync_pdb_kill_once";
        String seq = "jync_pdb_kill_seq";
        IncrementalPathStats.clear();
        clean(url, user, pass, schema, src, dst, fn, seq);
        try {
            Project p = prepareProject(url, user, pass, schema, src, dst, "pg-direct-drop");
            insertRows(url, user, pass, schema, src, 3, 7, 64);
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                st.execute("CREATE SEQUENCE \"" + schema + "\".\"" + seq + "\"");
                st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + fn
                        + "\"() RETURNS trigger AS $$ BEGIN"
                        + " IF nextval('\"" + schema + "\".\"" + seq + "\"') = 1 THEN"
                        + " PERFORM pg_terminate_backend(pg_backend_pid());"
                        + " END IF; RETURN NEW; END; $$ LANGUAGE plpgsql");
                st.execute("CREATE TRIGGER \"" + fn + "\" BEFORE INSERT OR UPDATE ON \""
                        + schema + "\".\"" + dst + "\" FOR EACH ROW EXECUTE FUNCTION \""
                        + schema + "\".\"" + fn + "\"()");
            }

            SyncResult result = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(result.isSuccess()).as("%s", result.getErrors()).isTrue();
            assertThat(count(url, user, pass, schema, dst)).isEqualTo(7L);
            assertThat(duplicateCount(url, user, pass, schema, dst)).isZero();
            assertThat(IncrementalPathStats.parallelFallbackCount()).isEqualTo(1L);
            assertThat(IncrementalPathStats.snapshot(p.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(IncrementalPathStats.Path.DIRECT_BATCH);
            assertThat(scalar(url, user, pass, "SELECT is_called FROM \"" + schema
                    + "\".\"" + seq + "\"")).isEqualTo("t");
        } finally {
            IncrementalPathStats.clear();
            clean(url, user, pass, schema, src, dst, fn, seq);
        }
    }

    @Test
    void stopRequestDuringWorkerBatchAbortsAndNextCycleCompletesWithoutDuplicates()
            throws Exception {
        String url = System.getenv("JYNC_PG_INC_SRC_URL");
        String user = env("JYNC_PG_INC_USER", "jync_app");
        String pass = env("JYNC_PG_INC_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_PG_INC_PASSWORD is required");
        String schema = env("JYNC_PG_INC_SCHEMA", "public");
        String src = "jync_pdb_stop_src";
        String dst = "jync_pdb_stop_dst";
        String fn = "jync_pdb_slow_insert";
        IncrementalPathStats.clear();
        clean(url, user, pass, schema, src, dst, fn, null);
        try {
            Project p = prepareProject(url, user, pass, schema, src, dst, "pg-direct-stop");
            insertRows(url, user, pass, schema, src, 3, 7, 64);
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + fn
                        + "\"() RETURNS trigger AS $$ BEGIN"
                        + " PERFORM pg_sleep(0.15); RETURN NEW; END; $$ LANGUAGE plpgsql");
                st.execute("CREATE TRIGGER \"" + fn + "\" BEFORE INSERT OR UPDATE ON \""
                        + schema + "\".\"" + dst + "\" FOR EACH ROW EXECUTE FUNCTION \""
                        + schema + "\".\"" + fn + "\"()");
            }

            AtomicBoolean stop = new AtomicBoolean(false);
            AtomicReference<SyncResult> resultRef = new AtomicReference<>();
            AtomicReference<Throwable> errorRef = new AtomicReference<>();
            Thread runner = new Thread(() -> {
                try {
                    SyncContext ctx = factory.build(p, "it-lock", null, stop::get);
                    resultRef.set(engine.runCycle(ctx));
                } catch (Throwable t) {
                    errorRef.set(t);
                }
            }, "jync-direct-stop-it");
            runner.start();
            boolean observed = false;
            long deadline = System.currentTimeMillis() + 15_000L;
            while (System.currentTimeMillis() < deadline && runner.isAlive()) {
                if (insertActive(url, user, pass, dst)) {
                    stop.set(true);
                    observed = true;
                    break;
                }
                Thread.sleep(5L);
            }
            runner.join(20_000L);
            assertThat(observed).as("worker batch should be observed in pg_stat_activity")
                    .isTrue();
            assertThat(runner.isAlive()).isFalse();
            String failure = errorRef.get() != null ? errorRef.get().toString()
                    : resultRef.get() == null ? "" : String.valueOf(resultRef.get().getErrors());
            assertThat(failure).contains("stopped by request");
            assertThat(count(url, user, pass, schema, dst)).isBetween(2L, 7L);
            assertThat(duplicateCount(url, user, pass, schema, dst)).isZero();

            // Remove the delay trigger and let a normal cycle finish the remaining rows.
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                st.execute("DROP TRIGGER IF EXISTS \"" + fn + "\" ON \"" + schema
                        + "\".\"" + dst + "\"");
            }
            SyncResult next = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(next.isSuccess()).as("%s", next.getErrors()).isTrue();
            assertThat(count(url, user, pass, schema, dst)).isEqualTo(7L);
            assertThat(duplicateCount(url, user, pass, schema, dst)).isZero();
        } finally {
            IncrementalPathStats.clear();
            clean(url, user, pass, schema, src, dst, fn, null);
        }
    }

    private Project prepareProject(String url, String user, String pass, String schema,
                                   String src, String dst, String name) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            String ddl = " (id BIGINT PRIMARY KEY, name TEXT, payload TEXT, updated_seq BIGINT)";
            st.execute("CREATE TABLE \"" + schema + "\".\"" + src + "\"" + ddl);
            st.execute("CREATE TABLE \"" + schema + "\".\"" + dst + "\"" + ddl);
            st.execute("CREATE INDEX jync_pdb_upd ON \"" + schema + "\".\"" + src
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
        DatabaseConfig source = saved(name + "-src", url, schema, user, pass,
                ConnectionRole.SOURCE);
        DatabaseConfig target = saved(name + "-dst", url, schema, user, pass,
                ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src));
        config.setTableNameMapping(Map.of(src, dst));
        config.setCursorColumns(Map.of(src, "updated_seq"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName(name);
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        project = projects.save(project);
        SyncResult initial = engine.runCycle(factory.build(project, "it-lock", null));
        assertThat(initial.isSuccess()).as("%s", initial.getErrors()).isTrue();
        IncrementalPathStats.clear();
        return project;
    }

    private static boolean insertActive(String url, String user, String pass, String dst)
            throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT EXISTS (SELECT 1 FROM pg_stat_activity"
                     + " WHERE datname = current_database() AND state = 'active'"
                     + " AND query LIKE '%INSERT INTO \"public\".\"" + dst + "\"%')")) {
            return rs.next() && rs.getBoolean(1);
        }
    }

    private static void insertRows(String url, String user, String pass, String schema,
                                   String table, int from, int to, int width) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             PreparedStatement ps = c.prepareStatement("INSERT INTO \"" + schema + "\".\""
                     + table + "\" VALUES (?,?,?,?)")) {
            String payload = "x".repeat(width);
            for (int i = from; i <= to; i++) {
                ps.setLong(1, i);
                ps.setString(2, "new" + i);
                ps.setString(3, payload);
                ps.setLong(4, i);
                ps.addBatch();
            }
            ps.executeBatch();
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

    private static long duplicateCount(String url, String user, String pass, String schema,
                                       String table) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) - COUNT(DISTINCT id) FROM \""
                     + schema + "\".\"" + table + "\"")) {
            return rs.next() ? rs.getLong(1) : 0L;
        }
    }

    private static void clean(String url, String user, String pass, String schema,
                              String src, String dst, String fn, String seq) {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            st.execute("DROP TRIGGER IF EXISTS \"" + fn + "\" ON \"" + schema + "\".\"" + dst + "\"");
            st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + dst + "\"");
            st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + src + "\"");
            st.execute("DROP FUNCTION IF EXISTS \"" + schema + "\".\"" + fn + "\"()");
            if (seq != null) {
                st.execute("DROP SEQUENCE IF EXISTS \"" + schema + "\".\"" + seq + "\"");
            }
        } catch (Exception ignored) {
            // best effort
        }
    }

    private DatabaseConfig saved(String name, String url, String schema, String user,
                                 String pass, ConnectionRole role) {
        DatabaseConfig c = new DatabaseConfig();
        c.setName(name);
        c.setType(DatabaseType.POSTGRESQL);
        c.setRole(role);
        c.setCustomUrl(url);
        c.setSchemaName(schema);
        c.setUsername(user);
        c.setPassword(crypto.encrypt(pass));
        return configs.save(c);
    }

    private static String scalar(String url, String user, String pass, String sql)
            throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
