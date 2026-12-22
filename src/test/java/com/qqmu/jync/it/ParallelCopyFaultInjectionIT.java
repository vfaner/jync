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
import com.qqmu.jync.service.sync.PgCopyBridge;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Fault injection around the parallel incremental COPY path on real PostgreSQL:
 * <ul>
 *   <li>a target worker connection is terminated mid-COPY by a trigger attached to the newly
 *       created staging table (via an event trigger). The failed parallel attempt must fall
 *       back to one stream, record the fallback, clean up the staging table and still land
 *       every row;</li>
 *   <li>the lease is dropped while the single merge statement is executing; the merge must
 *       roll back, the staging table must be dropped and the cycle must stop as a lost lease
 *       instead of falling back or leaving partial target rows.</li>
 * </ul>
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:pgparcopyfault;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.bulk-merge-min-rows=0", "sync.incremental-pg-copy-min-rows=1",
        "sync.incremental-bulk-min-rows=0", "sync.incremental-parallel-min-rows=1",
        "sync.full-load-parallelism=2",
        "sync.same-instance-server-baseline=false"
})
@EnabledIfEnvironmentVariable(named = "JYNC_PG_INC_SRC_URL", matches = ".+")
class ParallelCopyFaultInjectionIT {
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
    void targetWorkerConnectionDropMidCopyFallsBackAndCleansStaging() throws Exception {
        String url = System.getenv("JYNC_PG_INC_SRC_URL");
        String user = env("JYNC_PG_INC_USER", "jync_app");
        String pass = env("JYNC_PG_INC_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_PG_INC_PASSWORD is required");
        String schema = env("JYNC_PG_INC_SCHEMA", "public");
        String src = "jync_pgc_kill_src";
        String dst = "jync_pgc_kill_dst";
        String fn = "jync_kill_copy_once";
        String attachFn = "jync_attach_kill_ddl";
        String seq = "jync_kill_copy_seq";
        String eventTrigger = "jync_kill_copy_evt";
        IncrementalPathStats.clear();
        clean(url, user, pass, schema, src, dst, fn, attachFn, seq, eventTrigger);
        try {
            Project p = prepareProject(url, user, pass, schema, src, dst, "pg-copy-kill");
            insertRows(url, user, pass, schema, src, 3, 7);

            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                st.execute("CREATE SEQUENCE \"" + schema + "\".\"" + seq + "\"");
                st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + fn
                        + "\"() RETURNS trigger AS $$ BEGIN"
                        + " IF nextval('\"" + schema + "\".\"" + seq + "\"') = 1 THEN"
                        + " PERFORM pg_terminate_backend(pg_backend_pid());"
                        + " END IF; RETURN NEW; END; $$ LANGUAGE plpgsql");
                st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + attachFn
                        + "\"() RETURNS event_trigger AS $$"
                        + " DECLARE cmd record; ns text; rel text; BEGIN"
                        + " FOR cmd IN SELECT * FROM pg_event_trigger_ddl_commands()"
                        + "   WHERE command_tag IN ('CREATE TABLE', 'CREATE TABLE AS') LOOP"
                        + "   SELECT n.nspname, c.relname INTO ns, rel FROM pg_class c"
                        + "     JOIN pg_namespace n ON n.oid = c.relnamespace"
                        + "     WHERE c.oid = cmd.objid AND c.relkind = 'r';"
                        + "   IF rel IS NOT NULL AND rel LIKE 'jy_stg_%' THEN"
                        + "     EXECUTE format('CREATE TRIGGER jync_kill_copy_trg"
                        + " BEFORE INSERT ON %I.%I FOR EACH ROW EXECUTE FUNCTION %I.%I()',"
                        + " ns, rel, '" + schema + "', '" + fn + "');"
                        + "   END IF;"
                        + " END LOOP; END; $$ LANGUAGE plpgsql");
                st.execute("CREATE EVENT TRIGGER \"" + eventTrigger + "\""
                        + " ON ddl_command_end WHEN TAG IN ('CREATE TABLE', 'CREATE TABLE AS')"
                        + " EXECUTE FUNCTION \"" + schema + "\".\"" + attachFn + "\"()");
            }

            SyncResult result = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(result.isSuccess()).as("%s", result.getErrors()).isTrue();
            assertThat(count(url, user, pass, schema, dst)).isEqualTo(7L);
            assertThat(IncrementalPathStats.parallelFallbackCount()).isEqualTo(1L);
            assertThat(IncrementalPathStats.snapshot(p.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(IncrementalPathStats.Path.COPY_PASSTHROUGH);
            assertThat(scalar(url, user, pass, "SELECT is_called FROM \"" + schema
                    + "\".\"" + seq + "\"")).isEqualTo("t");
            assertThat(stagingTableCount(url, user, pass, schema)).isZero();
        } finally {
            IncrementalPathStats.clear();
            clean(url, user, pass, schema, src, dst, fn, attachFn, seq, eventTrigger);
        }
    }

    @Test
    void leaseLostBeforeMergeRollsBackAndCleansStaging() throws Exception {
        String url = System.getenv("JYNC_PG_INC_SRC_URL");
        String user = env("JYNC_PG_INC_USER", "jync_app");
        String pass = env("JYNC_PG_INC_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_PG_INC_PASSWORD is required");
        String schema = env("JYNC_PG_INC_SCHEMA", "public");
        String src = "jync_pgc_lost_src";
        String dst = "jync_pgc_lost_dst";
        String fn = "jync_slow_merge";
        IncrementalPathStats.clear();
        clean(url, user, pass, schema, src, dst, fn, null, null, null);
        try {
            Project p = prepareProject(url, user, pass, schema, src, dst, "pg-copy-lost-lease");
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + fn
                        + "\"() RETURNS trigger AS $$ BEGIN"
                        + " IF position('AS jync_t' in current_query()) > 0 THEN"
                        + " PERFORM pg_sleep(0.25);"
                        + " END IF; RETURN NEW; END; $$ LANGUAGE plpgsql");
                st.execute("CREATE TRIGGER \"" + fn + "\" BEFORE INSERT OR UPDATE ON \""
                        + schema + "\".\"" + dst + "\" FOR EACH ROW EXECUTE FUNCTION \""
                        + schema + "\".\"" + fn + "\"()");
            }
            insertRows(url, user, pass, schema, src, 3, 7);

            AtomicBoolean leaseAlive = new AtomicBoolean(true);
            AtomicReference<SyncResult> resultRef = new AtomicReference<>();
            AtomicReference<Throwable> errorRef = new AtomicReference<>();
            Thread runner = new Thread(() -> {
                try {
                    SyncContext ctx = factory.build(p, "it-lock", leaseAlive::get);
                    resultRef.set(engine.runCycle(ctx));
                } catch (Throwable t) {
                    errorRef.set(t);
                }
            }, "jync-lease-loss-it");
            runner.start();
            boolean observed = false;
            long deadline = System.currentTimeMillis() + 15_000L;
            while (System.currentTimeMillis() < deadline && runner.isAlive()) {
                if (mergeActive(url, user, pass, dst)) {
                    leaseAlive.set(false);
                    observed = true;
                    break;
                }
                Thread.sleep(5L);
            }
            runner.join(20_000L);
            assertThat(observed).as("parallel merge should be observed in pg_stat_activity")
                    .isTrue();
            assertThat(runner.isAlive()).isFalse();
            // Either syncOneTable swallowed the table error into the result or the engine
            // surfaced LockLostException; both mean the lease loss stopped the cycle.
            String failure = errorRef.get() != null ? errorRef.get().toString()
                    : resultRef.get() == null ? "" : String.valueOf(resultRef.get().getErrors());
            assertThat(failure).contains("lock lost");
            assertThat(count(url, user, pass, schema, dst)).isEqualTo(2L);
            assertThat(stagingTableCount(url, user, pass, schema)).isZero();
        } finally {
            IncrementalPathStats.clear();
            clean(url, user, pass, schema, src, dst, fn, null, null, null);
        }
    }

    private Project prepareProject(String url, String user, String pass, String schema,
                                   String src, String dst, String name) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            String ddl = " (id BIGINT PRIMARY KEY, name TEXT, payload TEXT, updated_seq BIGINT)";
            st.execute("CREATE TABLE \"" + schema + "\".\"" + src + "\"" + ddl);
            st.execute("CREATE TABLE \"" + schema + "\".\"" + dst + "\"" + ddl);
            st.execute("CREATE INDEX jync_pgc_kill_upd ON \"" + schema + "\".\"" + src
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
        config.setCursorColumns(Map.of(src, "UPDATED_SEQ"));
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

    private static boolean mergeActive(String url, String user, String pass, String dst)
            throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT EXISTS (SELECT 1 FROM pg_stat_activity"
                     + " WHERE datname = current_database() AND state = 'active'"
                     + " AND query LIKE '%" + dst + "%'"
                     + " AND query LIKE '%AS jync_t%')")) {
            return rs.next() && rs.getBoolean(1);
        }
    }

    private static long stagingTableCount(String url, String user, String pass, String schema)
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

    private static void insertRows(String url, String user, String pass, String schema,
                                   String table, int from, int to) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             PreparedStatement ps = c.prepareStatement("INSERT INTO \"" + schema + "\".\""
                     + table + "\" VALUES (?,?,?,?)")) {
            String payload = "x".repeat(64);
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

    private static void clean(String url, String user, String pass, String schema,
                              String src, String dst, String fn, String attachFn,
                              String seq, String eventTrigger) {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            if (eventTrigger != null) {
                st.execute("DROP EVENT TRIGGER IF EXISTS \"" + eventTrigger + "\"");
            }
            dropStagingTables(st, schema);
            st.execute("DROP TRIGGER IF EXISTS \"" + fn + "\" ON \"" + schema + "\".\"" + dst + "\"");
            st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + dst + "\"");
            st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + src + "\"");
            if (fn != null) {
                st.execute("DROP FUNCTION IF EXISTS \"" + schema + "\".\"" + fn + "\"()");
            }
            if (attachFn != null) {
                st.execute("DROP FUNCTION IF EXISTS \"" + schema + "\".\"" + attachFn + "\"()");
            }
            if (seq != null) {
                st.execute("DROP SEQUENCE IF EXISTS \"" + schema + "\".\"" + seq + "\"");
            }
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static void dropStagingTables(Statement st, String schema) {
        try (ResultSet rs = st.executeQuery("SELECT tablename FROM pg_tables"
                + " WHERE schemaname = '" + schema + "' AND tablename LIKE 'jy_stg_%'")) {
            java.util.List<String> names = new java.util.ArrayList<>();
            while (rs.next()) {
                names.add(rs.getString(1));
            }
            for (String name : names) {
                st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + name + "\"");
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
