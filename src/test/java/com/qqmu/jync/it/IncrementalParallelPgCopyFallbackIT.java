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
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Fault injection for parallel incremental COPY: a target-side row trigger fails the first
 * merge (sequence-backed, so the failure is non-transactional and fires exactly once). The
 * parallel attempt must fall back to one sequential COPY stream, record the fallback, and
 * block parallel for the table's TTL; the next window must skip parallel, increment the
 * blocked counter, and still apply every row.
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:pgparfb;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.bulk-merge-min-rows=0", "sync.incremental-pg-copy-min-rows=1",
        "sync.incremental-bulk-min-rows=0", "sync.incremental-parallel-min-rows=1",
        "sync.full-load-parallelism=2",
        "sync.same-instance-server-baseline=false"
})
@EnabledIfEnvironmentVariable(named = "JYNC_PG_INC_SRC_URL", matches = ".+")
class IncrementalParallelPgCopyFallbackIT {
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
    void parallelMergeFailureFallsBackAndBacksOffNextWindow() throws Exception {
        String srcUrl = System.getenv("JYNC_PG_INC_SRC_URL");
        String dstUrl = env("JYNC_PG_INC_DST_URL", srcUrl);
        String user = env("JYNC_PG_INC_USER", "jync_app");
        String pass = env("JYNC_PG_INC_PASSWORD", "");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_PG_INC_PASSWORD is required");
        String schema = env("JYNC_PG_INC_SCHEMA", "public");
        String src = "jync_pgc_fb_src";
        String dst = "jync_pgc_fb_dst";
        String fn = "jync_pgfail_once";
        String seq = "jync_pgfail_seq";
        String ddl = " (id BIGINT PRIMARY KEY, name TEXT, payload TEXT, updated_seq BIGINT)";
        IncrementalPathStats.clear();
        clean(srcUrl, dstUrl, user, pass, schema, src, dst, fn, seq);
        try {
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 Connection tc = DriverManager.getConnection(dstUrl, user, pass);
                 Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
                sst.execute("CREATE TABLE \"" + schema + "\".\"" + src + "\"" + ddl);
                tst.execute("CREATE TABLE \"" + schema + "\".\"" + dst + "\"" + ddl);
                sst.execute("CREATE INDEX jync_pgc_fb_upd ON \"" + schema + "\".\"" + src
                        + "\" (updated_seq)");
                try (PreparedStatement ps = sc.prepareStatement("INSERT INTO \""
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
                sst.execute("ANALYZE \"" + schema + "\".\"" + src + "\"");
            }
            DatabaseConfig source = saved("pgfb-src", srcUrl, schema, user, pass,
                    ConnectionRole.SOURCE);
            DatabaseConfig target = saved("pgfb-dst", dstUrl, schema, user, pass,
                    ConnectionRole.TARGET);
            SyncConfig config = new SyncConfig();
            config.setTables(Set.of(src));
            config.setTableNameMapping(Map.of(src, dst));
            config.setCursorColumns(Map.of(src, "UPDATED_SEQ"));
            config.setSyncProcedures(false);
            config.setSyncViews(false);
            config.setSyncIndexes(false);
            Project project = new Project();
            project.setName("pg-parallel-fallback");
            project.setSourceDbId(source.getId());
            project.setTargetDbId(target.getId());
            project.setSyncConfig(factory.serializeConfig(config));
            project.setEnabled(false);
            project = projects.save(project);
            final Project p = project;
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();

            try (Connection tc = DriverManager.getConnection(dstUrl, user, pass);
                 Statement st = tc.createStatement()) {
                st.execute("CREATE SEQUENCE \"" + schema + "\".\"" + seq + "\"");
                st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + fn
                        + "\"() RETURNS trigger AS $$ BEGIN"
                        + " IF nextval('\"" + schema + "\".\"" + seq + "\"') = 1 THEN"
                        + " RAISE EXCEPTION 'injected parallel merge failure';"
                        + " END IF; RETURN NEW; END; $$ LANGUAGE plpgsql");
                st.execute("CREATE TRIGGER \"" + fn + "\" BEFORE INSERT OR UPDATE ON \""
                        + schema + "\".\"" + dst + "\" FOR EACH ROW EXECUTE FUNCTION \""
                        + schema + "\".\"" + fn + "\"()");
            }
            insertRows(srcUrl, user, pass, schema, src, 3, 7, "new", 64);
            SyncResult second = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
            assertThat(prepareCount(dstUrl, user, pass, schema, dst)).isEqualTo(7L);
            assertThat(IncrementalPathStats.parallelFallbackCount()).isEqualTo(1L);
            assertThat(IncrementalPathStats.snapshot(p.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(IncrementalPathStats.Path.COPY_PASSTHROUGH);

            insertRows(srcUrl, user, pass, schema, src, 8, 9, "more", 64);
            SyncResult third = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(third.isSuccess()).as("%s", third.getErrors()).isTrue();
            assertThat(prepareCount(dstUrl, user, pass, schema, dst)).isEqualTo(9L);
            assertThat(IncrementalPathStats.parallelBlockedCount()).isGreaterThanOrEqualTo(1L);
        } finally {
            IncrementalPathStats.clear();
            clean(srcUrl, dstUrl, user, pass, schema, src, dst, fn, seq);
        }
    }

    private static void insertRows(String url, String user, String pass, String schema,
                                   String table, int from, int to, String prefix, int width)
            throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             PreparedStatement ps = c.prepareStatement("INSERT INTO \"" + schema + "\".\""
                     + table + "\" VALUES (?,?,?,?)")) {
            String payload = "x".repeat(width);
            for (int i = from; i <= to; i++) {
                ps.setLong(1, i);
                ps.setString(2, prefix + i);
                ps.setString(3, payload);
                ps.setLong(4, i);
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private static void clean(String srcUrl, String dstUrl, String user, String pass,
                              String schema, String src, String dst, String fn, String seq) {
        try (Connection c = DriverManager.getConnection(srcUrl, user, pass);
             Statement st = c.createStatement()) {
            st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + src + "\"");
        } catch (Exception ignored) {
            // best effort
        }
        try (Connection c = DriverManager.getConnection(dstUrl, user, pass);
             Statement st = c.createStatement()) {
            st.execute("DROP TRIGGER IF EXISTS \"" + fn + "\" ON \"" + schema + "\".\"" + dst + "\"");
            st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + dst + "\"");
            st.execute("DROP FUNCTION IF EXISTS \"" + schema + "\".\"" + fn + "\"()");
            st.execute("DROP SEQUENCE IF EXISTS \"" + schema + "\".\"" + seq + "\"");
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static long prepareCount(String url, String user, String pass, String schema,
                                     String table) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM \"" + schema + "\".\""
                     + table + "\"")) {
            return rs.next() ? rs.getLong(1) : 0L;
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

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
