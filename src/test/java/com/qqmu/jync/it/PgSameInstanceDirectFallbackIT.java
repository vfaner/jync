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
import com.qqmu.jync.service.sync.FullLoadPathStats;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Fault-injection acceptance for a real PostgreSQL source/target: a row trigger rejects the
 * {@code WITH jync_upserted ... ON CONFLICT} direct-upsert statement while allowing the
 * staged {@code INSERT ... SELECT ... ON CONFLICT} merge. The page must roll back the failed
 * direct statement, fall back to staging, and still land the complete dataset; a sequence
 * marker proves the injected failure actually fired.
 *
 * Env: JYNC_PG_FALLBACK_IT_URL, USER (default jync_app), PASSWORD, SCHEMA (default public).
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:pgsamefallback;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.same-instance-chunk-max-rows=2", "sync.full-load-parallelism=2",
        "sync.bulk-merge-min-rows=0"
})
class PgSameInstanceDirectFallbackIT {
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
    @EnabledIfEnvironmentVariable(named = "JYNC_PG_FALLBACK_IT_URL", matches = ".+")
    void directUpsertFailureFallsBackToStaging() throws Exception {
        String url = System.getenv("JYNC_PG_FALLBACK_IT_URL");
        String user = System.getenv("JYNC_PG_FALLBACK_IT_USER");
        if (user == null || user.isBlank()) {
            user = "jync_app";
        }
        String pass = System.getenv("JYNC_PG_FALLBACK_IT_PASSWORD");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_PG_FALLBACK_IT_PASSWORD is required");
        String schema = System.getenv("JYNC_PG_FALLBACK_IT_SCHEMA");
        if (schema == null || schema.isBlank()) {
            schema = "public";
        }
        String src = "jync_fb_src";
        String dst = "jync_fb_dst";
        String fn = "jync_fail_direct_upsert";
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            dropTriggerAndTables(st, schema, src, dst, fn);
            String ddl = " (id BIGINT PRIMARY KEY, name TEXT, updated_seq BIGINT NOT NULL)";
            st.execute("CREATE TABLE \"" + schema + "\".\"" + src + "\"" + ddl);
            st.execute("CREATE TABLE \"" + schema + "\".\"" + dst + "\"" + ddl);
            st.execute("CREATE INDEX jync_fb_upd ON \"" + schema + "\".\"" + src
                    + "\" (updated_seq)");
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO \""
                    + schema + "\".\"" + src + "\" VALUES (?,?,?)")) {
                for (int i = 1; i <= 5; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "old" + i);
                    ps.setLong(3, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO \""
                    + schema + "\".\"" + dst + "\" VALUES (?,?,?)")) {
                ps.setLong(1, 3);
                ps.setString(2, "stale3");
                ps.setLong(3, 3);
                ps.addBatch();
                ps.setLong(1, 99);
                ps.setString(2, "keep");
                ps.setLong(3, 99);
                ps.addBatch();
                ps.executeBatch();
            }
            st.execute("CREATE SEQUENCE \"" + schema + "\".\"jync_fb_fault_seq\"");
            st.execute("CREATE OR REPLACE FUNCTION \"" + schema + "\".\"" + fn
                    + "\"() RETURNS trigger AS $$ BEGIN"
                    + " IF position('WITH jync_upserted' in current_query()) > 0 THEN"
                    + " PERFORM nextval('\"" + schema + "\".\"jync_fb_fault_seq\"');"
                    + " RAISE EXCEPTION 'injected direct path failure';"
                    + " END IF; RETURN NEW; END; $$ LANGUAGE plpgsql");
            st.execute("CREATE TRIGGER \"" + fn + "\" BEFORE INSERT OR UPDATE ON \""
                    + schema + "\".\"" + dst + "\" FOR EACH ROW EXECUTE FUNCTION \""
                    + schema + "\".\"" + fn + "\"()");
        }
        DatabaseConfig source = savedConfig("fb-src", url, schema, user, pass,
                ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("fb-dst", url, schema, user, pass,
                ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src));
        config.setTableNameMapping(Map.of(src, dst));
        config.setCursorColumns(Map.of(src, "updated_seq"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("pg-fallback-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        project = projects.save(project);
        try {
            SyncResult result = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(result.isSuccess()).as("%s", result.getErrors()).isTrue();
            assertThat(scalar(url, user, pass, "SELECT COUNT(*) FROM \"" + schema + "\".\""
                    + dst + "\"")).isEqualTo("6");
            assertThat(scalar(url, user, pass, "SELECT name FROM \"" + schema + "\".\""
                    + dst + "\" WHERE id = 3")).isEqualTo("old3");
            assertThat(scalar(url, user, pass, "SELECT name FROM \"" + schema + "\".\""
                    + dst + "\" WHERE id = 99")).isEqualTo("keep");
            assertThat(scalar(url, user, pass, "SELECT is_called FROM \"" + schema
                    + "\".\"jync_fb_fault_seq\"")).isEqualTo("t");
            FullLoadPathStats.Decision decision = FullLoadPathStats.snapshot(project.getId())
                    .get(src.toUpperCase());
            assertThat(decision).isNotNull();
            assertThat(decision.path()).isEqualTo(FullLoadPathStats.Path.SAME_INSTANCE_SERVER);
        } finally {
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                dropTriggerAndTables(st, schema, src, dst, fn);
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_PG_FALLBACK_IT_URL", matches = ".+")
    void connectionDropMidLoadRetriesOnFreshConnections() throws Exception {
        String url = System.getenv("JYNC_PG_FALLBACK_IT_URL");
        String user = System.getenv("JYNC_PG_FALLBACK_IT_USER");
        if (user == null || user.isBlank()) {
            user = "jync_app";
        }
        String pass = System.getenv("JYNC_PG_FALLBACK_IT_PASSWORD");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_PG_FALLBACK_IT_PASSWORD is required");
        String schema = System.getenv("JYNC_PG_FALLBACK_IT_SCHEMA");
        if (schema == null || schema.isBlank()) {
            schema = "public";
        }
        String src = "jync_drop_src";
        String dst = "jync_drop_dst";
        String fn = "jync_kill_once";
        String seq = "jync_kill_seq";
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            st.execute("DROP TRIGGER IF EXISTS \"" + fn + "\" ON \"" + schema + "\".\"" + dst + "\"");
            st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + dst + "\"");
            st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + src + "\"");
            st.execute("DROP FUNCTION IF EXISTS \"" + schema + "\".\"" + fn + "\"()");
            st.execute("DROP SEQUENCE IF EXISTS \"" + schema + "\".\"" + seq + "\"");
            String ddl = " (id BIGINT PRIMARY KEY, name TEXT, updated_seq BIGINT NOT NULL)";
            st.execute("CREATE TABLE \"" + schema + "\".\"" + src + "\"" + ddl);
            st.execute("CREATE TABLE \"" + schema + "\".\"" + dst + "\"" + ddl);
            st.execute("CREATE INDEX jync_drop_upd ON \"" + schema + "\".\"" + src
                    + "\" (updated_seq)");
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO \""
                    + schema + "\".\"" + src + "\" VALUES (?,?,?)")) {
                for (int i = 1; i <= 5; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "row" + i);
                    ps.setLong(3, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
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
        DatabaseConfig source = savedConfig("drop-src", url, schema, user, pass,
                ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("drop-dst", url, schema, user, pass,
                ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src));
        config.setTableNameMapping(Map.of(src, dst));
        config.setCursorColumns(Map.of(src, "updated_seq"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("pg-disconnect-retry-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        project = projects.save(project);
        try {
            SyncResult result = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(result.isSuccess()).as("%s", result.getErrors()).isTrue();
            assertThat(scalar(url, user, pass, "SELECT COUNT(*) FROM \"" + schema + "\".\""
                    + dst + "\"")).isEqualTo("5");
            assertThat(scalar(url, user, pass, "SELECT is_called FROM \"" + schema
                    + "\".\"" + seq + "\"")).isEqualTo("t");
        } finally {
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                st.execute("DROP TRIGGER IF EXISTS \"" + fn + "\" ON \"" + schema + "\".\"" + dst + "\"");
                st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + dst + "\"");
                st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + src + "\"");
                st.execute("DROP FUNCTION IF EXISTS \"" + schema + "\".\"" + fn + "\"()");
                st.execute("DROP SEQUENCE IF EXISTS \"" + schema + "\".\"" + seq + "\"");
            }
        }
    }

    private static void dropTriggerAndTables(Statement st, String schema, String src,
                                             String dst, String fn) throws Exception {
        st.execute("DROP TRIGGER IF EXISTS \"" + fn + "\" ON \"" + schema + "\".\"" + dst + "\"");
        st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + dst + "\"");
        st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + src + "\"");
        st.execute("DROP FUNCTION IF EXISTS \"" + schema + "\".\"" + fn + "\"()");
        st.execute("DROP SEQUENCE IF EXISTS \"" + schema + "\".\"jync_fb_fault_seq\"");
    }

    private DatabaseConfig savedConfig(String name, String url, String schema, String user,
                                       String password, ConnectionRole role) {
        DatabaseConfig config = new DatabaseConfig();
        config.setName(name);
        config.setType(DatabaseType.POSTGRESQL);
        config.setRole(role);
        config.setCustomUrl(url);
        config.setSchemaName(schema);
        config.setUsername(user);
        config.setPassword(crypto.encrypt(password));
        return configs.save(config);
    }

    private static String scalar(String url, String user, String pass, String sql)
            throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }
}
