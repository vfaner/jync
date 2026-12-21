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
import com.qqmu.jync.service.sync.IncrementalPathStats;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/** Env-gated Vastbase G100 COPY passthrough acceptance test. */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:vastbasecopyit;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.bulk-merge-min-rows=0", "sync.incremental-pg-copy-min-rows=1",
        "sync.incremental-bulk-min-rows=0", "sync.same-instance-server-baseline=false"
})
class VastbaseCopyIT {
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
    @EnabledIfEnvironmentVariable(named = "JYNC_VASTBASE_IT_URL", matches = ".+")
    void vastbaseFullLoadAndIncrementalCopy() throws Exception {
        String url = System.getenv("JYNC_VASTBASE_IT_URL");
        String user = env("JYNC_VASTBASE_IT_USER", "jync_app");
        String pass = env("JYNC_VASTBASE_IT_PASSWORD", "");
        assumeTrue(pass != null && !pass.isBlank(),
                "JYNC_VASTBASE_IT_PASSWORD is required");
        String schema = env("JYNC_VASTBASE_IT_SCHEMA", "public");
        String src = "vb_copy_src", dst = "vb_copy_dst";
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            dropQuietly(st, schema, src);
            dropQuietly(st, schema, dst);
            String ddl = " (id BIGINT PRIMARY KEY, name TEXT, note TEXT,"
                    + " updated_seq BIGINT NOT NULL)";
            st.execute("CREATE TABLE " + q(schema, src) + ddl);
            st.execute("CREATE TABLE " + q(schema, dst) + ddl);
            st.execute("CREATE INDEX vb_copy_upd ON " + q(schema, src) + " (updated_seq)");
            st.execute("ANALYZE " + q(schema, src));
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + q(schema, src)
                    + " VALUES (?,?,?,?)")) {
                for (int i = 1; i <= 2; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "old" + i);
                    ps.setString(3, i == 2 ? "" : null);
                    ps.setLong(4, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + q(schema, dst)
                    + " VALUES (?,?,?,?)")) {
                ps.setLong(1, 99);
                ps.setString(2, "keep");
                ps.setNull(3, java.sql.Types.VARCHAR);
                ps.setLong(4, 99);
                ps.executeUpdate();
            }
        }
        String sourceEmpty = scalar(url, user, pass, "SELECT note FROM " + q(schema, src)
                + " WHERE id = 2");
        Project p = savedProject(url, user, pass, schema, src, dst);
        try {
            SyncResult first = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(first.isSuccess()).as("%s", first.getErrors()).isTrue();
            assertThat(scalar(url, user, pass, "SELECT COUNT(*) FROM " + q(schema, dst)))
                    .isEqualTo("3");
            assertThat(scalar(url, user, pass, "SELECT note FROM " + q(schema, dst)
                    + " WHERE id = 2")).isEqualTo(sourceEmpty);
            assertThat(FullLoadPathStats.snapshot(p.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(FullLoadPathStats.Path.COPY_PASSTHROUGH);

            try (Connection c = DriverManager.getConnection(url, user, pass);
                 PreparedStatement ps = c.prepareStatement("INSERT INTO " + q(schema, src)
                         + " VALUES (?,?,?,?)")) {
                for (int i = 3; i <= 7; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "new" + i);
                    ps.setString(3, i == 5 ? "" : "x".repeat(256));
                    ps.setLong(4, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            String sourceIncrementalEmpty = scalar(url, user, pass, "SELECT note FROM "
                    + q(schema, src) + " WHERE id = 5");
            SyncResult second = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
            assertThat(scalar(url, user, pass, "SELECT COUNT(*) FROM " + q(schema, dst)))
                    .isEqualTo("8");
            assertThat(scalar(url, user, pass, "SELECT name FROM " + q(schema, dst)
                    + " WHERE id = 5")).isEqualTo("new5");
            assertThat(scalar(url, user, pass, "SELECT note FROM " + q(schema, dst)
                    + " WHERE id = 5")).isEqualTo(sourceIncrementalEmpty);
            assertThat(IncrementalPathStats.snapshot(p.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(IncrementalPathStats.Path.COPY_PASSTHROUGH);
        } finally {
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                try { dropQuietly(st, schema, src); } catch (Exception ignored) { }
                try { dropQuietly(st, schema, dst); } catch (Exception ignored) { }
            }
        }
    }

    private Project savedProject(String url, String user, String pass, String schema,
                                 String src, String dst) {
        DatabaseConfig source = savedConfig("vb-src", url, schema, user, pass,
                ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("vb-dst", url, schema, user, pass,
                ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src));
        config.setTableNameMapping(Map.of(src, dst));
        config.setCursorColumns(Map.of(src, "updated_seq"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("vb-copy-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        return projects.save(project);
    }

    private DatabaseConfig savedConfig(String name, String url, String schema, String user,
                                       String pass, ConnectionRole role) {
        DatabaseConfig config = new DatabaseConfig();
        config.setName(name);
        config.setType(DatabaseType.VASTBASE);
        config.setRole(role);
        config.setCustomUrl(url);
        config.setSchemaName(schema);
        config.setUsername(user);
        config.setPassword(crypto.encrypt(pass));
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

    private static void dropQuietly(Statement st, String schema, String table) {
        try {
            st.execute("DROP TABLE " + q(schema, table));
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static String q(String schema, String table) {
        return "\"" + schema + "\".\"" + table + "\"";
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
