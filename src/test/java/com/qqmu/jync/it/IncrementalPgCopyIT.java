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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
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
import com.qqmu.jync.service.cdc.LogCapture;
import com.qqmu.jync.service.sync.DataSyncService;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Cross-server PostgreSQL incremental COPY OUT -> COPY IN staging passthrough acceptance.
 * Env: JYNC_PG_INC_SRC_URL/JYNC_PG_INC_DST_URL (dst defaults to src),
 * JYNC_PG_INC_USER/JYNC_PG_INC_PASSWORD/JYNC_PG_INC_SCHEMA.
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:pgcopyinc;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.bulk-merge-min-rows=0", "sync.incremental-pg-copy-min-rows=1",
        "sync.incremental-bulk-min-rows=0"
})
class IncrementalPgCopyIT {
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
    @EnabledIfEnvironmentVariable(named = "JYNC_PG_INC_SRC_URL", matches = ".+")
    void pgCrossServerIncrementalCopyPassthrough() throws Exception {
        String srcUrl = System.getenv("JYNC_PG_INC_SRC_URL");
        String dstUrl = env("JYNC_PG_INC_DST_URL", srcUrl);
        String user = env("JYNC_PG_INC_USER", "jync_app");
        String pass = env("JYNC_PG_INC_PASSWORD", "");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_PG_INC_PASSWORD is required");
        String schema = env("JYNC_PG_INC_SCHEMA", "public");
        String src = "jync_pgc_src", dst = "jync_pgc_dst";
        String ddl = " (id BIGINT PRIMARY KEY, name TEXT, payload TEXT, updated_seq BIGINT)";
        try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
             Connection tc = DriverManager.getConnection(dstUrl, user, pass);
             Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
            dropQuietly(sst, DatabaseType.POSTGRESQL, schema, src);
            dropQuietly(tst, DatabaseType.POSTGRESQL, schema, dst);
            sst.execute("CREATE TABLE " + q(DatabaseType.POSTGRESQL, schema, src) + ddl);
            tst.execute("CREATE TABLE " + q(DatabaseType.POSTGRESQL, schema, dst) + ddl);
            sst.execute("CREATE INDEX jync_pgc_upd ON "
                    + q(DatabaseType.POSTGRESQL, schema, src) + " (updated_seq)");
            try (PreparedStatement ps = sc.prepareStatement("INSERT INTO "
                    + q(DatabaseType.POSTGRESQL, schema, src) + " VALUES (?,?,?,?)")) {
                for (int i = 1; i <= 2; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "old" + i);
                    ps.setString(3, "x".repeat(1024));
                    ps.setLong(4, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
        }
        Project p = savedProject(srcUrl, dstUrl, schema, user, pass, src, dst);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        try {
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 PreparedStatement ps = sc.prepareStatement("INSERT INTO "
                         + q(DatabaseType.POSTGRESQL, schema, src) + " VALUES (?,?,?,?)")) {
                for (int i = 3; i <= 7; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "new" + i);
                    ps.setString(3, "x".repeat(1024));
                    ps.setLong(4, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            SyncResult second = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
            assertThat(scalar(dstUrl, user, pass, "SELECT COUNT(*) FROM "
                    + q(DatabaseType.POSTGRESQL, schema, dst))).isEqualTo("7");
            assertThat(scalar(dstUrl, user, pass, "SELECT name FROM "
                    + q(DatabaseType.POSTGRESQL, schema, dst) + " WHERE id = 5"))
                    .isEqualTo("new5");
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 PreparedStatement ps = sc.prepareStatement("UPDATE "
                         + q(DatabaseType.POSTGRESQL, schema, src)
                         + " SET name = ?, updated_seq = ? WHERE id = ?")) {
                for (int i = 3; i <= 7; i++) {
                    ps.setString(1, "rev" + i);
                    ps.setLong(2, i + 5);
                    ps.setLong(3, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            SyncResult third = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(third.isSuccess()).as("%s", third.getErrors()).isTrue();
            assertThat(third.totalRows()).isEqualTo(5);
            assertThat(scalar(dstUrl, user, pass, "SELECT name FROM "
                    + q(DatabaseType.POSTGRESQL, schema, dst) + " WHERE id = 5"))
                    .isEqualTo("rev5");
            assertThat(LogCapture.messagesAt(Level.INFO, logs))
                    .anyMatch(m -> m.contains("Incremental window of " + src
                            + " uses COPY OUT -> COPY IN passthrough directly"));
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 Connection tc = DriverManager.getConnection(dstUrl, user, pass);
                 Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
                dropQuietly(sst, DatabaseType.POSTGRESQL, schema, src);
                dropQuietly(tst, DatabaseType.POSTGRESQL, schema, dst);
            }
        }
    }

    private Project savedProject(String srcUrl, String dstUrl, String schema, String user,
                                 String pass, String srcTable, String dstTable) {
        DatabaseConfig source = savedConfig("pgc-src", srcUrl, schema, user, pass,
                ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("pgc-dst", dstUrl, schema, user, pass,
                ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(srcTable));
        config.setTableNameMapping(Map.of(srcTable, dstTable));
        config.setCursorColumns(Map.of(srcTable, "UPDATED_SEQ"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("pg-copy-inc");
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
        config.setType(DatabaseType.POSTGRESQL);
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

    private static void dropQuietly(Statement st, DatabaseType type, String schema,
                                    String table) {
        try {
            st.execute("DROP TABLE " + q(type, schema, table));
        } catch (Exception ignored) {
            // best-effort cleanup
        }
    }

    private static String q(DatabaseType type, String schema, String table) {
        return "\"" + schema + "\".\"" + table + "\"";
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
