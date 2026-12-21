package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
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
 * Cross-server incremental staging bulk acceptance for PostgreSQL and MySQL-family targets.
 * Threshold is 1 row so a real window exercises staging + native bulk + set-based merge;
 * a follow-up no-change cycle verifies the replay guard reports zero changes.
 *
 * <pre>
 * JYNC_PG_INC_SRC_URL=... JYNC_PG_INC_DST_URL=... JYNC_PG_INC_USER=... JYNC_PG_INC_PASSWORD=...
 * JYNC_MYSQL_INC_SRC_URL=... JYNC_MYSQL_INC_DST_URL=... JYNC_MYSQL_INC_USER=... JYNC_MYSQL_INC_PASSWORD=...
 * JYNC_ORACLE_IT_* / JYNC_SQLSERVER_IT_* / JYNC_DM_IT_* / JYNC_YASHAN_IT_*
 * </pre>
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:incbulkit;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.bulk-merge-min-rows=0", "sync.incremental-bulk-min-rows=1",
        "sync.incremental-pg-copy-min-rows=0",
        "sync.same-instance-server-baseline=false",
        "sync.incremental-bulk-target-types=POSTGRESQL,KINGBASE,MYSQL,MARIADB,SQLSERVER,ORACLE,DM,YASHANDB"
})
class IncrementalBulkStagingIT {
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
    void postgresCrossServerIncrementalStagingAndGuard() throws Exception {
        String srcUrl = System.getenv("JYNC_PG_INC_SRC_URL");
        String dstUrl = env("JYNC_PG_INC_DST_URL", srcUrl);
        String user = env("JYNC_PG_INC_USER", "jync_app");
        String pass = env("JYNC_PG_INC_PASSWORD", "");
        String schema = env("JYNC_PG_INC_SCHEMA", "public");
        String table = "jync_inc_pg";
        try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
             Connection tc = DriverManager.getConnection(dstUrl, user, pass);
             Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
            dropQuietly(sst, DatabaseType.POSTGRESQL, schema, table);
            dropQuietly(tst, DatabaseType.POSTGRESQL, schema, table);
            sst.execute("CREATE TABLE " + q(DatabaseType.POSTGRESQL, schema, table)
                    + " (id BIGINT PRIMARY KEY, name TEXT, updated_at TIMESTAMP)");
            tst.execute("CREATE TABLE " + q(DatabaseType.POSTGRESQL, schema, table)
                    + " (id BIGINT PRIMARY KEY, name TEXT, updated_at TIMESTAMP)");
            sst.execute("CREATE INDEX jync_inc_pg_upd ON "
                    + q(DatabaseType.POSTGRESQL, schema, table) + " (updated_at)");
            sst.execute("INSERT INTO " + q(DatabaseType.POSTGRESQL, schema, table)
                    + " VALUES (1,'old1','2025-01-01 00:00:00'),"
                    + "(2,'old2','2025-01-01 00:00:01')");
        }
        Project p = savedProject("pg-inc", DatabaseType.POSTGRESQL, srcUrl, dstUrl, schema,
                user, pass, table);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        try {
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 PreparedStatement ps = sc.prepareStatement("INSERT INTO "
                         + q(DatabaseType.POSTGRESQL, schema, table) + " VALUES (?,?,?)")) {
                for (int i = 3; i <= 7; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "new" + i);
                    ps.setTimestamp(3, Timestamp.valueOf("2026-12-21 23:00:00"));
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            SyncResult second = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
            assertThat(scalar(dstUrl, user, pass, "SELECT name FROM "
                    + q(DatabaseType.POSTGRESQL, schema, table) + " WHERE id = 5"))
                    .isEqualTo("new5");
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 PreparedStatement ps = sc.prepareStatement("UPDATE "
                         + q(DatabaseType.POSTGRESQL, schema, table)
                         + " SET name = ? WHERE id = ?")) {
                for (int i = 3; i <= 7; i++) {
                    ps.setString(1, "rev" + i);
                    ps.setLong(2, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            SyncResult third = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(third.isSuccess()).as("%s", third.getErrors()).isTrue();
            assertThat(third.totalRows()).isEqualTo(5);
            assertThat(scalar(dstUrl, user, pass, "SELECT name FROM "
                    + q(DatabaseType.POSTGRESQL, schema, table) + " WHERE id = 5"))
                    .isEqualTo("rev5");
            SyncResult fourth = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(fourth.isSuccess()).as("%s", fourth.getErrors()).isTrue();
            assertThat(fourth.totalRows()).isZero();
            assertThat(LogCapture.messagesAt(Level.INFO, logs))
                    .anyMatch(m -> m.contains("Incremental window of " + table
                            + " uses staging bulk load"));
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 Connection tc = DriverManager.getConnection(dstUrl, user, pass);
                 Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
                dropQuietly(sst, DatabaseType.POSTGRESQL, schema, table);
                dropQuietly(tst, DatabaseType.POSTGRESQL, schema, table);
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_MYSQL_INC_SRC_URL", matches = ".+")
    void mysqlCrossServerIncrementalStagingAndGuard() throws Exception {
        String srcUrl = System.getenv("JYNC_MYSQL_INC_SRC_URL");
        String dstUrl = env("JYNC_MYSQL_INC_DST_URL", srcUrl);
        String user = env("JYNC_MYSQL_INC_USER", "root");
        String pass = env("JYNC_MYSQL_INC_PASSWORD", "");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_MYSQL_INC_PASSWORD is required");
        String table = "jync_inc_my";
        try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
             Connection tc = DriverManager.getConnection(dstUrl, user, pass);
             Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
            dropQuietly(sst, DatabaseType.MYSQL, "test", table);
            dropQuietly(tst, DatabaseType.MYSQL, "test", table);
            sst.execute("CREATE TABLE `" + table + "` (id BIGINT PRIMARY KEY,"
                    + " name VARCHAR(50), updated_at DATETIME)");
            tst.execute("CREATE TABLE `" + table + "` (id BIGINT PRIMARY KEY,"
                    + " name VARCHAR(50), updated_at DATETIME)");
            sst.execute("CREATE INDEX jync_inc_my_upd ON `" + table + "` (updated_at)");
            sst.execute("INSERT INTO `" + table + "` VALUES (1,'old1','2025-01-01 00:00:00'),"
                    + "(2,'old2','2025-01-01 00:00:01')");
        }
        Project p = savedProject("my-inc", DatabaseType.MYSQL, srcUrl, dstUrl, "test",
                user, pass, table);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        try {
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 PreparedStatement ps = sc.prepareStatement("INSERT INTO `" + table
                         + "` VALUES (?,?,?)")) {
                for (int i = 3; i <= 7; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "new" + i);
                    ps.setTimestamp(3, Timestamp.valueOf("2026-12-21 23:00:00"));
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            SyncResult second = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
            assertThat(scalar(dstUrl, user, pass, "SELECT name FROM `" + table
                    + "` WHERE id = 5")).isEqualTo("new5");
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 PreparedStatement ps = sc.prepareStatement("UPDATE `" + table
                         + "` SET name = ? WHERE id = ?")) {
                for (int i = 3; i <= 7; i++) {
                    ps.setString(1, "rev" + i);
                    ps.setLong(2, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            SyncResult third = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(third.isSuccess()).as("%s", third.getErrors()).isTrue();
            assertThat(third.totalRows()).isEqualTo(5);
            assertThat(scalar(dstUrl, user, pass, "SELECT name FROM `" + table
                    + "` WHERE id = 5")).isEqualTo("rev5");
            SyncResult fourth = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(fourth.isSuccess()).as("%s", fourth.getErrors()).isTrue();
            assertThat(fourth.totalRows()).isZero();
            assertThat(LogCapture.messagesAt(Level.INFO, logs))
                    .anyMatch(m -> m.contains("Incremental window of " + table
                            + " uses staging bulk load"));
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 Connection tc = DriverManager.getConnection(dstUrl, user, pass);
                 Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
                dropQuietly(sst, DatabaseType.MYSQL, "test", table);
                dropQuietly(tst, DatabaseType.MYSQL, "test", table);
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_ORACLE_IT_URL", matches = ".+")
    void oracleIncrementalStagingAndGuard() throws Exception {
        String url = System.getenv("JYNC_ORACLE_IT_URL");
        String user = env("JYNC_ORACLE_IT_USER", "SYSTEM");
        String pass = env("JYNC_ORACLE_IT_PASSWORD", "");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_ORACLE_IT_PASSWORD is required");
        String schema = env("JYNC_ORACLE_IT_SCHEMA", user.toUpperCase());
        String src = "JYNC_INC_O_SRC", dst = "JYNC_INC_O_DST";
        String ddl = " (ID NUMBER(10) PRIMARY KEY, NAME VARCHAR2(50), UPDATED_AT TIMESTAMP)";
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            dropQuietly(st, DatabaseType.ORACLE, schema, src);
            dropQuietly(st, DatabaseType.ORACLE, schema, dst);
            st.execute("CREATE TABLE " + q(DatabaseType.ORACLE, schema, src) + ddl);
            st.execute("CREATE TABLE " + q(DatabaseType.ORACLE, schema, dst) + ddl);
            st.execute("CREATE INDEX JYNC_INC_O_UPD ON " + q(DatabaseType.ORACLE, schema, src)
                    + " (UPDATED_AT)");
            insertTwoRows(c, DatabaseType.ORACLE, schema, src, "old");
        }
        Project p = savedMappedProject("oracle-inc", DatabaseType.ORACLE, url, url, schema,
                user, pass, src, dst);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        try {
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 PreparedStatement ps = c.prepareStatement("INSERT INTO "
                         + q(DatabaseType.ORACLE, schema, src) + " VALUES (?,?,?)")) {
                insertFiveNew(ps);
            }
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();
            assertThat(scalar(url, user, pass, "SELECT NAME FROM "
                    + q(DatabaseType.ORACLE, schema, dst) + " WHERE ID = 5")).isEqualTo("new5");
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 PreparedStatement ps = c.prepareStatement("UPDATE "
                         + q(DatabaseType.ORACLE, schema, src) + " SET NAME = ? WHERE ID = ?")) {
                updateFiveNames(ps);
            }
            SyncResult third = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(third.isSuccess()).as("%s", third.getErrors()).isTrue();
            assertThat(third.totalRows()).isEqualTo(5);
            assertThat(scalar(url, user, pass, "SELECT NAME FROM "
                    + q(DatabaseType.ORACLE, schema, dst) + " WHERE ID = 5")).isEqualTo("rev5");
            SyncResult fourth = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(fourth.isSuccess()).as("%s", fourth.getErrors()).isTrue();
            assertThat(fourth.totalRows()).isZero();
            assertThat(LogCapture.messagesAt(Level.INFO, logs))
                    .anyMatch(m -> m.contains("Incremental window of " + src
                            + " uses staging bulk load"));
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                dropQuietly(st, DatabaseType.ORACLE, schema, src);
                dropQuietly(st, DatabaseType.ORACLE, schema, dst);
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_SQLSERVER_IT_URL", matches = ".+")
    void sqlServerIncrementalStagingAndGuard() throws Exception {
        String url = System.getenv("JYNC_SQLSERVER_IT_URL");
        String user = env("JYNC_SQLSERVER_IT_USER", "sa");
        String pass = env("JYNC_SQLSERVER_IT_PASSWORD", "");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_SQLSERVER_IT_PASSWORD is required");
        String schema = env("JYNC_SQLSERVER_IT_SCHEMA", "dbo");
        String src = "JYNC_INC_S_SRC", dst = "JYNC_INC_S_DST";
        String ddl = " (ID BIGINT PRIMARY KEY, NAME NVARCHAR(50), UPDATED_AT DATETIME2)";
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            dropQuietly(st, DatabaseType.SQLSERVER, schema, src);
            dropQuietly(st, DatabaseType.SQLSERVER, schema, dst);
            st.execute("CREATE TABLE " + q(DatabaseType.SQLSERVER, schema, src) + ddl);
            st.execute("CREATE TABLE " + q(DatabaseType.SQLSERVER, schema, dst) + ddl);
            st.execute("CREATE INDEX JYNC_INC_S_UPD ON "
                    + q(DatabaseType.SQLSERVER, schema, src) + " (UPDATED_AT)");
            insertTwoRows(c, DatabaseType.SQLSERVER, schema, src, "old");
        }
        Project p = savedMappedProject("sqlserver-inc", DatabaseType.SQLSERVER, url, url,
                schema, user, pass, src, dst);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        try {
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 PreparedStatement ps = c.prepareStatement("INSERT INTO "
                         + q(DatabaseType.SQLSERVER, schema, src) + " VALUES (?,?,?)")) {
                insertFiveNew(ps);
            }
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();
            assertThat(scalar(url, user, pass, "SELECT NAME FROM "
                    + q(DatabaseType.SQLSERVER, schema, dst) + " WHERE ID = 5"))
                    .isEqualTo("new5");
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 PreparedStatement ps = c.prepareStatement("UPDATE "
                         + q(DatabaseType.SQLSERVER, schema, src) + " SET NAME = ? WHERE ID = ?")) {
                updateFiveNames(ps);
            }
            SyncResult third = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(third.isSuccess()).as("%s", third.getErrors()).isTrue();
            assertThat(third.totalRows()).isEqualTo(5);
            assertThat(scalar(url, user, pass, "SELECT NAME FROM "
                    + q(DatabaseType.SQLSERVER, schema, dst) + " WHERE ID = 5"))
                    .isEqualTo("rev5");
            SyncResult fourth = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(fourth.isSuccess()).as("%s", fourth.getErrors()).isTrue();
            assertThat(fourth.totalRows()).isZero();
            assertThat(LogCapture.messagesAt(Level.INFO, logs))
                    .anyMatch(m -> m.contains("Incremental window of " + src
                            + " uses staging bulk load"));
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                dropQuietly(st, DatabaseType.SQLSERVER, schema, src);
                dropQuietly(st, DatabaseType.SQLSERVER, schema, dst);
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_DM_IT_URL", matches = ".+")
    void dmIncrementalStagingAndGuard() throws Exception {
        String url = System.getenv("JYNC_DM_IT_URL");
        String user = env("JYNC_DM_IT_USER", "SYSDBA");
        String pass = env("JYNC_DM_IT_PASSWORD", "");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_DM_IT_PASSWORD is required");
        String schema = env("JYNC_DM_IT_SCHEMA", user);
        String src = "JYNC_INC_D_SRC", dst = "JYNC_INC_D_DST";
        String ddl = " (ID NUMBER(10) PRIMARY KEY, NAME VARCHAR2(50), UPDATED_AT TIMESTAMP)";
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            dropQuietly(st, DatabaseType.DM, schema, src);
            dropQuietly(st, DatabaseType.DM, schema, dst);
            st.execute("CREATE TABLE " + q(DatabaseType.DM, schema, src) + ddl);
            st.execute("CREATE TABLE " + q(DatabaseType.DM, schema, dst) + ddl);
            st.execute("CREATE INDEX JYNC_INC_D_UPD ON " + q(DatabaseType.DM, schema, src)
                    + " (UPDATED_AT)");
            insertTwoRows(c, DatabaseType.DM, schema, src, "old");
        }
        Project p = savedMappedProject("dm-inc", DatabaseType.DM, url, url, schema, user, pass,
                src, dst);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        try {
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 PreparedStatement ps = c.prepareStatement("INSERT INTO "
                         + q(DatabaseType.DM, schema, src) + " VALUES (?,?,?)")) {
                insertFiveNew(ps);
            }
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();
            assertThat(scalar(url, user, pass, "SELECT NAME FROM "
                    + q(DatabaseType.DM, schema, dst) + " WHERE ID = 5")).isEqualTo("new5");
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 PreparedStatement ps = c.prepareStatement("UPDATE "
                         + q(DatabaseType.DM, schema, src) + " SET NAME = ? WHERE ID = ?")) {
                updateFiveNames(ps);
            }
            SyncResult third = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(third.isSuccess()).as("%s", third.getErrors()).isTrue();
            assertThat(third.totalRows()).isEqualTo(5);
            assertThat(scalar(url, user, pass, "SELECT NAME FROM "
                    + q(DatabaseType.DM, schema, dst) + " WHERE ID = 5")).isEqualTo("rev5");
            SyncResult fourth = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(fourth.isSuccess()).as("%s", fourth.getErrors()).isTrue();
            assertThat(fourth.totalRows()).isZero();
            assertThat(LogCapture.messagesAt(Level.INFO, logs))
                    .anyMatch(m -> m.contains("Incremental window of " + src
                            + " uses staging bulk load"));
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                dropQuietly(st, DatabaseType.DM, schema, src);
                dropQuietly(st, DatabaseType.DM, schema, dst);
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_YASHAN_IT_URL", matches = ".+")
    void yashanIncrementalStaging() throws Exception {
        String url = System.getenv("JYNC_YASHAN_IT_URL");
        String user = System.getenv("JYNC_YASHAN_IT_USER");
        String pass = System.getenv("JYNC_YASHAN_IT_PASSWORD");
        String schema = System.getenv("JYNC_YASHAN_IT_SCHEMA");
        String targetSchema = System.getenv("JYNC_YASHAN_IT_TARGET_SCHEMA");
        assumeTrue(user != null && pass != null && schema != null
                && targetSchema != null && !targetSchema.isBlank(),
                "Yashan credentials and both schemas are required");
        String targetUrl = env("JYNC_YASHAN_IT_TARGET_URL", url);
        String targetUser = env("JYNC_YASHAN_IT_TARGET_USER", user);
        String targetPass = env("JYNC_YASHAN_IT_TARGET_PASSWORD", pass);
        String src = "JYNC_INC_Y_SRC", dst = "JYNC_INC_Y_DST";
        String ddl = " (ID NUMBER(10) PRIMARY KEY, NAME VARCHAR2(50), UPDATED_SEQ NUMBER(10))";
        try (Connection sc = DriverManager.getConnection(url, user, pass);
             Connection tc = DriverManager.getConnection(targetUrl, targetUser, targetPass);
             Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
            dropQuietly(sst, DatabaseType.YASHANDB, schema, src);
            dropQuietly(tst, DatabaseType.YASHANDB, targetSchema, dst);
            sst.execute("CREATE TABLE " + q(DatabaseType.YASHANDB, schema, src) + ddl);
            tst.execute("CREATE TABLE " + q(DatabaseType.YASHANDB, targetSchema, dst) + ddl);
            sst.execute("CREATE INDEX JYNC_INC_Y_UPD ON "
                    + q(DatabaseType.YASHANDB, schema, src) + " (UPDATED_SEQ)");
            try (PreparedStatement ps = sc.prepareStatement("INSERT INTO "
                    + q(DatabaseType.YASHANDB, schema, src) + " VALUES (?,?,?)")) {
                for (int i = 1; i <= 2; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "old" + i);
                    ps.setLong(3, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
        }
        Project p = savedMappedProject("yashan-inc", DatabaseType.YASHANDB, url, targetUrl,
                schema, user, pass, targetSchema, targetUser, targetPass, src, dst, "UPDATED_SEQ");
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        try {
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();
            try (Connection sc = DriverManager.getConnection(url, user, pass);
                 PreparedStatement ps = sc.prepareStatement("INSERT INTO "
                         + q(DatabaseType.YASHANDB, schema, src) + " VALUES (?,?,?)")) {
                for (int i = 3; i <= 7; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "new" + i);
                    ps.setLong(3, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();
            assertThat(scalar(targetUrl, targetUser, targetPass, "SELECT NAME FROM "
                    + q(DatabaseType.YASHANDB, targetSchema, dst) + " WHERE ID = 5"))
                    .isEqualTo("new5");
            try (Connection sc = DriverManager.getConnection(url, user, pass);
                 PreparedStatement ps = sc.prepareStatement("UPDATE "
                         + q(DatabaseType.YASHANDB, schema, src)
                         + " SET NAME = ?, UPDATED_SEQ = ? WHERE ID = ?")) {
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
            assertThat(scalar(targetUrl, targetUser, targetPass, "SELECT NAME FROM "
                    + q(DatabaseType.YASHANDB, targetSchema, dst) + " WHERE ID = 5"))
                    .isEqualTo("rev5");
            assertThat(LogCapture.messagesAt(Level.INFO, logs))
                    .anyMatch(m -> m.contains("Incremental window of " + src
                            + " uses staging bulk load"));
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
            try (Connection sc = DriverManager.getConnection(url, user, pass);
                 Connection tc = DriverManager.getConnection(targetUrl, targetUser, targetPass);
                 Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
                dropQuietly(sst, DatabaseType.YASHANDB, schema, src);
                dropQuietly(tst, DatabaseType.YASHANDB, targetSchema, dst);
            }
        }
    }

    private static void insertTwoRows(Connection c, DatabaseType type, String schema,
                                      String table, String tag) throws Exception {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + q(type, schema, table)
                + " VALUES (?,?,?)")) {
            ps.setLong(1, 1);
            ps.setString(2, tag + "1");
            ps.setTimestamp(3, Timestamp.valueOf("2025-01-01 00:00:00"));
            ps.executeUpdate();
            ps.setLong(1, 2);
            ps.setString(2, tag + "2");
            ps.setTimestamp(3, Timestamp.valueOf("2025-01-01 00:00:01"));
            ps.executeUpdate();
        }
    }

    private static void insertFiveNew(PreparedStatement ps) throws Exception {
        for (int i = 3; i <= 7; i++) {
            ps.setLong(1, i);
            ps.setString(2, "new" + i);
            ps.setTimestamp(3, Timestamp.valueOf("2026-12-21 23:00:00"));
            ps.addBatch();
        }
        ps.executeBatch();
    }

    private static void updateFiveNames(PreparedStatement ps) throws Exception {
        for (int i = 3; i <= 7; i++) {
            ps.setString(1, "rev" + i);
            ps.setLong(2, i);
            ps.addBatch();
        }
        ps.executeBatch();
    }

    private Project savedMappedProject(String name, DatabaseType type, String srcUrl,
                                       String dstUrl, String schema, String user, String pass,
                                       String srcTable, String dstTable) {
        return savedMappedProject(name, type, srcUrl, dstUrl, schema, user, pass, schema,
                user, pass, srcTable, dstTable, "UPDATED_AT");
    }

    private Project savedMappedProject(String name, DatabaseType type, String srcUrl,
                                       String dstUrl, String srcSchema, String srcUser,
                                       String srcPass, String dstSchema, String dstUser,
                                       String dstPass, String srcTable, String dstTable,
                                       String cursorColumn) {
        DatabaseConfig source = savedConfig(name + "-src", type, srcUrl, srcSchema, srcUser,
                srcPass, ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig(name + "-dst", type, dstUrl, dstSchema, dstUser,
                dstPass, ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(srcTable));
        config.setTableNameMapping(Map.of(srcTable, dstTable));
        config.setCursorColumns(Map.of(srcTable, cursorColumn));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName(name);
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        return projects.save(project);
    }

    private Project savedProject(String name, DatabaseType type, String srcUrl, String dstUrl,
                                 String schema, String user, String pass, String table) {
        DatabaseConfig source = savedConfig(name + "-src", type, srcUrl, schema, user,
                pass, ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig(name + "-dst", type, dstUrl, schema, user,
                pass, ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(table));
        config.setCursorColumns(Map.of(table, "UPDATED_AT"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName(name);
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        return projects.save(project);
    }

    private DatabaseConfig savedConfig(String name, DatabaseType type, String url, String schema,
                                       String user, String password, ConnectionRole role) {
        DatabaseConfig config = new DatabaseConfig();
        config.setName(name);
        config.setType(type);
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

    private static void dropQuietly(Statement st, DatabaseType type, String schema,
                                    String table) {
        try {
            st.execute("DROP TABLE " + q(type, schema, table));
        } catch (Exception ignored) {
            // best-effort cleanup
        }
    }

    private static String q(DatabaseType type, String schema, String table) {
        if (type.getFamily() == DatabaseType.DialectFamily.MYSQL) {
            return "`" + table + "`";
        }
        return "\"" + schema + "\".\"" + table + "\"";
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
