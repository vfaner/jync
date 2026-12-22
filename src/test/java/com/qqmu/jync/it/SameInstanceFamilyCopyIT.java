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
import java.util.UUID;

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
import com.qqmu.jync.service.sync.FullLoadPathStats;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Real-database acceptance for same-instance server-side full loads outside PostgreSQL:
 * Oracle, DM, Yashan, MySQL 5.7/8/MariaDB, SQL Server INSERT/MERGE ... OUTPUT, and a
 * PostgreSQL-family non-PG preset. Each test is opt-in through its environment variables.
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:familysrvcopyit;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.same-instance-chunk-max-rows=2", "sync.full-load-parallelism=2",
        "sync.bulk-merge-min-rows=0"
})
class SameInstanceFamilyCopyIT {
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
    @EnabledIfEnvironmentVariable(named = "JYNC_ORACLE_IT_URL", matches = ".+")
    void oracleSameInstanceStagedCopy() throws Exception {
        String url = System.getenv("JYNC_ORACLE_IT_URL");
        String user = env("JYNC_ORACLE_IT_USER", "SYSTEM");
        String pass = env("JYNC_ORACLE_IT_PASSWORD", "");
        String schema = env("JYNC_ORACLE_IT_SCHEMA", user.toUpperCase());
        runBasic("oracle", DatabaseType.ORACLE, url, url, schema, schema, user, pass, user, pass,
                "JYNC_FAM_SRC", "JYNC_FAM_DST",
                " (ID NUMBER(10) PRIMARY KEY, NAME VARCHAR2(50), CREATED_AT TIMESTAMP)");
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_DM_IT_URL", matches = ".+")
    void dmSameInstanceStagedCopy() throws Exception {
        String url = System.getenv("JYNC_DM_IT_URL");
        String user = env("JYNC_DM_IT_USER", "SYSDBA");
        String pass = env("JYNC_DM_IT_PASSWORD", "");
        String schema = env("JYNC_DM_IT_SCHEMA", user);
        runBasic("dm", DatabaseType.DM, url, url, schema, schema, user, pass, user, pass,
                "JYNC_FAM_SRC", "JYNC_FAM_DST",
                " (ID NUMBER(10) PRIMARY KEY, NAME VARCHAR2(50), CREATED_AT TIMESTAMP)");
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_DM_IT_URL", matches = ".+")
    void dmEmptyTargetUsesReturningDirect() throws Exception {
        String url = System.getenv("JYNC_DM_IT_URL");
        String user = env("JYNC_DM_IT_USER", "SYSDBA");
        String pass = env("JYNC_DM_IT_PASSWORD", "");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_DM_IT_PASSWORD is required");
        String schema = env("JYNC_DM_IT_SCHEMA", user);
        String src = "JYNC_DM_EMPTY_SRC", dst = "JYNC_DM_EMPTY_DST";
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            dropQuietly(st, DatabaseType.DM, schema, src);
            dropQuietly(st, DatabaseType.DM, schema, dst);
            String ddl = " (ID NUMBER(10) PRIMARY KEY, NAME VARCHAR2(50), CREATED_AT TIMESTAMP)";
            st.execute("CREATE TABLE " + q(DatabaseType.DM, schema, src) + ddl);
            st.execute("CREATE TABLE " + q(DatabaseType.DM, schema, dst) + ddl);
            insertRows(c, DatabaseType.DM, schema, src, "dm-empty");
        }
        Project p = savedProject("dm-empty", DatabaseType.DM, url, url, schema, schema,
                user, pass, user, pass, src, dst);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        try {
            SyncResult r = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(r.isSuccess()).as("errors: %s", r.getErrors()).isTrue();
            assertThat(scalar(url, user, pass, "SELECT COUNT(*) FROM "
                    + q(DatabaseType.DM, schema, dst))).isEqualTo("5");
            assertThat(scalar(url, user, pass, "SELECT NAME FROM "
                    + q(DatabaseType.DM, schema, dst) + " WHERE ID = 3")).isEqualTo("dm-empty-3");
            assertThat(LogCapture.messagesAt(Level.INFO, logs))
                    .anyMatch(m -> m.contains("uses same-instance server-side INSERT ... SELECT ... RETURNING directly"));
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
    @EnabledIfEnvironmentVariable(named = "JYNC_ORACLE_IT_URL", matches = ".+")
    void oracleEmptyTargetUsesDirectInsert() throws Exception {
        String url = System.getenv("JYNC_ORACLE_IT_URL");
        String user = env("JYNC_ORACLE_IT_USER", "SYSTEM");
        String pass = env("JYNC_ORACLE_IT_PASSWORD", "");
        String schema = env("JYNC_ORACLE_IT_SCHEMA", user.toUpperCase());
        runEmptyDirect("oracle-empty", DatabaseType.ORACLE, url, url, schema, schema,
                user, pass, user, pass, "JYNC_OE_SRC", "JYNC_OE_DST",
                " (ID NUMBER(10) PRIMARY KEY, NAME VARCHAR2(50), CREATED_AT TIMESTAMP)");
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_MYSQL8_IT_URL", matches = ".+")
    void mysqlEmptyTargetUsesDirectInsert() throws Exception {
        String url = System.getenv("JYNC_MYSQL8_IT_URL");
        String user = env("JYNC_MYSQL_IT_USER", "root");
        String pass = env("JYNC_MYSQL_IT_PASSWORD", "");
        String schema = env("JYNC_MYSQL_IT_SCHEMA", "test");
        runEmptyDirect("mysql-empty", DatabaseType.MYSQL, url, url, schema, schema,
                user, pass, user, pass, "jync_oe_src", "jync_oe_dst",
                " (ID BIGINT PRIMARY KEY, NAME VARCHAR(50), CREATED_AT DATETIME DEFAULT CURRENT_TIMESTAMP)");
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_YASHAN_IT_URL", matches = ".+")
    void yashanEmptyTargetUsesDirectInsert() throws Exception {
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
        runEmptyDirect("yashan-empty", DatabaseType.YASHANDB, url, targetUrl, schema,
                targetSchema, user, pass, targetUser, targetPass, "JYNC_OE_SRC", "JYNC_OE_DST",
                " (ID NUMBER(10) PRIMARY KEY, NAME VARCHAR2(50), CREATED_AT TIMESTAMP)");
    }

    private void runEmptyDirect(String tag, DatabaseType type, String srcUrl, String dstUrl,
                                String srcSchema, String dstSchema, String srcUser,
                                String srcPass, String dstUser, String dstPass, String srcTable,
                                String dstTable, String ddl) throws Exception {
        assumeTrue(srcUser != null && srcPass != null && dstUser != null && dstPass != null,
                "source/target credentials are required");
        try (Connection sc = DriverManager.getConnection(srcUrl, srcUser, srcPass);
             Connection tc = DriverManager.getConnection(dstUrl, dstUser, dstPass);
             Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
            dropQuietly(sst, type, srcSchema, srcTable);
            dropQuietly(tst, type, dstSchema, dstTable);
            sst.execute("CREATE TABLE " + q(type, srcSchema, srcTable) + ddl);
            tst.execute("CREATE TABLE " + q(type, dstSchema, dstTable) + ddl);
            insertRows(sc, type, srcSchema, srcTable, tag);
        }
        Project p = savedProject(tag, type, srcUrl, dstUrl, srcSchema, dstSchema,
                srcUser, srcPass, dstUser, dstPass, srcTable, dstTable);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        try {
            SyncResult r = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(r.isSuccess()).as("errors: %s", r.getErrors()).isTrue();
            FullLoadPathStats.Decision decision = FullLoadPathStats
                    .snapshot(p.getId()).get(srcTable.toUpperCase());
            assertThat(decision).as("path decision for %s", tag).isNotNull();
            assertThat(decision.path()).isEqualTo(FullLoadPathStats.Path.SAME_INSTANCE_SERVER);
            assertThat(scalar(dstUrl, dstUser, dstPass, "SELECT COUNT(*) FROM "
                    + q(type, dstSchema, dstTable))).isEqualTo("5");
            assertThat(scalar(dstUrl, dstUser, dstPass, "SELECT NAME FROM "
                    + q(type, dstSchema, dstTable) + " WHERE ID = 3")).isEqualTo(tag + "-3");
            assertThat(LogCapture.messagesAt(Level.INFO, logs))
                    .anyMatch(m -> m.contains("empty-target direct INSERT"));
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
            try (Connection sc = DriverManager.getConnection(srcUrl, srcUser, srcPass);
                 Connection tc = DriverManager.getConnection(dstUrl, dstUser, dstPass);
                 Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
                dropQuietly(sst, type, srcSchema, srcTable);
                dropQuietly(tst, type, dstSchema, dstTable);
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_YASHAN_IT_URL", matches = ".+")
    void yashanSameInstanceStagedCopy() throws Exception {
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
        runBasic("yashan", DatabaseType.YASHANDB, url, targetUrl, schema, targetSchema,
                user, pass, targetUser, targetPass, "JYNC_FAM_SRC", "JYNC_FAM_DST",
                " (ID NUMBER(10) PRIMARY KEY, NAME VARCHAR2(50), CREATED_AT TIMESTAMP)");
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_MYSQL8_IT_URL", matches = ".+")
    void mysql8SameInstanceStagedCopyAndTextUuid() throws Exception {
        String url = System.getenv("JYNC_MYSQL8_IT_URL");
        String user = env("JYNC_MYSQL_IT_USER", "root");
        String pass = env("JYNC_MYSQL_IT_PASSWORD", "");
        String schema = env("JYNC_MYSQL_IT_SCHEMA", "test");
        runBasic("mysql8", DatabaseType.MYSQL, url, url, schema, schema, user, pass, user, pass,
                "jync_fam_src", "jync_fam_dst",
                " (ID BIGINT PRIMARY KEY, NAME VARCHAR(50), CREATED_AT DATETIME DEFAULT CURRENT_TIMESTAMP)");
        runTextUuid("mysql8-uuid", DatabaseType.MYSQL, url, url, schema, schema, user, pass,
                user, pass, "jync_tu_src", "jync_tu_dst");
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_MYSQL57_IT_URL", matches = ".+")
    void mysql57SameInstanceStagedCopyAndTextUuid() throws Exception {
        String url = System.getenv("JYNC_MYSQL57_IT_URL");
        String user = env("JYNC_MYSQL_IT_USER", "root");
        String pass = env("JYNC_MYSQL_IT_PASSWORD", "");
        String schema = env("JYNC_MYSQL_IT_SCHEMA", "test");
        runBasic("mysql57", DatabaseType.MYSQL, url, url, schema, schema, user, pass, user, pass,
                "jync_fam_src57", "jync_fam_dst57",
                " (ID BIGINT PRIMARY KEY, NAME VARCHAR(50), CREATED_AT DATETIME DEFAULT CURRENT_TIMESTAMP)");
        runTextUuid("mysql57-uuid", DatabaseType.MYSQL, url, url, schema, schema, user, pass,
                user, pass, "jync_tu_src57", "jync_tu_dst57");
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_MARIADB_IT_URL", matches = ".+")
    void mariadbSameInstanceStagedCopyAndTextUuid() throws Exception {
        String url = System.getenv("JYNC_MARIADB_IT_URL");
        String user = env("JYNC_MARIADB_IT_USER", "root");
        String pass = env("JYNC_MARIADB_IT_PASSWORD", "");
        String schema = env("JYNC_MARIADB_IT_SCHEMA", "test");
        runBasic("mariadb", DatabaseType.MARIADB, url, url, schema, schema, user, pass,
                user, pass, "jync_fam_srcma", "jync_fam_dstma",
                " (ID BIGINT PRIMARY KEY, NAME VARCHAR(50), CREATED_AT DATETIME DEFAULT CURRENT_TIMESTAMP)");
        runTextUuid("mariadb-uuid", DatabaseType.MARIADB, url, url, schema, schema, user, pass,
                user, pass, "jync_tu_srcma", "jync_tu_dstma");
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_SQLSERVER_IT_URL", matches = ".+")
    void sqlServerSameInstanceOutputAndIdentity() throws Exception {
        String url = System.getenv("JYNC_SQLSERVER_IT_URL");
        String user = env("JYNC_SQLSERVER_IT_USER", "sa");
        String pass = env("JYNC_SQLSERVER_IT_PASSWORD", "");
        String schema = env("JYNC_SQLSERVER_IT_SCHEMA", "dbo");
        runBasic("sqlserver", DatabaseType.SQLSERVER, url, url, schema, schema, user, pass,
                user, pass, "JYNC_FAM_SRC", "JYNC_FAM_DST",
                " (ID BIGINT PRIMARY KEY, NAME NVARCHAR(50), CREATED_AT DATETIME2)");
        runTextUuid("sqlserver-uuid", DatabaseType.SQLSERVER, url, url, schema, schema, user,
                pass, user, pass, "JYNC_TU_SRC", "JYNC_TU_DST");
        String srcTable = "JYNC_ID_SRC";
        String dstTable = "JYNC_ID_DST";
        try (Connection sc = DriverManager.getConnection(url, user, pass);
             Statement st = sc.createStatement()) {
            dropQuietly(st, DatabaseType.SQLSERVER, schema, srcTable);
            dropQuietly(st, DatabaseType.SQLSERVER, schema, dstTable);
            st.execute("CREATE TABLE " + q(DatabaseType.SQLSERVER, schema, srcTable)
                    + " (ID BIGINT PRIMARY KEY, NAME NVARCHAR(50), CREATED_AT DATETIME2)");
            st.execute("CREATE TABLE " + q(DatabaseType.SQLSERVER, schema, dstTable)
                    + " (ID BIGINT IDENTITY(1,1) PRIMARY KEY, NAME NVARCHAR(50),"
                    + " CREATED_AT DATETIME2)");
            insertRows(sc, DatabaseType.SQLSERVER, schema, srcTable, "sqlserver-id");
        }
        Project p = savedProject("sqlserver-identity", DatabaseType.SQLSERVER, url, url,
                schema, schema, user, pass, user, pass, srcTable, dstTable);
        try {
            SyncResult r = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(r.isSuccess()).as("%s", r.getErrors()).isTrue();
            FullLoadPathStats.Decision decision = FullLoadPathStats
                    .snapshot(p.getId()).get(srcTable.toUpperCase());
            assertThat(decision).isNotNull();
            assertThat(decision.path()).isEqualTo(FullLoadPathStats.Path.SAME_INSTANCE_SERVER);
            assertThat(scalar(url, user, pass, "SELECT COUNT(*) FROM "
                    + q(DatabaseType.SQLSERVER, schema, dstTable))).isEqualTo("5");
        } finally {
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                dropQuietly(st, DatabaseType.SQLSERVER, schema, srcTable);
                dropQuietly(st, DatabaseType.SQLSERVER, schema, dstTable);
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_PG_OTHER_IT_URL", matches = ".+")
    void postgresFamilyOtherProductSameInstanceStagedCopy() throws Exception {
        String url = System.getenv("JYNC_PG_OTHER_IT_URL");
        String user = env("JYNC_PG_OTHER_IT_USER", "postgres");
        String pass = env("JYNC_PG_OTHER_IT_PASSWORD", "");
        String schema = env("JYNC_PG_OTHER_IT_SCHEMA", "public");
        DatabaseType type = DatabaseType.valueOf(env("JYNC_PG_OTHER_IT_TYPE", "RASESQL"));
        runBasic("pg-other", type, url, url, schema, schema, user, pass, user, pass,
                "jync_other_src", "jync_other_dst",
                " (id BIGINT PRIMARY KEY, name TEXT, created_at TIMESTAMP)");
    }

    private void runBasic(String tag, DatabaseType type, String srcUrl, String dstUrl,
                          String srcSchema, String dstSchema, String srcUser, String srcPass,
                          String dstUser, String dstPass, String srcTable, String dstTable,
                          String ddl) throws Exception {
        assumeTrue(srcUser != null && srcPass != null && dstUser != null && dstPass != null,
                "source/target credentials are required");
        try (Connection sc = DriverManager.getConnection(srcUrl, srcUser, srcPass);
             Connection tc = DriverManager.getConnection(dstUrl, dstUser, dstPass);
             Statement sst = sc.createStatement();
             Statement tst = tc.createStatement()) {
            dropQuietly(sst, type, srcSchema, srcTable);
            dropQuietly(tst, type, dstSchema, dstTable);
            sst.execute("CREATE TABLE " + q(type, srcSchema, srcTable) + ddl);
            tst.execute("CREATE TABLE " + q(type, dstSchema, dstTable) + ddl);
            insertRows(sc, type, srcSchema, srcTable, tag);
            try (PreparedStatement ps = tc.prepareStatement("INSERT INTO "
                    + q(type, dstSchema, dstTable) + " (ID, NAME, CREATED_AT) VALUES (?, ?, ?)")) {
                ps.setLong(1, 99L);
                ps.setString(2, "keep-me");
                ps.setTimestamp(3, Timestamp.valueOf("2025-01-01 00:00:00"));
                ps.executeUpdate();
            }
        }
        Project p = savedProject(tag, type, srcUrl, dstUrl, srcSchema, dstSchema,
                srcUser, srcPass, dstUser, dstPass, srcTable, dstTable);
        try {
            SyncResult r = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(r.isSuccess()).as("errors: %s", r.getErrors()).isTrue();
            FullLoadPathStats.Decision decision = FullLoadPathStats
                    .snapshot(p.getId()).get(srcTable.toUpperCase());
            assertThat(decision).as("path decision for %s", tag).isNotNull();
            assertThat(decision.path()).isEqualTo(FullLoadPathStats.Path.SAME_INSTANCE_SERVER);
            assertThat(decision.reason()).isNull();
            assertThat(scalar(dstUrl, dstUser, dstPass, "SELECT COUNT(*) FROM "
                    + q(type, dstSchema, dstTable))).isEqualTo("6");
            assertThat(scalar(dstUrl, dstUser, dstPass, "SELECT NAME FROM "
                    + q(type, dstSchema, dstTable) + " WHERE ID = 3")).isEqualTo(tag + "-3");
        } finally {
            try (Connection sc = DriverManager.getConnection(srcUrl, srcUser, srcPass);
                 Connection tc = DriverManager.getConnection(dstUrl, dstUser, dstPass);
                 Statement sst = sc.createStatement();
                 Statement tst = tc.createStatement()) {
                dropQuietly(sst, type, srcSchema, srcTable);
                dropQuietly(tst, type, dstSchema, dstTable);
            }
        }
    }

    private void runTextUuid(String tag, DatabaseType type, String srcUrl, String dstUrl,
                             String srcSchema, String dstSchema, String srcUser, String srcPass,
                             String dstUser, String dstPass, String srcTable, String dstTable)
            throws Exception {
        String ddl = type == DatabaseType.SQLSERVER
                ? " (ID VARCHAR(36) PRIMARY KEY, NAME NVARCHAR(50), CREATED_AT DATETIME2)"
                : " (ID VARCHAR(36) PRIMARY KEY, NAME VARCHAR(50), CREATED_AT DATETIME DEFAULT CURRENT_TIMESTAMP)";
        String[] ids = new String[5];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = UUID.randomUUID().toString();
        }
        String keep = UUID.randomUUID().toString();
        try (Connection sc = DriverManager.getConnection(srcUrl, srcUser, srcPass);
             Connection tc = DriverManager.getConnection(dstUrl, dstUser, dstPass);
             Statement sst = sc.createStatement();
             Statement tst = tc.createStatement()) {
            dropQuietly(sst, type, srcSchema, srcTable);
            dropQuietly(tst, type, dstSchema, dstTable);
            sst.execute("CREATE TABLE " + q(type, srcSchema, srcTable) + ddl);
            tst.execute("CREATE TABLE " + q(type, dstSchema, dstTable) + ddl);
            try (PreparedStatement ps = sc.prepareStatement("INSERT INTO "
                    + q(type, srcSchema, srcTable) + " (ID, NAME, CREATED_AT) VALUES (?, ?, ?)")) {
                for (int i = 0; i < ids.length; i++) {
                    ps.setString(1, ids[i]);
                    ps.setString(2, tag + "-" + i);
                    ps.setTimestamp(3, Timestamp.valueOf("2026-01-01 00:00:0" + (i + 1)));
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            try (PreparedStatement ps = tc.prepareStatement("INSERT INTO "
                    + q(type, dstSchema, dstTable) + " (ID, NAME, CREATED_AT) VALUES (?, ?, ?)")) {
                ps.setString(1, keep);
                ps.setString(2, "keep-me");
                ps.setTimestamp(3, Timestamp.valueOf("2025-01-01 00:00:00"));
                ps.executeUpdate();
            }
        }
        Project p = savedProject(tag, type, srcUrl, dstUrl, srcSchema, dstSchema,
                srcUser, srcPass, dstUser, dstPass, srcTable, dstTable);
        try {
            SyncResult r = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(r.isSuccess()).as("errors: %s", r.getErrors()).isTrue();
            FullLoadPathStats.Decision decision = FullLoadPathStats
                    .snapshot(p.getId()).get(srcTable.toUpperCase());
            assertThat(decision).isNotNull();
            assertThat(decision.path()).isEqualTo(FullLoadPathStats.Path.SAME_INSTANCE_SERVER);
            assertThat(decision.reason()).isNull();
            assertThat(scalar(dstUrl, dstUser, dstPass, "SELECT COUNT(*) FROM "
                    + q(type, dstSchema, dstTable))).isEqualTo("6");
            assertThat(scalar(dstUrl, dstUser, dstPass, "SELECT NAME FROM "
                    + q(type, dstSchema, dstTable) + " WHERE ID = '" + ids[2] + "'"))
                    .isEqualTo(tag + "-2");
        } finally {
            try (Connection sc = DriverManager.getConnection(srcUrl, srcUser, srcPass);
                 Connection tc = DriverManager.getConnection(dstUrl, dstUser, dstPass);
                 Statement sst = sc.createStatement();
                 Statement tst = tc.createStatement()) {
                dropQuietly(sst, type, srcSchema, srcTable);
                dropQuietly(tst, type, dstSchema, dstTable);
            }
        }
    }

    private Project savedProject(String name, DatabaseType type, String srcUrl, String dstUrl,
                                 String srcSchema, String dstSchema, String srcUser,
                                 String srcPass, String dstUser, String dstPass,
                                 String srcTable, String dstTable) {
        DatabaseConfig source = savedConfig(name + "-src", type, srcUrl, srcSchema, srcUser,
                srcPass, ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig(name + "-dst", type, dstUrl, dstSchema, dstUser,
                dstPass, ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(srcTable));
        if (!srcTable.equals(dstTable)) {
            config.setTableNameMapping(Map.of(srcTable, dstTable));
        }
        config.setCursorColumns(Map.of(srcTable, "ID"));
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

    private static void insertRows(Connection conn, DatabaseType type, String schema,
                                   String table, String tag) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + q(type, schema, table)
                + " (ID, NAME, CREATED_AT) VALUES (?, ?, ?)")) {
            for (int i = 1; i <= 5; i++) {
                ps.setLong(1, i);
                ps.setString(2, tag + "-" + i);
                ps.setTimestamp(3, Timestamp.valueOf("2026-01-01 00:00:0" + i));
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private static String scalar(String url, String user, String pass, String sql)
            throws Exception {
        try (Connection conn = DriverManager.getConnection(url, user, pass);
             Statement st = conn.createStatement();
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
        if (type == DatabaseType.SQLSERVER) {
            return "[" + schema + "].[" + table + "]";
        }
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
