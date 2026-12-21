package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.Map;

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

@SpringBootTest
@EnabledIfEnvironmentVariable(named = "JYNC_KINGBASE_IT_URL", matches = ".+")
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:kingbasecopyit;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false",
        "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0",
        "sync.chunk-size=1",
        "sync.same-instance-server-baseline=false",
        "sync.full-load-parallelism=2"
})
class KingbaseCopyPassthroughIT {

    private static final String TABLE = "KB_COPY";
    private static final String SOURCE_SCHEMA = "jync_copy_src";
    private static final String TARGET_SCHEMA = "jync_copy_tgt";

    @Autowired private ProjectRepository projectRepository;
    @Autowired private DatabaseConfigRepository databaseConfigRepository;
    @Autowired private SyncContextFactory contextFactory;
    @Autowired private SyncEngine syncEngine;
    @Autowired private CryptoUtil cryptoUtil;

    @Test
    void chunkedSameProductLoadStreamsCopyDirectlyWithQuotedKeysAndTimestampCursor() throws Exception {
        String url = System.getenv("JYNC_KINGBASE_IT_URL");
        String user = System.getenv("JYNC_KINGBASE_IT_USER");
        String password = System.getenv("JYNC_KINGBASE_IT_PASSWORD");
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement()) {
            st.execute("DROP SCHEMA IF EXISTS " + SOURCE_SCHEMA + " CASCADE");
            st.execute("DROP SCHEMA IF EXISTS " + TARGET_SCHEMA + " CASCADE");
            st.execute("CREATE SCHEMA " + SOURCE_SCHEMA);
            st.execute("CREATE SCHEMA " + TARGET_SCHEMA);
            st.execute("CREATE TABLE " + SOURCE_SCHEMA + "." + TABLE + " ("
                    + "ID BIGINT NOT NULL, CODE VARCHAR(64) NOT NULL,"
                    + " NAME TEXT, AMOUNT NUMERIC(12,3), CREATED_AT TIMESTAMP NOT NULL,"
                    + " PAYLOAD BYTEA, PRIMARY KEY (ID, CODE))");
        }
        try (Connection conn = DriverManager.getConnection(url, user, password);
             PreparedStatement ps = conn.prepareStatement("INSERT INTO " + SOURCE_SCHEMA + "."
                     + TABLE + " VALUES (?, ?, ?, ?, ?, ?)")) {
            Object[][] rows = {
                    {1L, "plain", "alpha", new java.math.BigDecimal("1.250"),
                            Timestamp.valueOf("2026-01-01 00:00:01"), "abc".getBytes(StandardCharsets.UTF_8)},
                    {1L, "with,comma", "a,b\"c", new java.math.BigDecimal("2.000"),
                            Timestamp.valueOf("2026-01-01 00:00:02"), null},
                    {2L, "line\nbreak", "", new java.math.BigDecimal("3.500"),
                            Timestamp.valueOf("2026-01-01 00:00:03"), new byte[] {0, 1, 2, (byte) 0xff}},
                    {2L, "中文", "中文值\n第二行", new java.math.BigDecimal("4.750"),
                            Timestamp.valueOf("2026-01-01 00:00:04"), "x".getBytes(StandardCharsets.UTF_8)},
                    {3L, "quote\"x", null, null,
                            Timestamp.valueOf("2026-01-01 00:00:05"), null},
            };
            for (Object[] row : rows) {
                ps.setLong(1, (Long) row[0]);
                ps.setString(2, (String) row[1]);
                ps.setString(3, (String) row[2]);
                ps.setBigDecimal(4, (java.math.BigDecimal) row[3]);
                ps.setTimestamp(5, (Timestamp) row[4]);
                ps.setBytes(6, (byte[]) row[5]);
                ps.addBatch();
            }
            ps.executeBatch();
        }
        Project project = savedProject(url, user, password);
        try {
            SyncResult result = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
            assertThat(result.isSuccess()).as("错误: %s", result.getErrors()).isTrue();
            assertThat(result.getRowsInserted()).isEqualTo(5);
            assertThat(targetCount(url, user, password)).isEqualTo(5);
            Map<String, String> names = targetNames(url, user, password);
            assertThat(names).containsEntry("plain", "alpha")
                    .containsEntry("with,comma", "a,b\"c")
                    .containsEntry("line\nbreak", "")
                    .containsEntry("中文", "中文值\n第二行");
            assertThat(queryString(url, user, password,
                    "SELECT COUNT(*) FROM " + TARGET_SCHEMA + "." + TABLE
                            + " WHERE PAYLOAD IS NOT NULL AND OCTET_LENGTH(PAYLOAD) > 0"))
                    .isEqualTo("3");
            FullLoadPathStats.Decision decision = FullLoadPathStats
                    .snapshot(project.getId()).get(TABLE);
            assertThat(decision).isNotNull();
            assertThat(decision.path()).isEqualTo(FullLoadPathStats.Path.COPY_PASSTHROUGH);
            assertThat(decision.reason())
                    .isEqualTo(FullLoadPathStats.Reason.SERVER_SIDE_DISABLED);
        } finally {
            try (Connection conn = DriverManager.getConnection(url, user, password);
                 Statement st = conn.createStatement()) {
                st.execute("DROP SCHEMA IF EXISTS " + SOURCE_SCHEMA + " CASCADE");
                st.execute("DROP SCHEMA IF EXISTS " + TARGET_SCHEMA + " CASCADE");
            }
        }
    }

    @Test
    void aNonEmptyTargetStagesThroughCopyPassthroughAndMerges() throws Exception {
        String url = System.getenv("JYNC_KINGBASE_IT_URL");
        String user = System.getenv("JYNC_KINGBASE_IT_USER");
        String password = System.getenv("JYNC_KINGBASE_IT_PASSWORD");
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement()) {
            st.execute("DROP SCHEMA IF EXISTS " + SOURCE_SCHEMA + " CASCADE");
            st.execute("DROP SCHEMA IF EXISTS " + TARGET_SCHEMA + " CASCADE");
            st.execute("CREATE SCHEMA " + SOURCE_SCHEMA);
            st.execute("CREATE SCHEMA " + TARGET_SCHEMA);
            String ddl = " (ID BIGINT NOT NULL, CODE VARCHAR(64) NOT NULL,"
                    + " NAME TEXT, AMOUNT NUMERIC(12,3), CREATED_AT TIMESTAMP NOT NULL,"
                    + " PAYLOAD BYTEA, PRIMARY KEY (ID, CODE))";
            st.execute("CREATE TABLE " + SOURCE_SCHEMA + "." + TABLE + ddl);
            st.execute("CREATE TABLE " + TARGET_SCHEMA + "." + TABLE + ddl);
            st.execute("INSERT INTO " + SOURCE_SCHEMA + "." + TABLE + " VALUES"
                    + " (1,'plain','new-name',1.250,'2026-01-01 00:00:01',NULL),"
                    + " (2,'other','inserted',2.500,'2026-01-01 00:00:02',NULL)");
            st.execute("INSERT INTO " + TARGET_SCHEMA + "." + TABLE + " VALUES"
                    + " (1,'plain','old-name',0.000,'2025-01-01 00:00:00',NULL),"
                    + " (99,'keep','keep-me',9.000,'2025-01-01 00:00:00',NULL)");
        }
        Project project = savedProject(url, user, password);
        try {
            SyncResult result = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
            assertThat(result.isSuccess()).as("错误: %s", result.getErrors()).isTrue();
            assertThat(targetCount(url, user, password)).isEqualTo(3);
            Map<String, String> names = targetNames(url, user, password);
            assertThat(names).containsEntry("plain", "new-name")
                    .containsEntry("other", "inserted")
                    .containsEntry("keep", "keep-me");
            assertThat(queryString(url, user, password, "SELECT COUNT(*) FROM information_schema"
                    + ".tables WHERE table_schema = '" + TARGET_SCHEMA
                    + "' AND table_name LIKE 'jy_stg_%'")).isEqualTo("0");
        } finally {
            try (Connection conn = DriverManager.getConnection(url, user, password);
                 Statement st = conn.createStatement()) {
                st.execute("DROP SCHEMA IF EXISTS " + SOURCE_SCHEMA + " CASCADE");
                st.execute("DROP SCHEMA IF EXISTS " + TARGET_SCHEMA + " CASCADE");
            }
        }
    }

    private Project savedProject(String url, String user, String password) {
        DatabaseConfig source = savedConfig("kb-copy-src", url, SOURCE_SCHEMA, user, password,
                ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("kb-copy-tgt", url, TARGET_SCHEMA, user, password,
                ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setCursorColumns(Map.of(TABLE, "CREATED_AT"));
        Project project = new Project();
        project.setName("kingbase-copy-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(contextFactory.serializeConfig(config));
        project.setEnabled(false);
        return projectRepository.save(project);
    }

    private DatabaseConfig savedConfig(String name, String url, String schema, String user,
            String password, ConnectionRole role) {
        DatabaseConfig config = new DatabaseConfig();
        config.setName(name);
        config.setType(DatabaseType.KINGBASE);
        config.setRole(role);
        config.setCustomUrl(url);
        config.setSchemaName(schema);
        config.setUsername(user);
        config.setPassword(cryptoUtil.encrypt(password));
        return databaseConfigRepository.save(config);
    }

    private Map<String, String> targetNames(String url, String user, String password)
            throws Exception {
        Map<String, String> rows = new java.util.LinkedHashMap<>();
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT CODE, NAME FROM " + TARGET_SCHEMA + "."
                     + TABLE)) {
            while (rs.next()) {
                rows.put(rs.getString(1), rs.getString(2));
            }
        }
        return rows;
    }

    private long targetCount(String url, String user, String password) throws Exception {
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + TARGET_SCHEMA + "."
                     + TABLE)) {
            return rs.next() ? rs.getLong(1) : -1L;
        }
    }

    private String queryString(String url, String user, String password, String sql)
            throws Exception {
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? String.valueOf(rs.getLong(1)) : null;
        }
    }
}
