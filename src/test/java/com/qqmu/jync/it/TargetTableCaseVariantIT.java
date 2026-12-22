package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.LinkedHashSet;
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
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Real-database check for the Oracle/DM/Yashan/PG target case-variant adoption: an existing
 * quoted lowercase target table must be reused instead of causing a repeated CREATE or a
 * case-variant twin, and the physical spelling must be pinned by SyncContextFactory for all
 * downstream services.
 *
 * <pre>
 * JYNC_CASE_IT_TYPE=ORACLE|DM|YASHANDB|POSTGRESQL \
 * JYNC_CASE_IT_URL=jdbc:... JYNC_CASE_IT_USER=... JYNC_CASE_IT_PASSWORD=... \
 * JYNC_CASE_IT_SCHEMA=... mvn test -Dtest=TargetTableCaseVariantIT
 * </pre>
 */
@SpringBootTest
@EnabledIfEnvironmentVariable(named = "JYNC_CASE_IT_URL", matches = ".+")
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:casevariantit;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false",
        "app.tls.enabled=false",
        "app.update-check.enabled=false",
        "sync.bulk-merge-min-rows=0"
})
class TargetTableCaseVariantIT {

    private static final String SOURCE = "case_src_t";
    private static final String CONFIGURED_TARGET = "CASE_DST_T";
    private static final String PHYSICAL_TARGET = "case_dst_t";

    static {
        // macOS mirrors the system proxy into JVM sockets; some DB drivers cannot traverse it.
        System.clearProperty("socksProxyHost");
        System.clearProperty("socksProxyPort");
    }

    @Autowired private ProjectRepository projectRepository;
    @Autowired private DatabaseConfigRepository databaseConfigRepository;
    @Autowired private SyncContextFactory contextFactory;
    @Autowired private SyncEngine syncEngine;
    @Autowired private CryptoUtil cryptoUtil;

    @Test
    void existingQuotedLowercaseTargetIsReusedAcrossCycles() throws Exception {
        String typeName = System.getenv("JYNC_CASE_IT_TYPE");
        String url = System.getenv("JYNC_CASE_IT_URL");
        String user = System.getenv("JYNC_CASE_IT_USER");
        String password = System.getenv("JYNC_CASE_IT_PASSWORD");
        String schema = System.getenv("JYNC_CASE_IT_SCHEMA");
        assumeTrue(typeName != null && !typeName.isBlank()
                        && url != null && !url.isBlank()
                        && user != null && !user.isBlank()
                        && password != null && !password.isBlank()
                        && schema != null && !schema.isBlank(),
                "JYNC_CASE_IT_* environment variables are required");
        DatabaseType type = DatabaseType.valueOf(typeName.trim().toUpperCase());
        boolean oracleFamily = type.getFamily() == DatabaseType.DialectFamily.ORACLE;
        String idType = oracleFamily ? "NUMBER(10)" : "BIGINT";
        String nameType = oracleFamily ? "VARCHAR2(50)" : "VARCHAR(50)";

        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement()) {
            dropQuietly(st, schema, SOURCE);
            dropQuietly(st, schema, CONFIGURED_TARGET);
            dropQuietly(st, schema, PHYSICAL_TARGET);
            String sourceQualified = qualified(schema, SOURCE);
            String targetQualified = qualified(schema, PHYSICAL_TARGET);
            st.execute("CREATE TABLE " + sourceQualified + " (\"ID\" " + idType
                    + " PRIMARY KEY, \"NAME\" " + nameType + ")");
            st.execute("CREATE TABLE " + targetQualified + " (\"ID\" " + idType
                    + " PRIMARY KEY, \"NAME\" " + nameType + ")");
            st.execute("INSERT INTO " + sourceQualified
                    + " (\"ID\", \"NAME\") VALUES (1, 'alice')");
            st.execute("INSERT INTO " + sourceQualified
                    + " (\"ID\", \"NAME\") VALUES (2, 'bob')");
        }

        Project project = savedProject(type, url, schema, user, password);
        try {
            SyncContext firstCtx = contextFactory.build(project, "case-it", null);
            assertThat(firstCtx.getConfig().targetTableName(SOURCE))
                    .as("SyncContextFactory must pin the existing lowercase target spelling")
                    .isEqualTo(PHYSICAL_TARGET);
            SyncResult first = syncEngine.runCycle(firstCtx);
            assertThat(first.isSuccess())
                    .as("first cycle errors: %s", first.getErrors()).isTrue();
            assertThat(first.getRowsInserted()).isEqualTo(2);

            SyncContext secondCtx = contextFactory.build(project, "case-it", null);
            assertThat(secondCtx.getConfig().targetTableName(SOURCE))
                    .isEqualTo(PHYSICAL_TARGET);
            SyncResult second = syncEngine.runCycle(secondCtx);
            assertThat(second.isSuccess())
                    .as("second cycle errors: %s", second.getErrors()).isTrue();
            assertThat(second.getRowsInserted()).isZero();

            try (Connection conn = DriverManager.getConnection(url, user, password);
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT COUNT(*) FROM " + qualified(schema, PHYSICAL_TARGET))) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isEqualTo(2);
            }
            assertThat(caseInsensitiveTargetTableCount(url, user, password, schema, PHYSICAL_TARGET))
                    .as("no case-variant twin table may be created")
                    .isEqualTo(1);
        } finally {
            try (Connection conn = DriverManager.getConnection(url, user, password);
                 Statement st = conn.createStatement()) {
                dropQuietly(st, schema, SOURCE);
                dropQuietly(st, schema, CONFIGURED_TARGET);
                dropQuietly(st, schema, PHYSICAL_TARGET);
            }
        }
    }

    private Project savedProject(DatabaseType type, String url, String schema,
                                 String user, String password) {
        DatabaseConfig source = savedConfig(type, "case-it-src", url, schema, user, password,
                ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig(type, "case-it-tgt", url, schema, user, password,
                ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setTables(new LinkedHashSet<>(Set.of(SOURCE)));
        config.setObjectSelectionExplicit(true);
        config.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.POLLING);
        config.setSyncStructure(true);
        config.setSyncData(true);
        config.setSyncIndexes(false);
        config.setTableNameMapping(new java.util.HashMap<>(Map.of(SOURCE, CONFIGURED_TARGET)));
        Project project = new Project();
        project.setName("case-variant-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(contextFactory.serializeConfig(config));
        project.setEnabled(false);
        return projectRepository.save(project);
    }

    private DatabaseConfig savedConfig(DatabaseType type, String name, String url, String schema,
                                       String user, String password, ConnectionRole role) {
        DatabaseConfig config = new DatabaseConfig();
        config.setName(name);
        config.setType(type);
        config.setRole(role);
        config.setCustomUrl(url);
        config.setSchemaName(schema);
        config.setUsername(user);
        config.setPassword(cryptoUtil.encrypt(password));
        return databaseConfigRepository.save(config);
    }

    private static long caseInsensitiveTargetTableCount(String url, String user, String password,
                                                        String schema, String expectedName)
            throws Exception {
        long count = 0;
        try (Connection conn = DriverManager.getConnection(url, user, password)) {
            DatabaseMetaData md = conn.getMetaData();
            String schemaPattern = schema == null || schema.isBlank() ? null : schema;
            try (ResultSet rs = md.getTables(null, schemaPattern, "%",
                    new String[] {"TABLE"})) {
                while (rs.next()) {
                    String reported = rs.getString("TABLE_NAME");
                    if (reported != null && reported.equalsIgnoreCase(expectedName)) {
                        count++;
                    }
                }
            }
        }
        return count;
    }

    private static String qualified(String schema, String table) {
        return "\"" + schema + "\".\"" + table + "\"";
    }

    private static void dropQuietly(Statement st, String schema, String table) {
        try {
            st.execute("DROP TABLE " + qualified(schema, table));
        } catch (Exception ignored) {
            // First run: the table does not exist yet.
        }
    }
}
