package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SystemSetting;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.SystemSettingRepository;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.settings.SystemSettingService;
import com.qqmu.jync.service.settings.SystemTuningService;
import com.qqmu.jync.service.sync.IncrementalPathStats;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Real-database runtime-tuning regression: a MySQL 8 metadata store and PostgreSQL 16 source
 * target run the sync engine, the 26-parameter runtime tuning service changes the live
 * behavior without a restart (serial COPY → parallel COPY), persists the override, converges
 * an external write via refresh(), and clears overrides through resetAll().
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest
@TestPropertySource(properties = {
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.bulk-merge-min-rows=0", "sync.incremental-bulk-min-rows=0",
        "sync.incremental-pg-copy-min-rows=1", "sync.incremental-parallel-min-rows=0",
        "sync.full-load-parallelism=2",
        "sync.same-instance-server-baseline=false"
})
class HotTuningParallelIncrementalIT {
    static {
        System.clearProperty("socksProxyHost");
        System.clearProperty("socksProxyPort");
    }

    @Container
    private static final MySQLContainer<?> MYSQL =
            new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
                    .withDatabaseName("jync_hot_meta")
                    .withUsername("jync")
                    .withPassword("jync");

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("jync_hot")
                    .withUsername("jync")
                    .withPassword("jync");

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.driver-class-name", MYSQL::getDriverClassName);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
    }

    @Autowired private ProjectRepository projects;
    @Autowired private DatabaseConfigRepository configs;
    @Autowired private SyncContextFactory factory;
    @Autowired private SyncEngine engine;
    @Autowired private CryptoUtil crypto;
    @Autowired private SystemTuningService tuning;
    @Autowired private SyncProperties properties;
    @Autowired private SystemSettingRepository settingsRepo;
    @Autowired private SystemSettingService settings;

    @Test
    void runtimeTuningTakesEffectWithoutRestartOnRealDatabases() throws Exception {
        // Build a clean URL: Testcontainers' getJdbcUrl appends loggerLevel=OFF, which the
        // connection safety gate refuses for stored Jync connections.
        String url = "jdbc:postgresql://" + POSTGRES.getHost() + ":"
                + POSTGRES.getMappedPort(5432) + "/" + POSTGRES.getDatabaseName();
        String user = POSTGRES.getUsername();
        String pass = POSTGRES.getPassword();
        String src = "jync_hot_par_src", dst = "jync_hot_par_dst";
        String ddl = " (id BIGINT PRIMARY KEY, name TEXT, payload TEXT, updated_seq BIGINT)";
        tuning.resetAll(AccessGuard.system());
        assertThat(tuning.items()).hasSize(26);
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            st.execute("CREATE TABLE " + src + ddl);
            st.execute("CREATE TABLE " + dst + ddl);
            st.execute("CREATE INDEX jync_hot_par_upd ON " + src + " (updated_seq)");
        }
        insert(url, user, pass, src, 1, 2);
        DatabaseConfig source = savedConfig("hot-par-src", url, user, pass,
                ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("hot-par-dst", url, user, pass,
                ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src));
        config.setTableNameMapping(Map.of(src, dst));
        config.setCursorColumns(Map.of(src, "UPDATED_SEQ"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project p = new Project();
        p.setName("hot-tuning-parallel-it");
        p.setSourceDbId(source.getId());
        p.setTargetDbId(target.getId());
        p.setSyncConfig(factory.serializeConfig(config));
        p.setEnabled(false);
        p = projects.save(p);

        assertThat(engine.runCycle(factory.build(p, "hot-lock", null)).isSuccess()).isTrue();
        insert(url, user, pass, src, 3, 7);
        SyncResult second = engine.runCycle(factory.build(p, "hot-lock", null));
        assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
        assertThat(IncrementalPathStats.snapshot(p.getId())
                .get(src.toUpperCase()).path().name()).isNotEqualTo("PARALLEL_COPY");

        // Hot apply through the same service the /system-config/tuning endpoint calls.
        tuning.apply(Map.of("sync.incremental-parallel-min-rows", "1",
                "sync.etl.batch-parallelism", "3"), List.of(), AccessGuard.system());
        assertThat(properties.getIncrementalParallelMinRows()).isEqualTo(1);
        assertThat(properties.getEtl().getBatchParallelism()).isEqualTo(3);
        List<SystemSetting> rows = settingsRepo.findAll();
        assertThat(rows).anySatisfy(row -> {
            assertThat(row.getKey()).isEqualTo("sync.incremental-parallel-min-rows");
            assertThat(row.getValue()).isEqualTo("1");
        });
        assertThat(rows).anySatisfy(row -> {
            assertThat(row.getKey()).isEqualTo("sync.etl.batch-parallelism");
            assertThat(row.getValue()).isEqualTo("3");
        });

        insert(url, user, pass, src, 8, 12);
        SyncResult third = engine.runCycle(factory.build(p, "hot-lock", null));
        assertThat(third.isSuccess()).as("%s", third.getErrors()).isTrue();
        assertThat(IncrementalPathStats.snapshot(p.getId())
                .get(src.toUpperCase()).path().name()).isEqualTo("PARALLEL_COPY");
        assertThat(scalar(url, user, pass, "SELECT COUNT(*) FROM " + dst)).isEqualTo("12");

        // Another node writes a setting row; refresh converges the live state.
        settings.putValue("sync.etl.batch-parallelism", "4");
        tuning.refresh();
        assertThat(properties.getEtl().getBatchParallelism()).isEqualTo(4);
        tuning.resetAll(AccessGuard.system());
        assertThat(properties.getEtl().getBatchParallelism()).isEqualTo(1);
        assertThat(properties.getIncrementalParallelMinRows()).isZero();
        assertThat(settingsRepo.findById("sync.etl.batch-parallelism")).isEmpty();
    }

    private static void insert(String url, String user, String pass, String table,
                               int from, int to) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             PreparedStatement ps = c.prepareStatement(
                     "INSERT INTO " + table + " VALUES (?,?,?,?)")) {
            for (int i = from; i <= to; i++) {
                ps.setLong(1, i);
                ps.setString(2, "n" + i);
                ps.setString(3, "payload-" + i);
                ps.setLong(4, i);
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private DatabaseConfig savedConfig(String name, String url, String user,
                                       String pass, ConnectionRole role) {
        DatabaseConfig config = new DatabaseConfig();
        config.setName(name);
        config.setType(DatabaseType.POSTGRESQL);
        config.setRole(role);
        config.setCustomUrl(url);
        config.setSchemaName("public");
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
}
