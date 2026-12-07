package com.qqmu.jync.it;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.auth.AccessGuard;

/**
 * 轮询模式 + 「自动补齐新增可空列」+ 结构同步关闭：源端加列后不需要数据变更，
 * 下一次同步周期（形状复核 TTL 到期）就应补上目标列；随后的行要把新列的值带过去。
 */
class PgPollingAutoAddColumnIT extends PgCdcHarnessIT {

    private static final String TARGET_SCHEMA = "tgt";

    @Autowired private ProjectService projectService;

    @BeforeEach
    void shortenShapeReverify() {
        System.setProperty("jync.sync.shape-reverify-ms", "1000");
    }

    @AfterEach
    void restoreShapeReverify() {
        System.clearProperty("jync.sync.shape-reverify-ms");
    }

    @Override
    protected Connection targetJdbc() throws java.sql.SQLException {
        return sourceJdbc();
    }

    @Override
    protected com.qqmu.jync.model.DatabaseConfig targetConfig() {
        org.testcontainers.containers.GenericContainer<?> pg = createContainer();
        com.qqmu.jync.model.DatabaseConfig config = new com.qqmu.jync.model.DatabaseConfig();
        config.setName("poll-it-pg-tgt-schema");
        config.setType(com.qqmu.jync.model.DatabaseType.POSTGRESQL);
        config.setRole(com.qqmu.jync.model.ConnectionRole.TARGET);
        config.setHost(pg.getHost());
        config.setPort(pg.getMappedPort(PG_PORT));
        config.setDatabaseName(DB_NAME);
        config.setSchemaName(TARGET_SCHEMA);
        config.setUsername(DB_USER);
        config.setPassword(cryptoUtil.encrypt(DB_PASSWORD));
        return databaseConfigRepository.save(config);
    }

    @Test
    void pollingAddsANewNullableColumnWithoutStructureSyncOrDataChanges() throws Exception {
        try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + TARGET_SCHEMA + ".poll_t");
            st.execute("DROP TABLE IF EXISTS public.poll_t");
            st.execute("CREATE SCHEMA IF NOT EXISTS " + TARGET_SCHEMA);
            st.execute("CREATE TABLE public.poll_t (id BIGINT PRIMARY KEY, v VARCHAR(32))");
            st.execute("INSERT INTO public.poll_t VALUES (1, 'seed')");
        }
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.POLLING);
        config.setSyncStructure(false);
        config.setCdcAutoAddColumns(true);
        config.getTables().add("poll_t");
        Project project = newProject("pg-poll-auto-add", config);
        try {
            projectService.syncNow(project.getId(), AccessGuard.system());

            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("ALTER TABLE public.poll_t ADD COLUMN note VARCHAR(32)");
            }
            waitFor("polling re-verify added the column", 60_000, () -> {
                projectService.syncNow(project.getId(), AccessGuard.system());
                return targetHasColumn("note");
            });

            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("INSERT INTO public.poll_t VALUES (2, 'row', 'carried')");
            }
            waitFor("new column values arrive", 60_000, () -> {
                projectService.syncNow(project.getId(), AccessGuard.system());
                try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement();
                     ResultSet rs = st.executeQuery("SELECT note FROM " + TARGET_SCHEMA
                             + ".poll_t WHERE id = 2")) {
                    return rs.next() && "carried".equals(rs.getString(1));
                } catch (Exception e) {
                    return false;
                }
            });
        } finally {
            disableProject(project);
        }
    }

    private boolean targetHasColumn(String column) {
        try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM information_schema.columns"
                     + " WHERE table_schema = '" + TARGET_SCHEMA
                     + "' AND table_name = 'poll_t' AND column_name = '" + column + "'")) {
            return rs.next() && rs.getLong(1) > 0;
        } catch (Exception e) {
            return false;
        }
    }
}
