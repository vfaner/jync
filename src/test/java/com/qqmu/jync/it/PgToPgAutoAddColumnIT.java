package com.qqmu.jync.it;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.testcontainers.containers.GenericContainer;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcPositionStore;

/**
 * 用户反馈的真库复现：PG → PG 日志 CDC，开启「自动补齐新增可空列」后在源表加列，
 * 目标表应在不重启消费者的情况下自动补列并收到新列的值。
 *
 * <p>Source and target live in the same PostgreSQL container but in different schemas, so
 * the connection pair stays two distinct endpoints while only one container is needed.
 */
class PgToPgAutoAddColumnIT extends PgCdcHarnessIT {

    private static final String TARGET_SCHEMA = "tgt";

    @Autowired private CdcConsumerManager manager;
    @Autowired private CdcPositionStore positionStore;

    @BeforeAll
    static void fastIdleColumnRecheck() {
        System.setProperty("jync.cdc.column-recheck-ms", "1000");
    }

    @AfterAll
    static void restoreIdleColumnRecheck() {
        System.clearProperty("jync.cdc.column-recheck-ms");
    }

    @Override
    protected Connection targetJdbc() throws java.sql.SQLException {
        return sourceJdbc();
    }

    @Override
    protected DatabaseConfig targetConfig() {
        GenericContainer<?> pg = createContainer();
        DatabaseConfig config = new DatabaseConfig();
        config.setName("cdc-it-pg-tgt-schema");
        config.setType(DatabaseType.POSTGRESQL);
        config.setRole(ConnectionRole.TARGET);
        config.setHost(pg.getHost());
        config.setPort(pg.getMappedPort(PG_PORT));
        config.setDatabaseName(DB_NAME);
        config.setSchemaName(TARGET_SCHEMA);
        config.setUsername(DB_USER);
        config.setPassword(cryptoUtil.encrypt(DB_PASSWORD));
        return databaseConfigRepository.save(config);
    }

    private SyncConfig cdcConfigWithAutoAdd(String... tables) {
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.PG_LOGICAL_CDC);
        config.setCdcAutoAddColumns(true);
        for (String t : tables) {
            config.getTables().add(t);
        }
        return config;
    }

    @Test
    void aColumnAddedWhileRunningReachesTheTargetWithoutARestart() throws Exception {
        try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + TARGET_SCHEMA + ".auto_t");
            st.execute("DROP TABLE IF EXISTS public.auto_t");
            st.execute("CREATE SCHEMA IF NOT EXISTS " + TARGET_SCHEMA);
            st.execute("CREATE TABLE public.auto_t (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            st.execute("INSERT INTO public.auto_t VALUES (1, 'seed')");
            st.execute("DROP TABLE IF EXISTS public.idle_t");
            st.execute("CREATE TABLE public.idle_t (id BIGINT PRIMARY KEY, v VARCHAR(32))");
            st.execute("INSERT INTO public.idle_t VALUES (1, 'quiet')");
        }
        Project project = newProject("pg-auto-add", cdcConfigWithAutoAdd("auto_t", "idle_t"));
        manager.ensureStarted(project);
        try {
            waitFor("baseline done", 60_000, () -> positionStore.find(project.getId())
                    .map(position -> Boolean.TRUE.equals(position.isBaselineDone()))
                    .orElse(false));

            // The user's exact sequence: add a nullable column while the consumer runs,
            // then write rows that carry its value.
            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("ALTER TABLE public.auto_t ADD COLUMN region VARCHAR(32)");
                st.execute("INSERT INTO public.auto_t VALUES (2, 'streamed', 'north')");
                st.execute("UPDATE public.auto_t SET region = 'south' WHERE id = 1");
                // idle_t gets a column but NO further writes: only the periodic re-check
                // can bring it to the target.
                st.execute("ALTER TABLE public.idle_t ADD COLUMN note VARCHAR(32)");
            }

            waitFor("target gained the region column", 60_000,
                    () -> targetHasColumn("region"));
            waitFor("idle table gained its column without any write", 60_000,
                    () -> targetHasColumnIn("idle_t", "note"));
            waitFor("new column values arrived", 30_000, () -> {
                try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement();
                     ResultSet rs = st.executeQuery("SELECT id, region FROM "
                             + TARGET_SCHEMA + ".auto_t ORDER BY id")) {
                    if (!rs.next()) {
                        return false;
                    }
                    String first = rs.getString("region");
                    if (!rs.next()) {
                        return false;
                    }
                    return "south".equals(first) && "north".equals(rs.getString("region"));
                } catch (Exception e) {
                    return false;
                }
            });
        } finally {
            manager.ensureStopped(project.getId());
            disableProject(project);
        }
    }

    private boolean targetHasColumn(String column) {
        return targetHasColumnIn("auto_t", column);
    }

    private boolean targetHasColumnIn(String table, String column) {
        try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM information_schema.columns"
                     + " WHERE table_schema = '" + TARGET_SCHEMA
                     + "' AND table_name = '" + table + "' AND column_name = '" + column + "'")) {
            return rs.next() && rs.getLong(1) > 0;
        } catch (Exception e) {
            return false;
        }
    }
}
