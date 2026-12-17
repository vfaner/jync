package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.service.metadata.OracleMetadataReader;

/**
 * Real DM8 source metadata regressions: quoted lower-case tables/columns/views/procedures
 * keep their comments and definitions, and a sequence+trigger auto-increment column (the
 * emulation Jync creates on DM where native AUTO_INCREMENT is not allowed) is recognised
 * even though DM's ALL_TRIGGERS lacks TRIGGER_TYPE and reports STATUS='Y'.
 *
 * <pre>
 * JYNC_DM_IT_URL=jdbc:dm://host:5236 JYNC_DM_IT_USER=SYSDBA JYNC_DM_IT_PASSWORD=... \
 * [JYNC_DM_IT_SCHEMA=SYSDBA] mvn -q test -Dtest=DmSourceMetadataIT
 * </pre>
 */
@EnabledIfEnvironmentVariable(named = "JYNC_DM_IT_URL", matches = ".+")
class DmSourceMetadataIT {

    private static final String TABLE = "jync_meta_lower_t";
    private static final String VIEW = "jync_meta_lower_v";
    private static final String PROC = "jync_meta_lower_p";
    private static final String TRIG_TABLE = "JYNC_META_TRIG_T";
    private static final String SEQ = "JYNC_META_TRIG_T_ID_SEQ";
    private static final String TRIGGER = "JYNC_META_TRIG_T_ID_TRG";

    @Test
    void readsQuotedLowercaseObjectsAndTriggerBasedIdentity() throws Exception {
        String url = System.getenv("JYNC_DM_IT_URL");
        String user = envOrDefault("JYNC_DM_IT_USER", "SYSDBA");
        String password = System.getenv("JYNC_DM_IT_PASSWORD");
        assumeTrue(password != null && !password.isBlank(), "JYNC_DM_IT_PASSWORD is required");
        String schema = envOrDefault("JYNC_DM_IT_SCHEMA", user);

        try (Connection conn = DriverManager.getConnection(url, user, password)) {
            conn.setAutoCommit(true);
            clean(conn, schema);
            try (Statement st = conn.createStatement()) {
                st.execute("CREATE TABLE " + q(schema, TABLE)
                        + " (\"id\" BIGINT PRIMARY KEY, \"name\" VARCHAR(50))");
                st.execute("COMMENT ON TABLE " + q(schema, TABLE) + " IS 'lower table'");
                st.execute("COMMENT ON COLUMN " + q(schema, TABLE) + ".\"name\" IS 'lower column'");
                st.execute("CREATE VIEW " + q(schema, VIEW) + " AS SELECT \"id\" FROM "
                        + q(schema, TABLE));
                st.execute("CREATE OR REPLACE PROCEDURE " + q(schema, PROC)
                        + " AS BEGIN NULL; END;");
                st.execute("CREATE TABLE " + q(schema, TRIG_TABLE)
                        + " (\"ID\" BIGINT PRIMARY KEY, \"NAME\" VARCHAR(20))");
                st.execute("CREATE SEQUENCE " + q(schema, SEQ)
                        + " START WITH 1 INCREMENT BY 1 NOCACHE");
                st.execute("CREATE OR REPLACE TRIGGER " + q(schema, TRIGGER)
                        + " BEFORE INSERT ON " + q(schema, TRIG_TABLE)
                        + " FOR EACH ROW BEGIN IF :NEW.\"ID\" IS NULL THEN SELECT "
                        + q(schema, SEQ) + ".NEXTVAL INTO :NEW.\"ID\" FROM DUAL; END IF; END;");
            }

            OracleMetadataReader reader = new OracleMetadataReader();
            DatabaseMeta meta = reader.readAll(conn, schema, List.of(TABLE, TRIG_TABLE),
                    List.of(VIEW), List.of(PROC), true, true);

            TableMeta lower = meta.getTables().stream()
                    .filter(t -> TABLE.equals(t.getName())).findFirst().orElseThrow();
            assertThat(lower.getRemarks()).isEqualTo("lower table");
            assertThat(lower.column("name").orElseThrow().getRemarks())
                    .isEqualTo("lower column");
            assertThat(lower.getPrimaryKeys()).containsExactly("id");

            TableMeta trigger = meta.getTables().stream()
                    .filter(t -> TRIG_TABLE.equals(t.getName())).findFirst().orElseThrow();
            assertThat(trigger.column("ID").orElseThrow().isAutoIncrement())
                    .as("sequence+trigger identity must be detected on DM").isTrue();

            ViewMeta view = meta.getViews().stream().findFirst().orElseThrow();
            assertThat(view.getDefinition()).contains(TABLE);

            ProcedureMeta proc = meta.getProcedures().stream().findFirst().orElseThrow();
            assertThat(proc.getDefinition()).contains(PROC);
        } finally {
            try (Connection conn = DriverManager.getConnection(url, user, password)) {
                clean(conn, schema);
            } catch (SQLException ignored) {
                // best-effort cleanup of an opt-in live database
            }
        }
    }

    private static void clean(Connection conn, String schema) {
        try (Statement st = conn.createStatement()) {
            for (String sql : new String[]{
                    "DROP VIEW IF EXISTS " + q(schema, VIEW),
                    "DROP PROCEDURE IF EXISTS " + q(schema, PROC),
                    "DROP TRIGGER IF EXISTS " + q(schema, TRIGGER),
                    "DROP TABLE IF EXISTS " + q(schema, TRIG_TABLE),
                    "DROP TABLE IF EXISTS " + q(schema, TABLE),
                    "DROP SEQUENCE IF EXISTS " + q(schema, SEQ)}) {
                try {
                    st.execute(sql);
                } catch (SQLException ignored) {
                    // absent object on first run
                }
            }
        } catch (SQLException ignored) {
            // connection teardown is best effort
        }
    }

    private static String q(String schema, String name) {
        return (schema == null || schema.isBlank() ? "" : "\"" + schema + "\".")
                + "\"" + name + "\"";
    }

    private static String envOrDefault(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
