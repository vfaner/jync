package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.converter.KingbaseDialect;
import com.qqmu.jync.service.metadata.PostgresMetadataReader;
import com.qqmu.jync.service.sync.SyncContext;

/**
 * Opt-in live verification of pre-cutover sequence alignment on KingbaseES:
 * <pre>
 * JYNC_KINGBASE_IT_URL=jdbc:kingbase8://localhost:54321/test \
 * JYNC_KINGBASE_IT_USER=system JYNC_KINGBASE_IT_PASSWORD=... \
 * mvn -q test -Dtest=KingbaseSequenceAlignmentIT
 * </pre>
 */
@EnabledIfEnvironmentVariable(named = "JYNC_KINGBASE_IT_URL", matches = ".+")
class KingbaseSequenceAlignmentIT {

    private static Connection kingbase() throws SQLException {
        return DriverManager.getConnection(System.getenv("JYNC_KINGBASE_IT_URL"),
                System.getenv("JYNC_KINGBASE_IT_USER"),
                System.getenv("JYNC_KINGBASE_IT_PASSWORD"));
    }

    private static void clean(Connection conn) {
        try (Statement st = conn.createStatement()) {
            for (String sql : new String[]{
                    "DROP TABLE IF EXISTS jync_seq_align_src CASCADE",
                    "DROP TABLE IF EXISTS jync_seq_align_dst CASCADE"}) {
                try {
                    st.execute(sql);
                } catch (SQLException ignored) {
                    // Best-effort cleanup of an opt-in live database.
                }
            }
        } catch (SQLException ignored) {
            // Connection teardown is best effort.
        }
    }

    @Test
    void alignsBehindTargetAndNeverLowersOneAlreadyAheadOnKingbase() throws Exception {
        try (Connection conn = kingbase(); Statement st = conn.createStatement()) {
            clean(conn);
            try {
                st.execute("CREATE TABLE jync_seq_align_src ("
                        + "id BIGSERIAL PRIMARY KEY, name VARCHAR(64))");
                st.execute("CREATE TABLE jync_seq_align_dst ("
                        + "id BIGSERIAL PRIMARY KEY, name VARCHAR(64))");
                st.execute("INSERT INTO jync_seq_align_src(name) VALUES ('a')");
                st.execute("SELECT setval('jync_seq_align_src_id_seq', 500, true)");
                st.execute("SELECT setval('jync_seq_align_dst_id_seq', 100, true)");

                Map<String, SequenceAlignmentService.TableSequences> catalog =
                        SequenceAlignmentService.loadSequenceCatalog(conn, List.of("public"));
                assertThat(catalog).containsKey("public.jync_seq_align_src");
                assertThat(catalog).containsKey("public.jync_seq_align_dst");

                SequenceAlignmentService service =
                        new SequenceAlignmentService(null, null, null, null, null);
                SequenceAlignmentService.Result first =
                        service.alignConnections(context(), conn, conn);

                assertThat(first.tablesChecked()).isEqualTo(1);
                assertThat(first.aligned()).isEqualTo(1);
                assertThat(first.failed()).isZero();
                assertThat(first.problems()).isEmpty();
                assertThat(sequenceValue(conn, "jync_seq_align_dst_id_seq")).isEqualTo(500L);
                try (ResultSet rs = st.executeQuery(
                        "INSERT INTO jync_seq_align_dst(name) VALUES ('after') RETURNING id")) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getLong(1)).isEqualTo(501L);
                }

                // Source rewind (artificial): target sequence must never move backwards.
                st.execute("SELECT setval('jync_seq_align_src_id_seq', 400, true)");
                SequenceAlignmentService.Result second =
                        service.alignConnections(context(), conn, conn);
                assertThat(second.alreadyCurrent()).isEqualTo(1);
                assertThat(second.aligned()).isZero();
                assertThat(sequenceValue(conn, "jync_seq_align_dst_id_seq")).isEqualTo(501L);
            } finally {
                clean(conn);
            }
        }
    }

    private static long sequenceValue(Connection conn, String sequence) throws Exception {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT last_value FROM " + sequence)) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(1);
        }
    }

    private static SyncContext context() {
        Project project = new Project();
        project.setId(1L);
        project.setName("kb-seq-align");
        DatabaseConfig source = new DatabaseConfig();
        source.setType(DatabaseType.KINGBASE);
        DatabaseConfig target = new DatabaseConfig();
        target.setType(DatabaseType.KINGBASE);
        SyncConfig config = new SyncConfig();
        config.setTables(new LinkedHashSet<>(List.of("jync_seq_align_src")));
        config.getTableNameMapping().put("jync_seq_align_src", "jync_seq_align_dst");
        return SyncContext.builder()
                .project(project)
                .config(config)
                .sourceConfig(source)
                .targetConfig(target)
                .sourceType(DatabaseType.KINGBASE)
                .targetType(DatabaseType.KINGBASE)
                .sourceFamily(DatabaseType.DialectFamily.POSTGRES)
                .targetFamily(DatabaseType.DialectFamily.POSTGRES)
                .sourceSchema("public")
                .targetSchema("public")
                .sourceReader(new PostgresMetadataReader())
                .targetReader(new PostgresMetadataReader())
                .sourceDialect(new KingbaseDialect())
                .targetDialect(new KingbaseDialect())
                .build();
    }
}
