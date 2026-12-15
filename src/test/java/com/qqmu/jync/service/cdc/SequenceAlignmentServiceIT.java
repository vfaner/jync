package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.LinkedHashSet;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.converter.PostgresqlDialect;
import com.qqmu.jync.service.metadata.PostgresMetadataReader;
import com.qqmu.jync.service.sync.SyncContext;

/**
 * Live verification of pre-cutover sequence alignment against PostgreSQL: selected serial
 * columns are aligned to the source's current position, and a target sequence that is
 * already ahead is never lowered. The target schema differs from the source schema so the
 * same table name cannot hide a schema bug.
 */
@Testcontainers(disabledWithoutDocker = true)
class SequenceAlignmentServiceIT {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("alignit")
                    .withUsername("jync")
                    .withPassword("jync");

    @Test
    void alignsBehindTargetAndNeverLowersOneAlreadyAhead() throws Exception {
        try (Connection conn = DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword())) {
            try (Statement st = conn.createStatement()) {
                st.execute("CREATE SCHEMA src");
                st.execute("CREATE SCHEMA dst");
                st.execute("CREATE TABLE src.orders (id BIGSERIAL PRIMARY KEY, name TEXT)");
                st.execute("CREATE TABLE dst.orders (id BIGSERIAL PRIMARY KEY, name TEXT)");
                st.execute("CREATE TABLE src.items (id BIGSERIAL PRIMARY KEY, name TEXT)");
                st.execute("CREATE TABLE dst.items (id BIGSERIAL PRIMARY KEY, name TEXT)");
                st.execute("CREATE TABLE src.kept (id BIGSERIAL PRIMARY KEY, name TEXT)");
                st.execute("CREATE TABLE dst.kept (id BIGSERIAL PRIMARY KEY, name TEXT)");
                st.execute("INSERT INTO src.orders(name) VALUES ('a')");
                st.execute("SELECT setval('src.orders_id_seq', 500, true)");
                // Explicit-id target insert leaves its sequence behind; simulate an old
                // baseline target sequence that is far behind the source.
                st.execute("SELECT setval('dst.orders_id_seq', 100, true)");
                st.execute("SELECT setval('src.items_id_seq', 800, true)");
                st.execute("SELECT setval('dst.items_id_seq', 200, true)");
                st.execute("SELECT setval('src.kept_id_seq', 300, true)");
                st.execute("SELECT setval('dst.kept_id_seq', 900, true)");
            }
            SequenceAlignmentService service =
                    new SequenceAlignmentService(null, null, null, null, null);
            SyncContext ctx = context();

            SequenceAlignmentService.Result first = service.alignConnections(ctx, conn, conn);

            assertThat(first.tablesChecked()).isEqualTo(3);
            assertThat(first.aligned()).isEqualTo(2);
            assertThat(first.alreadyCurrent()).isEqualTo(1);
            assertThat(first.failed()).isZero();
            assertThat(first.problems()).isEmpty();
            assertThat(sequenceValue(conn, "dst.orders_id_seq")).isEqualTo(500L);
            assertThat(sequenceValue(conn, "dst.items_id_seq")).isEqualTo(800L);
            assertThat(sequenceValue(conn, "dst.kept_id_seq")).isEqualTo(900L);
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "INSERT INTO dst.orders(name) VALUES ('after') RETURNING id")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1)).isEqualTo(501L);
            }

            // Source position lower than the target (artificial rewind): never move it back.
            try (Statement st = conn.createStatement()) {
                st.execute("SELECT setval('src.orders_id_seq', 400, true)");
            }
            SequenceAlignmentService.Result second = service.alignConnections(ctx, conn, conn);
            assertThat(second.alreadyCurrent()).isEqualTo(3);
            assertThat(second.aligned()).isZero();
            assertThat(sequenceValue(conn, "dst.orders_id_seq")).isEqualTo(501L);
            assertThat(sequenceValue(conn, "dst.items_id_seq")).isEqualTo(800L);
            assertThat(sequenceValue(conn, "dst.kept_id_seq")).isEqualTo(900L);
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
        project.setName("align");
        DatabaseConfig source = new DatabaseConfig();
        source.setType(DatabaseType.POSTGRESQL);
        DatabaseConfig target = new DatabaseConfig();
        target.setType(DatabaseType.POSTGRESQL);
        SyncConfig config = new SyncConfig();
        config.setTables(new LinkedHashSet<>(List.of("orders", "items", "kept")));
        return SyncContext.builder()
                .project(project)
                .config(config)
                .sourceConfig(source)
                .targetConfig(target)
                .sourceType(DatabaseType.POSTGRESQL)
                .targetType(DatabaseType.POSTGRESQL)
                .sourceFamily(DatabaseType.DialectFamily.POSTGRES)
                .targetFamily(DatabaseType.DialectFamily.POSTGRES)
                .sourceSchema("src")
                .targetSchema("dst")
                .sourceReader(new PostgresMetadataReader())
                .targetReader(new PostgresMetadataReader())
                .sourceDialect(new PostgresqlDialect())
                .targetDialect(new PostgresqlDialect())
                .build();
    }
}
