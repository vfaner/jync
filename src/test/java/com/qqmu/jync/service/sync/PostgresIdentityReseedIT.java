package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.PostgresqlDialect;

/**
 * PostgreSQL does not advance a SERIAL/identity sequence when rows arrive with an explicit
 * id. After Jync's initial load (and after any later explicit-id insert) the generator must
 * be raised to MAX(id), or the next application insert reuses an existing key. Verified
 * against a real server: the reseed SQL, its pg_get_serial_sequence resolution and the
 * commit path.
 */
@Testcontainers(disabledWithoutDocker = true)
class PostgresIdentityReseedIT {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("reseedit")
                    .withUsername("jync")
                    .withPassword("jync");

    @Test
    void theSequenceFollowsTheLargestExplicitId() throws Exception {
        try (Connection conn = DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword())) {
            try (Statement st = conn.createStatement()) {
                st.execute("CREATE TABLE orders(id BIGSERIAL PRIMARY KEY, name TEXT)");
                st.execute("INSERT INTO orders(id, name) "
                        + "SELECT g, 'row' FROM generate_series(1, 1000) g");
            }
            conn.setAutoCommit(false);

            SyncContext ctx = SyncContext.builder()
                    .targetType(DatabaseType.POSTGRESQL)
                    .targetDialect(new PostgresqlDialect())
                    .targetSchema("public")
                    .config(new SyncConfig())
                    .build();
            new DataSyncService(new SyncProperties())
                    .reseedIdentityAfterInitialLoad(conn, ordersTable(), ctx);

            conn.setAutoCommit(true);
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "INSERT INTO orders(name) VALUES ('after') RETURNING id")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1)).isEqualTo(1001L);
            }
        }
    }

    private static TableMeta ordersTable() {
        TableMeta table = new TableMeta();
        table.setName("orders");
        ColumnMeta id = new ColumnMeta();
        id.setName("id");
        id.setAutoIncrement(true);
        id.setJdbcType(java.sql.Types.BIGINT);
        ColumnMeta name = new ColumnMeta();
        name.setName("name");
        name.setJdbcType(java.sql.Types.VARCHAR);
        table.getColumns().addAll(List.of(id, name));
        table.getPrimaryKeys().add("id");
        return table;
    }
}
