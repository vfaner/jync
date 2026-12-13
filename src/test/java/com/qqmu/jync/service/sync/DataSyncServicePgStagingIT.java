package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashSet;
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
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.repository.ChunkCheckpointRepository;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.converter.PostgresqlDialect;
import com.qqmu.jync.service.monitor.CursorStrategy;

/**
 * Service-level real-PostgreSQL validation of the staging path with a streamed LOB source:
 * the non-empty target is filled through the UNLOGGED staging table + one set-based merge,
 * while the COPY renderer materializes a replayable value above the configured cap from its
 * spill file instead of disabling the fast path.
 *
 * <p>Explicit run: {@code mvn test -Dtest=DataSyncServicePgStagingIT}.
 */
@Testcontainers(disabledWithoutDocker = true)
class DataSyncServicePgStagingIT {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("stagefallback")
                    .withUsername("jync")
                    .withPassword("jync");

    @Test
    void aNonEmptyPostgresTargetLoadsThroughStagingWithAStreamedLob() throws Exception {
        try (Connection source = DriverManager.getConnection(
                "jdbc:h2:mem:pg_stage_fallback;DB_CLOSE_DELAY=-1", "sa", "");
             Connection target = DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                     POSTGRES.getUsername(), POSTGRES.getPassword())) {
            try (Statement st = source.createStatement()) {
                st.execute("CREATE TABLE ORDERS (ID BIGINT PRIMARY KEY, NOTE CLOB)");
                st.execute("INSERT INTO ORDERS VALUES (1, 'aaaa'), (2, 'bbbb'), (3, 'cccc')");
            }
            try (Statement st = target.createStatement()) {
                // Quoted to match the identifier the dialect emits for the source's
                // upper-case table name.
                st.execute("DROP TABLE IF EXISTS \"ORDERS\"");
                st.execute("CREATE TABLE \"ORDERS\" (\"ID\" BIGINT PRIMARY KEY,"
                        + " \"NOTE\" TEXT)");
                st.execute("INSERT INTO \"ORDERS\" VALUES (1, 'old')");
            }

            DataSyncService.TableSyncResult result = run(source, target);

            assertThat(result.isSuccess()).as(result.getError()).isTrue();
            assertThat(targetRows(target)).containsExactly("1|aaaa", "2|bbbb", "3|cccc");
        }
    }

    private DataSyncService.TableSyncResult run(Connection source, Connection target)
            throws Exception {
        SyncProperties properties = new SyncProperties();
        properties.setChunkSize(0);
        properties.setFullLoadBatchSize(2);
        properties.setBulkMergeBaseline(true);
        properties.setBulkMergeMinRows(0);
        // A one-byte cap proves the streamed CLOB stays on the COPY fast path: a replayable
        // value above the cap is materialized from its spill file, not read from the live
        // stream (which would disqualify COPY).
        properties.setPgCopyStreamLobMaxBytes(1);

        SyncConfig config = new SyncConfig();
        config.setSyncData(true);
        config.setObjectSelectionExplicit(true);
        config.setTables(new LinkedHashSet<>(List.of("ORDERS")));
        config.setBulkMergeBaseline(true);

        DatabaseConfig targetConfig = new DatabaseConfig();
        targetConfig.setType(DatabaseType.POSTGRESQL);
        Project project = new Project();
        project.setId(41L);
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(config)
                .targetConfig(targetConfig)
                .targetType(DatabaseType.POSTGRESQL)
                .sourceDialect(new GenericSqlDialect())
                .targetDialect(new PostgresqlDialect())
                .targetSchema("public")
                .batchSize(2)
                .build();
        DataSyncService service = new DataSyncService(properties,
                mock(ChunkCheckpointRepository.class));
        return service.syncTable(source, target, meta(),
                CursorStrategy.identity("ID", Types.BIGINT, "numeric primary key"),
                new SyncProgress(), ctx);
    }

    private static List<String> targetRows(Connection target) throws Exception {
        List<String> rows = new ArrayList<>();
        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT \"ID\", \"NOTE\" FROM \"ORDERS\" ORDER BY \"ID\"")) {
            while (rs.next()) {
                rows.add(rs.getLong(1) + "|" + rs.getString(2));
            }
        }
        return rows;
    }

    private static TableMeta meta() {
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.BIGINT);
        ColumnMeta note = new ColumnMeta();
        note.setName("NOTE");
        note.setJdbcType(Types.CLOB);
        TableMeta table = new TableMeta();
        table.setName("ORDERS");
        table.setColumns(List.of(id, note));
        table.setPrimaryKeys(List.of("ID"));
        return table;
    }
}
