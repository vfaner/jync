package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * Plugin resolution is source-specific: native PostgreSQL keeps test_decoding/pgoutput,
 * KingbaseES inherits syslogical_output (with an existing slot's plugin winning and
 * test_decoding as the fallback when the binary plugin is unavailable).
 */
class PgLogicalCdcConsumerPluginTest {

    private static PgLogicalCdcConsumer consumer(DatabaseType sourceType, String projectPlugin,
                                                 SyncProperties properties) {
        SyncConfig config = new SyncConfig();
        config.setPgPlugin(projectPlugin);
        DatabaseConfig source = new DatabaseConfig();
        source.setType(sourceType);
        source.setRole(ConnectionRole.SOURCE);
        source.setName("src");
        SyncContext ctx = SyncContext.builder()
                .config(config)
                .sourceConfig(source)
                .targetDialect(new GenericSqlDialect())
                .build();
        Project project = new Project();
        project.setId(1L);
        project.setName("p1");
        return new PgLogicalCdcConsumer(project,
                mock(SyncLockService.LockHandle.class), ctx,
                mock(CdcPositionStore.class), mock(CdcBaselineService.class),
                mock(SyncTaskStore.class), mock(SyncStateWriter.class),
                mock(DataSourceManager.class), new CdcRuntimeStats(), properties,
                mock(CdcTargetTransactionFactory.class));
    }

    private static Connection connectionWithSlot(String existingPlugin, boolean createFails)
            throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet existing = mock(ResultSet.class);
        if (existingPlugin != null) {
            when(existing.next()).thenReturn(true, false);
            when(existing.getString(1)).thenReturn(existingPlugin);
        } else {
            when(existing.next()).thenReturn(false);
        }
        when(st.executeQuery(contains("pg_replication_slots"))).thenReturn(existing);
        if (createFails) {
            when(st.execute(contains("pg_create_logical_replication_slot")))
                    .thenThrow(new SQLException("could not access file \"syslogical_output\""));
        }
        return conn;
    }

    @Test
    void kingbaseInheritKeepsAnExistingTestDecodingSlot() throws Exception {
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.KINGBASE, null, new SyncProperties());
        consumer.resolvePluginIfNeeded(connectionWithSlot("test_decoding", false), "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("test_decoding");
        assertThat(consumer.binaryOutput()).isFalse();
    }

    @Test
    void kingbaseInheritKeepsAnExistingSyslogicalSlot() throws Exception {
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.KINGBASE, null, new SyncProperties());
        consumer.resolvePluginIfNeeded(connectionWithSlot("syslogical_output", false), "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("syslogical_output");
        assertThat(consumer.binaryOutput()).isTrue();
    }

    @Test
    void kingbaseInheritProbesSyslogicalOutputForAFreshSlot() throws Exception {
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.KINGBASE, null, new SyncProperties());
        consumer.resolvePluginIfNeeded(connectionWithSlot(null, false), "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("syslogical_output");
        assertThat(consumer.binaryOutput()).isTrue();
    }

    @Test
    void kingbaseInheritFallsBackToTestDecodingWhenTheProbeFails() throws Exception {
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.KINGBASE, null, new SyncProperties());
        consumer.resolvePluginIfNeeded(connectionWithSlot(null, true), "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("test_decoding");
        assertThat(consumer.binaryOutput()).isFalse();
    }

    @Test
    void kingbaseInheritKeepsSyslogicalWhenTheProbeFailsForSlotHeadroom() throws Exception {
        Connection conn = connectionWithSlot(null, false);
        Statement st = conn.createStatement();
        when(st.execute(contains("pg_create_logical_replication_slot")))
                .thenThrow(new SQLException("all replication slots are in use"));
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.KINGBASE, null, new SyncProperties());
        consumer.resolvePluginIfNeeded(conn, "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("syslogical_output");
        assertThat(consumer.binaryOutput()).isTrue();
    }

    @Test
    void kingbaseExplicitTestDecodingIsNotOverriddenByAutoProbe() {
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.KINGBASE, "test_decoding", new SyncProperties());
        assertThat(consumer.decodingPlugin()).isEqualTo("test_decoding");
        assertThat(consumer.binaryOutput()).isFalse();
    }

    @Test
    void nativePostgresExplicitPgOutputRemainsUnchanged() {
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.POSTGRESQL, "pgoutput", new SyncProperties());
        assertThat(consumer.decodingPlugin()).isEqualTo("pgoutput");
        assertThat(consumer.binaryOutput()).isTrue();
    }

    @Test
    void nativePostgresGlobalDefaultRemainsTestDecoding() {
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.POSTGRESQL, null, new SyncProperties());
        assertThat(consumer.decodingPlugin()).isEqualTo("test_decoding");
        assertThat(consumer.binaryOutput()).isFalse();
    }

    @Test
    void nativePostgresInheritsGlobalPgOutputDefault() {
        SyncProperties properties = new SyncProperties();
        properties.getCdc().getPg().setPlugin("pgoutput");
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.POSTGRESQL, null, properties);
        assertThat(consumer.decodingPlugin()).isEqualTo("pgoutput");
        assertThat(consumer.binaryOutput()).isTrue();
    }

    @Test
    void kingbaseNeverInheritsNativePgsGlobalPgOutputName() {
        SyncProperties properties = new SyncProperties();
        properties.getCdc().getPg().setPlugin("pgoutput");
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.KINGBASE, null, properties);
        // Still auto-resolved on the first live connection; not forced to pgoutput or
        // blindly test_decoding just because the deployment default is native-PG pgoutput.
        assertThat(consumer.binaryOutput()).isTrue();
        assertThat(consumer.decodingPlugin()).isEqualTo("syslogical_output");
    }
}
