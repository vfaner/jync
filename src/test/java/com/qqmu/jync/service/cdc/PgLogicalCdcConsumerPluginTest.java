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
import java.util.Map;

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
        return consumer(sourceType, projectPlugin, properties, new CdcRuntimeStats());
    }

    private static PgLogicalCdcConsumer consumer(DatabaseType sourceType, String projectPlugin,
                                                 SyncProperties properties,
                                                 CdcRuntimeStats stats) {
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
                mock(DataSourceManager.class), stats, properties,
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
    @Test
    void theCurrentPollingSlotIsNotReportedAsInactiveOrHigh() throws Exception {
        CdcRuntimeStats stats = new CdcRuntimeStats();
        PgLogicalCdcConsumer consumer = consumer(DatabaseType.KINGBASE, null,
                new SyncProperties(), stats);
        consumer.sampleSourceSlots(connectionWithSourceSlots(1, 1, "jync_1"), "jync_1", 0L);
        Map<String, Object> snap = stats.snapshot();
        assertThat(snap).containsEntry("sourceSlotCount", 1)
                .containsEntry("sourceInactiveSlotCount", 0)
                .containsEntry("sourceSlotsHigh", false);
        assertThat((java.util.List<String>) snap.get("sourceInactiveSlotNames")).isEmpty();

        // Another project's inactive slot is still surfaced (and triggers the hint). Use
        // a distinct slot prefix so the shared source-wide sample cache is not reused.
        SyncProperties otherProps = new SyncProperties();
        otherProps.getCdc().getPg().setSlotPrefix("jync2_");
        CdcRuntimeStats otherStats = new CdcRuntimeStats();
        PgLogicalCdcConsumer other = consumer(DatabaseType.KINGBASE, null, otherProps,
                otherStats);
        other.sampleSourceSlots(connectionWithSourceSlots(2, 2, "jync_1,other_1"),
                "jync_1", 0L);
        snap = otherStats.snapshot();
        assertThat(snap).containsEntry("sourceSlotCount", 2)
                .containsEntry("sourceInactiveSlotCount", 1)
                .containsEntry("sourceSlotsHigh", true);
        assertThat((java.util.List<String>) snap.get("sourceInactiveSlotNames"))
                .containsExactly("other_1");
    }

    private static Connection connectionWithSourceSlots(int count, int inactive, String names)
            throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true, false);
        when(rs.getInt(1)).thenReturn(count);
        when(rs.getInt(2)).thenReturn(inactive);
        when(rs.getLong(3)).thenReturn(48L);
        when(rs.getString(4)).thenReturn(names);
        when(st.executeQuery(contains("FROM pg_replication_slots WHERE left("))).thenReturn(rs);
        return conn;
    }

}
