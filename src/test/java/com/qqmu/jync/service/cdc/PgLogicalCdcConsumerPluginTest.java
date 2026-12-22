package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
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
        return consumer(sourceType, projectPlugin, null, properties, stats);
    }

    private static PgLogicalCdcConsumer consumer(DatabaseType sourceType, String projectPlugin,
                                                 Boolean streaming, SyncProperties properties,
                                                 CdcRuntimeStats stats) {
        SyncConfig config = new SyncConfig();
        config.setPgPlugin(projectPlugin);
        config.setPgStreaming(streaming);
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
        PreparedStatement binaryPeek = mock(PreparedStatement.class);
        ResultSet empty = mock(ResultSet.class);
        when(empty.next()).thenReturn(false);
        when(binaryPeek.executeQuery()).thenReturn(empty);
        when(conn.prepareStatement(contains("peek_binary_changes"))).thenReturn(binaryPeek);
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
    void kingbaseInheritFallsBackToTestDecodingWhenPublicationCannotBeCreated()
            throws Exception {
        Connection conn = connectionWithSlot(null, false);
        Statement st = conn.createStatement();
        when(st.execute(contains("CREATE PUBLICATION")))
                .thenThrow(new SQLException("permission denied to create publication"));
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.KINGBASE, null, new SyncProperties());
        consumer.resolvePluginIfNeeded(conn, "jync_1");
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
    void gaussDbSelectsPgOutputForPollingOnly() throws Exception {
        SyncProperties properties = new SyncProperties();
        properties.getCdc().getPg().setStreaming(true);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.GAUSSDB, null, properties, stats);
        consumer.resolvePluginIfNeeded(connectionWithSlot(null, false), "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("pgoutput");
        assertThat(consumer.binaryOutput()).isTrue();
        assertThat(stats.snapshot())
                .containsEntry("pgPlugin", "pgoutput")
                .containsEntry("pgTransport", "polling");
    }

    @Test
    void nativePostgresExplicitPgOutputRemainsUnchanged() {
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.POSTGRESQL, "pgoutput", new SyncProperties());
        assertThat(consumer.decodingPlugin()).isEqualTo("pgoutput");
        assertThat(consumer.binaryOutput()).isTrue();
    }

    @Test
    void nativePostgresAutoPrefersPgOutputForAFreshSlot() throws Exception {
        CdcRuntimeStats stats = new CdcRuntimeStats();
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.POSTGRESQL, null, new SyncProperties(), stats);
        consumer.resolvePluginIfNeeded(connectionWithSlot(null, false), "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("pgoutput");
        assertThat(consumer.binaryOutput()).isTrue();
        assertThat(stats.snapshot()).containsEntry("pgPlugin", "pgoutput")
                .containsEntry("pgTransport", "streaming");
    }

    @Test
    void nativePostgresAutoKeepsAnExistingTestDecodingSlot() throws Exception {
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.POSTGRESQL, null, new SyncProperties());
        consumer.resolvePluginIfNeeded(connectionWithSlot("test_decoding", false), "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("test_decoding");
        assertThat(consumer.binaryOutput()).isFalse();
    }

    @Test
    void nativePostgresAutoKeepsAnExistingPgOutputSlot() throws Exception {
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.POSTGRESQL, null, new SyncProperties());
        consumer.resolvePluginIfNeeded(connectionWithSlot("pgoutput", false), "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("pgoutput");
        assertThat(consumer.binaryOutput()).isTrue();
    }

    @Test
    void nativePostgresAutoFallsBackWhenPublicationProbeIsDenied() throws Exception {
        Connection conn = connectionWithSlot(null, false);
        Statement st = conn.createStatement();
        when(st.execute(contains("CREATE PUBLICATION")))
                .thenThrow(new SQLException("permission denied to create publication"));
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.POSTGRESQL, null, new SyncProperties());
        consumer.resolvePluginIfNeeded(conn, "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("test_decoding");
        assertThat(consumer.binaryOutput()).isFalse();
    }

    @Test
    void nativePostgresExplicitPollingOverridesTheDefaultStreaming() throws Exception {
        CdcRuntimeStats stats = new CdcRuntimeStats();
        PgLogicalCdcConsumer consumer = consumer(DatabaseType.POSTGRESQL, "pgoutput", false,
                new SyncProperties(), stats);
        consumer.resolvePluginIfNeeded(connectionWithSlot("pgoutput", false), "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("pgoutput");
        assertThat(stats.snapshot()).containsEntry("pgTransport", "polling");
    }

    @Test
    void nativePostgresAutoUsesStreamingWhenRequestedAndPgOutputIsChosen() throws Exception {
        CdcRuntimeStats stats = new CdcRuntimeStats();
        PgLogicalCdcConsumer consumer = consumer(DatabaseType.POSTGRESQL, null, true,
                new SyncProperties(), stats);
        consumer.resolvePluginIfNeeded(connectionWithSlot(null, false), "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("pgoutput");
        assertThat(consumer.binaryOutput()).isTrue();
        assertThat(stats.snapshot()).containsEntry("pgTransport", "streaming");
    }

    @Test
    void kingbaseSyslogicalStreamingIsOnByDefault() throws Exception {
        CdcRuntimeStats stats = new CdcRuntimeStats();
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.KINGBASE, null, new SyncProperties(), stats);
        consumer.resolvePluginIfNeeded(connectionWithSlot("syslogical_output", false), "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("syslogical_output");
        assertThat(consumer.binaryOutput()).isTrue();
        assertThat(stats.snapshot()).containsEntry("pgTransport", "streaming");
    }

    @Test
    void kingbaseSyslogicalStreamingCanBeDisabled() throws Exception {
        CdcRuntimeStats stats = new CdcRuntimeStats();
        SyncProperties properties = new SyncProperties();
        properties.getCdc().getPg().setKingbaseStreaming(false);
        PgLogicalCdcConsumer consumer = consumer(DatabaseType.KINGBASE, null, properties, stats);
        consumer.resolvePluginIfNeeded(connectionWithSlot("syslogical_output", false), "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("syslogical_output");
        assertThat(consumer.binaryOutput()).isTrue();
        assertThat(stats.snapshot()).containsEntry("pgTransport", "polling");
    }

    @Test
    void nativePostgresExplicitTestDecodingIsNotOverriddenByAutoProbe() throws Exception {
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.POSTGRESQL, "test_decoding", new SyncProperties());
        consumer.resolvePluginIfNeeded(connectionWithSlot(null, false), "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("test_decoding");
        assertThat(consumer.binaryOutput()).isFalse();
    }

    @Test
    void nativePostgresAutoFallsBackWhenPgOutputBinaryPeekFails() throws Exception {
        Connection conn = connectionWithSlot(null, false);
        PreparedStatement binaryPeek = conn.prepareStatement(
                PgLogicalCdcConsumer.BINARY_PEEK_SQL);
        when(binaryPeek.executeQuery()).thenThrow(new SQLException(
                "function pg_logical_slot_peek_binary_changes does not exist"));
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.POSTGRESQL, null, new SyncProperties());
        consumer.resolvePluginIfNeeded(conn, "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("test_decoding");
        assertThat(consumer.binaryOutput()).isFalse();
    }

    @Test
    void transientPluginLookupFailureIsRetriedInsteadOfCachingFallback() throws Exception {
        Connection broken = mock(Connection.class);
        Statement brokenSt = mock(Statement.class);
        when(broken.createStatement()).thenReturn(brokenSt);
        when(brokenSt.executeQuery(contains("pg_replication_slots")))
                .thenThrow(new SQLException("connection reset"));
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.POSTGRESQL, null, new SyncProperties());

        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> consumer.resolvePluginIfNeeded(broken, "jync_1"))
                .isInstanceOf(SQLException.class);

        consumer.resolvePluginIfNeeded(connectionWithSlot("pgoutput", false), "jync_1");
        assertThat(consumer.decodingPlugin()).isEqualTo("pgoutput");
        assertThat(consumer.binaryOutput()).isTrue();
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
    void blankPublicationPrefixFallsBackToTheDefaultName() {
        SyncProperties blank = new SyncProperties();
        blank.getCdc().getPg().setPublicationPrefix(" ");
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.POSTGRESQL, "pgoutput", blank);
        assertThat(org.springframework.test.util.ReflectionTestUtils
                .getField(consumer, "publicationName")).isEqualTo("jync_pub_1");
    }

    @Test
    void pgOutputPublicationEnablesPartitionRootOnPg13Plus() throws Exception {
        PgLogicalCdcConsumer consumer =
                consumer(DatabaseType.POSTGRESQL, "pgoutput", new SyncProperties());
        Connection conn = mock(Connection.class);
        java.sql.DatabaseMetaData md = mock(java.sql.DatabaseMetaData.class);
        when(md.getDatabaseProductName()).thenReturn("PostgreSQL");
        when(md.getDatabaseMajorVersion()).thenReturn(16);
        when(conn.getMetaData()).thenReturn(md);
        PreparedStatement pubPs = mock(PreparedStatement.class);
        ResultSet pubRs = mock(ResultSet.class);
        when(pubRs.next()).thenReturn(false);
        when(pubPs.executeQuery()).thenReturn(pubRs);
        when(conn.prepareStatement(contains("puballtables"))).thenReturn(pubPs);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        SyncContext ctx = (SyncContext) org.springframework.test.util.ReflectionTestUtils
                .getField(consumer, "ctx");

        org.springframework.test.util.ReflectionTestUtils.invokeMethod(consumer,
                "ensurePublication", conn, "jync_pub_1", ctx);

        verify(st).execute(contains("CREATE PUBLICATION \"jync_pub_1\" FOR"));
        verify(st).execute(
                "ALTER PUBLICATION \"jync_pub_1\" SET (publish_via_partition_root = true)");
    }

    @Test
    void kingbaseSyslogicalRefusesToDropAndRecreateAnExistingPublication() throws Exception {
        PgLogicalCdcConsumer consumer = consumer(DatabaseType.KINGBASE, "syslogical_output",
                new SyncProperties());
        SyncContext ctx = (SyncContext) org.springframework.test.util.ReflectionTestUtils
                .getField(consumer, "ctx");
        ctx.getConfig().setObjectSelectionExplicit(true);
        ctx.getConfig().getTables().add("orders");
        Connection conn = mock(Connection.class);
        PreparedStatement pubPs = mock(PreparedStatement.class);
        ResultSet pubRs = mock(ResultSet.class);
        when(pubRs.next()).thenReturn(true);
        when(pubRs.getBoolean(1)).thenReturn(true); // existing publication is FOR ALL TABLES
        when(pubPs.executeQuery()).thenReturn(pubRs);
        when(conn.prepareStatement(contains("puballtables"))).thenReturn(pubPs);
        PreparedStatement treePs = mock(PreparedStatement.class);
        ResultSet treeRs = mock(ResultSet.class);
        when(treePs.executeQuery()).thenReturn(treeRs);
        when(conn.prepareStatement(contains("WITH RECURSIVE roots"))).thenReturn(treePs);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);

        assertThatThrownBy(() -> org.springframework.test.util.ReflectionTestUtils
                .invokeMethod(consumer, "ensurePublication", conn, "jync_pub_1", ctx))
                .hasStackTraceContaining("KingbaseES syslogical_output cannot switch existing");
        verify(st, org.mockito.Mockito.never()).execute(contains("DROP PUBLICATION"));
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
