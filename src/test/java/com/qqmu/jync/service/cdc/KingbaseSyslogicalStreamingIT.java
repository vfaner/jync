package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * Opt-in live verification of KingbaseES {@code syslogical_output} streaming through the
 * kingbase8 driver's {@code KBReplicationConnection} API:
 *
 * <pre>
 * JYNC_KINGBASE_IT_URL=jdbc:kingbase8://127.0.0.1:54321/test \
 * JYNC_KINGBASE_IT_USER=system JYNC_KINGBASE_IT_PASSWORD=... \
 * mvn -q test -Dtest=KingbaseSyslogicalStreamingIT
 * </pre>
 *
 * <p>Covers START_REPLICATION delivery, parsed row changes, explicit standby feedback
 * (confirmed_flush only advances after {@code applied} + {@code forceStatus}), and
 * reconnect from the acknowledged position without replaying committed rows.
 */
@EnabledIfEnvironmentVariable(named = "JYNC_KINGBASE_IT_URL", matches = ".+")
class KingbaseSyslogicalStreamingIT {

    private static final String SLOT = "jync_kb_stream_it";
    private static final String PUBLICATION = "jync_kb_stream_pub";

    private static Connection admin() throws SQLException {
        return DriverManager.getConnection(System.getenv("JYNC_KINGBASE_IT_URL"),
                System.getenv("JYNC_KINGBASE_IT_USER"),
                System.getenv("JYNC_KINGBASE_IT_PASSWORD"));
    }

    private static void cleanup() {
        try (Connection conn = admin(); Statement st = conn.createStatement()) {
            for (String sql : new String[]{
                    "SELECT pg_drop_replication_slot('" + SLOT + "')",
                    "SELECT pg_drop_replication_slot('jync_1')",
                    "DROP PUBLICATION IF EXISTS " + PUBLICATION,
                    "DROP PUBLICATION IF EXISTS jync_pub_1",
                    "DROP TABLE IF EXISTS jync_kb_stream_t",
                    "DROP TABLE IF EXISTS jync_kb_part_t",
                    "DROP TABLE IF EXISTS t"}) {
                try {
                    st.execute(sql);
                } catch (SQLException ignored) {
                    // Best-effort cleanup of an opt-in live database.
                }
            }
        } catch (SQLException ignored) {
            // Connection teardown is best effort in cleanup.
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(60)
    void kingbaseSyslogicalStreamsAcksAndResumesFromConfirmedFlush() throws Exception {
        cleanup();
        try {
            try (Connection conn = admin(); Statement st = conn.createStatement()) {
                st.execute("CREATE TABLE jync_kb_stream_t"
                        + " (id BIGINT PRIMARY KEY, name VARCHAR(64))");
                st.execute("CREATE PUBLICATION " + PUBLICATION
                        + " FOR TABLE jync_kb_stream_t");
                st.execute("SELECT pg_create_logical_replication_slot('" + SLOT
                        + "', 'syslogical_output')");
                // Two separate source transactions committed before the stream starts.
                st.execute("INSERT INTO jync_kb_stream_t VALUES (1, 'a')");
                st.execute("INSERT INTO jync_kb_stream_t VALUES (2, 'b')");
            }
            String initialConfirmed;
            try (Connection conn = admin();
                 PreparedStatement ps = conn.prepareStatement(
                         "SELECT confirmed_flush_lsn::text FROM pg_replication_slots"
                                 + " WHERE slot_name = ?")) {
                ps.setString(1, SLOT);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    initialConfirmed = rs.getString(1);
                }
            }

            String url = System.getenv("JYNC_KINGBASE_IT_URL");
            String replicationUrl = DataSourceManager.replicationUrl(
                    url + (url.contains("?") ? "&" : "?") + "socketTimeout=15");
            List<PgTestDecodingParser.ParsedChange> changes = new ArrayList<>();
            String acknowledgedLsn;
            try (Connection replication = DriverManager.getConnection(replicationUrl,
                    System.getenv("JYNC_KINGBASE_IT_USER"),
                    System.getenv("JYNC_KINGBASE_IT_PASSWORD"))) {
                assertThat(PgReplicationBridge.available(replication, DatabaseType.KINGBASE))
                        .isTrue();
                try (PgReplicationBridge.Stream stream = PgReplicationBridge.open(
                        replication, SLOT, PUBLICATION, 1)) {
                    PgOutputParser parser = new PgOutputParser();
                    int commits = 0;
                    long deadline = System.currentTimeMillis() + 15_000;
                    while (commits < 2 && System.currentTimeMillis() < deadline) {
                        ByteBuffer message = stream.readPendingBuffer();
                        if (message == null) {
                            Thread.sleep(20);
                            continue;
                        }
                        PgTestDecodingParser.SlotLine line = parser.parse(message);
                        if (line == null) {
                            continue;
                        }
                        if (line.txEnd) {
                            commits++;
                        } else if (line.change != null && !line.change.isSkipped()) {
                            changes.add(line.change);
                        }
                    }
                    assertThat(commits).as("both committed transactions must stream").isEqualTo(2);
                    acknowledgedLsn = stream.lastReceiveLsn();
                    assertThat(acknowledgedLsn).isNotBlank();
                    // Keepalive/status-interval updates must not move confirmed_flush
                    // before the explicit ack after the target commit + durable position.
                    Thread.sleep(1_300L);
                    assertThat(confirmedFlush(SLOT)).isEqualTo(initialConfirmed);
                    stream.applied(acknowledgedLsn);
                    stream.forceStatus();
                }
            }
            assertThat(changes).hasSize(2);
            assertThat(changes).extracting(change -> change.row.get("id"))
                    .containsExactlyInAnyOrder(1L, 2L);

            String confirmed = waitForConfirmed(acknowledgedLsn);
            assertThat(confirmed).isNotNull();
            assertThat(covers(confirmed, acknowledgedLsn)).isTrue();

            // Reconnect after acknowledging: new rows after the acknowledged position arrive,
            // and already-acknowledged rows are not replayed.
            try (Connection conn = admin(); Statement st = conn.createStatement()) {
                st.execute("UPDATE jync_kb_stream_t SET name = 'a2' WHERE id = 1");
                st.execute("DELETE FROM jync_kb_stream_t WHERE id = 2");
                st.execute("INSERT INTO jync_kb_stream_t VALUES (3, 'c')");
            }
            List<PgTestDecodingParser.ParsedChange> resumed = new ArrayList<>();
            try (Connection replication = DriverManager.getConnection(replicationUrl,
                    System.getenv("JYNC_KINGBASE_IT_USER"),
                    System.getenv("JYNC_KINGBASE_IT_PASSWORD"));
                 PgReplicationBridge.Stream stream = PgReplicationBridge.open(
                         replication, SLOT, PUBLICATION, 1)) {
                PgOutputParser parser = new PgOutputParser();
                int commits = 0;
                long deadline = System.currentTimeMillis() + 15_000;
                while (commits < 3 && System.currentTimeMillis() < deadline) {
                    ByteBuffer message = stream.readPendingBuffer();
                    if (message == null) {
                        Thread.sleep(20);
                        continue;
                    }
                    PgTestDecodingParser.SlotLine line = parser.parse(message);
                    if (line == null) {
                        continue;
                    }
                    if (line.txEnd) {
                        commits++;
                    } else if (line.change != null && !line.change.isSkipped()) {
                        resumed.add(line.change);
                    }
                }
                assertThat(commits).as("reconnect must deliver the three new transactions")
                        .isEqualTo(3);
                String lsn = stream.lastReceiveLsn();
                stream.applied(lsn);
                stream.forceStatus();
            }
            assertThat(resumed).extracting(change -> change.op)
                    .containsExactlyInAnyOrder(PgTestDecodingParser.Op.UPDATE,
                            PgTestDecodingParser.Op.DELETE, PgTestDecodingParser.Op.INSERT);
            assertThat(resumed).extracting(change -> change.row.get("id"))
                    .containsExactlyInAnyOrder(1L, 2L, 3L);
        } finally {
            cleanup();
        }
    }

    private static boolean covers(String confirmed, String acknowledged) throws Exception {
        try (Connection conn = admin();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT pg_wal_lsn_diff(?::pg_lsn, ?::pg_lsn) >= 0")) {
            ps.setString(1, confirmed);
            ps.setString(2, acknowledged);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    private static String confirmedFlush(String slot) throws Exception {
        try (Connection conn = admin();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT confirmed_flush_lsn::text FROM pg_replication_slots"
                             + " WHERE slot_name = ?")) {
            ps.setString(1, slot);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    private static String waitForConfirmed(String acknowledged) throws Exception {
        String confirmed = null;
        for (int i = 0; i < 40; i++) {
            confirmed = confirmedFlush(SLOT);
            if (confirmed != null && covers(confirmed, acknowledged)) {
                return confirmed;
            }
            Thread.sleep(50);
        }
        return confirmed;
    }

    /**
     * End-to-end consumer stream: the KingbaseES syslogical_output stream feeds the shared
     * pgoutput parser and target applier, then advances the local position and the slot.
     */
    @Test
    @org.junit.jupiter.api.Timeout(60)
    void kingbaseSyslogicalStreamFlowsThroughConsumerToTarget() throws Exception {
        cleanup();
        String h2Url = "jdbc:h2:mem:kb_stream_consumer;DB_CLOSE_DELAY=-1;"
                + "CASE_INSENSITIVE_IDENTIFIERS=TRUE";
        try {
            try (Connection conn = admin(); Statement st = conn.createStatement()) {
                st.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR(64))");
                st.execute("CREATE PUBLICATION jync_pub_1 FOR TABLE t");
                st.execute("SELECT pg_create_logical_replication_slot('jync_1',"
                        + " 'syslogical_output')");
                st.execute("INSERT INTO t VALUES (1, 'hello')");
                st.execute("INSERT INTO t VALUES (2, 'world')");
            }
            try (Connection h2 = DriverManager.getConnection(h2Url, "sa", "");
                 Statement st = h2.createStatement()) {
                st.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            }

            TableMeta meta = new TableMeta();
            meta.setName("t");
            ColumnMeta id = new ColumnMeta();
            id.setName("id");
            id.setJdbcType(Types.BIGINT);
            ColumnMeta name = new ColumnMeta();
            name.setName("name");
            name.setJdbcType(Types.VARCHAR);
            meta.setColumns(List.of(id, name));
            meta.setPrimaryKeys(List.of("id"));
            MetadataReader reader = mock(MetadataReader.class);
            when(reader.readTable(any(), anyString(), anyString())).thenReturn(meta);

            SyncConfig config = new SyncConfig();
            config.setTables(new LinkedHashSet<>(Set.of("t")));
            config.setObjectSelectionExplicit(true);
            config.setPgPlugin("syslogical_output");
            DatabaseConfig source = new DatabaseConfig();
            source.setType(DatabaseType.KINGBASE);
            source.setRole(ConnectionRole.SOURCE);
            source.setSchemaName("public");
            source.setName("kb-src");
            DatabaseConfig target = new DatabaseConfig();
            target.setType(DatabaseType.H2);
            target.setRole(ConnectionRole.TARGET);
            target.setName("h2-tgt");
            SyncContext ctx = SyncContext.builder()
                    .config(config)
                    .sourceConfig(source)
                    .targetConfig(target)
                    .targetDialect(new GenericSqlDialect())
                    .batchSize(100)
                    .sourceReader(reader)
                    .connectionProvider(cfg -> DriverManager.getConnection(h2Url, "sa", ""))
                    .build();

            SyncProperties properties = new SyncProperties();
            properties.getCdc().getPg().setKingbaseStreaming(true);
            properties.getCdc().getPg().setGroupCommit(false);
            properties.getCdc().getPg().setBatchSize(100);
            properties.getCdc().getPg().setStreamingIdleMs(100);
            properties.getCdc().setApplyBatchSize(100);
            CdcPositionStore positionStore = mock(CdcPositionStore.class);
            when(positionStore.flushDurably(anyLong())).thenReturn(true);
            DataSourceManager dsm = mock(DataSourceManager.class);
            when(dsm.openReplicationConnection(any())).thenAnswer(inv ->
                    DriverManager.getConnection(
                            DataSourceManager.replicationUrl(
                                    System.getenv("JYNC_KINGBASE_IT_URL")
                                            + "?socketTimeout=15"),
                            System.getenv("JYNC_KINGBASE_IT_USER"),
                            System.getenv("JYNC_KINGBASE_IT_PASSWORD")));
            when(dsm.getConnection(any())).thenAnswer(inv -> admin());
            when(dsm.openFreshConnection(any())).thenAnswer(inv -> admin());
            SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
            when(lock.renew()).thenReturn(true);
            Project project = new Project();
            project.setId(1L);
            project.setName("kb-stream-consumer");

            PgLogicalCdcConsumer consumer = new PgLogicalCdcConsumer(project, lock, ctx,
                    positionStore, mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                    mock(SyncStateWriter.class), dsm, new CdcRuntimeStats(), properties);
            try (Connection probe = admin()) {
                consumer.resolvePluginIfNeeded(probe, "jync_1");
            }
            assertThat(consumer.binaryOutput()).isTrue();
            int rows = consumer.drainStreaming("jync_1");
            assertThat(rows).isPositive();
            try (Connection h2 = DriverManager.getConnection(h2Url, "sa", "");
                 Statement st = h2.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT id, name FROM t ORDER BY id")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1)).isEqualTo(1L);
                assertThat(rs.getString(2)).isEqualTo("hello");
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1)).isEqualTo(2L);
                assertThat(rs.getString(2)).isEqualTo("world");
                assertThat(rs.next()).isFalse();
            }
        } finally {
            cleanup();
            try (Connection h2 = DriverManager.getConnection(h2Url, "sa", "");
                 Statement st = h2.createStatement()) {
                st.execute("DROP ALL OBJECTS");
            } catch (SQLException ignored) {
                // Best effort.
            }
        }
    }

    /**
     * KingbaseES cannot add a partitioned parent to a publication ("Adding partitioned
     * tables to publications is not supported"); Jync must expand the parent to its leaf
     * partitions for both the plugin probe and the real publication, while the partition
     * map still applies leaf rows through the selected parent binding.
     */
    @Test
    @org.junit.jupiter.api.Timeout(60)
    void partitionedParentPublicationIsExpandedToLeafPartitions() throws Exception {
        cleanup();
        String h2Url = "jdbc:h2:mem:kb_part_consumer;DB_CLOSE_DELAY=-1;"
                + "CASE_INSENSITIVE_IDENTIFIERS=TRUE";
        try {
            try (Connection conn = admin(); Statement st = conn.createStatement()) {
                st.execute("CREATE TABLE jync_kb_part_t (id BIGINT PRIMARY KEY,"
                        + " name VARCHAR(64)) PARTITION BY RANGE (id)");
                st.execute("CREATE TABLE jync_kb_part_t_p1 PARTITION OF jync_kb_part_t"
                        + " FOR VALUES FROM (0) TO (100)");
            }
            List<String[]> expanded;
            try (Connection conn = admin()) {
                expanded = PgLogicalCdcConsumer.expandPublicationTables(conn,
                        List.<String[]>of(new String[]{"public", "jync_kb_part_t"}));
                assertThat(expanded).hasSize(1);
                assertThat(expanded.get(0)[1]).isEqualTo("jync_kb_part_t_p1");
                // The readiness probe must accept the parent selection on KingbaseES now
                // that its publication uses the leaf partitions.
                CdcProbeResult probe = new PgLogicalReplicationCdcProbe().probe(conn,
                        List.<String[]>of(new String[]{"public", "jync_kb_part_t"}));
                assertThat(probe.failures()).isEmpty();
            }
            try (Connection h2 = DriverManager.getConnection(h2Url, "sa", "");
                 Statement st = h2.createStatement()) {
                st.execute("CREATE TABLE jync_kb_part_t (id BIGINT PRIMARY KEY,"
                        + " name VARCHAR(64))");
            }
            TableMeta meta = new TableMeta();
            meta.setName("jync_kb_part_t");
            ColumnMeta id = new ColumnMeta();
            id.setName("id");
            id.setJdbcType(Types.BIGINT);
            ColumnMeta name = new ColumnMeta();
            name.setName("name");
            name.setJdbcType(Types.VARCHAR);
            meta.setColumns(List.of(id, name));
            meta.setPrimaryKeys(List.of("id"));
            MetadataReader reader = mock(MetadataReader.class);
            when(reader.readTable(any(), anyString(), anyString())).thenReturn(meta);
            SyncConfig config = new SyncConfig();
            config.setTables(new LinkedHashSet<>(Set.of("jync_kb_part_t")));
            config.setObjectSelectionExplicit(true);
            config.setPgPlugin("syslogical_output");
            DatabaseConfig source = new DatabaseConfig();
            source.setType(DatabaseType.KINGBASE);
            source.setRole(ConnectionRole.SOURCE);
            source.setSchemaName("public");
            source.setName("kb-src");
            DatabaseConfig target = new DatabaseConfig();
            target.setType(DatabaseType.H2);
            target.setRole(ConnectionRole.TARGET);
            target.setName("h2-tgt");
            SyncContext ctx = SyncContext.builder()
                    .config(config)
                    .sourceConfig(source)
                    .targetConfig(target)
                    .targetDialect(new GenericSqlDialect())
                    .batchSize(100)
                    .sourceReader(reader)
                    .connectionProvider(cfg -> DriverManager.getConnection(h2Url, "sa", ""))
                    .build();
            SyncProperties properties = new SyncProperties();
            properties.getCdc().getPg().setGroupCommit(false);
            properties.getCdc().getPg().setBatchSize(100);
            properties.getCdc().setApplyBatchSize(100);
            CdcPositionStore positionStore = mock(CdcPositionStore.class);
            when(positionStore.flushDurably(anyLong())).thenReturn(true);
            DataSourceManager dsm = mock(DataSourceManager.class);
            SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
            when(lock.renew()).thenReturn(true);
            Project project = new Project();
            project.setId(1L);
            project.setName("kb-part-consumer");
            PgLogicalCdcConsumer consumer = new PgLogicalCdcConsumer(project, lock, ctx,
                    positionStore, mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                    mock(SyncStateWriter.class), dsm, new CdcRuntimeStats(), properties);
            try (Connection conn = admin()) {
                // Jync normally creates the publication before the slot; KingbaseES's
                // syslogical_output callback requires that order. Call the same
                // publication builder the consumer uses, then create the slot.
                java.lang.reflect.Method ensure = PgLogicalCdcConsumer.class.getDeclaredMethod(
                        "ensurePublication", Connection.class, String.class, SyncContext.class);
                ensure.setAccessible(true);
                ensure.invoke(consumer, conn, "jync_pub_1", ctx);
                try (ResultSet rs = conn.createStatement().executeQuery(
                        "SELECT tablename FROM pg_publication_tables"
                                + " WHERE pubname = 'jync_pub_1'")) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getString(1)).isEqualTo("jync_kb_part_t_p1");
                }
                try (Statement st = conn.createStatement()) {
                    st.execute("SELECT pg_create_logical_replication_slot('jync_1',"
                            + " 'syslogical_output')");
                    st.execute("INSERT INTO jync_kb_part_t VALUES (1, 'p1')");
                }
                consumer.refreshPartitionMap(conn);
                consumer.drain(conn, "jync_1");
            }
            try (Connection h2 = DriverManager.getConnection(h2Url, "sa", "");
                 Statement st = h2.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT id, name FROM jync_kb_part_t ORDER BY id")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1)).isEqualTo(1L);
                assertThat(rs.getString(2)).isEqualTo("p1");
                assertThat(rs.next()).isFalse();
            }
        } finally {
            cleanup();
            try (Connection h2 = DriverManager.getConnection(h2Url, "sa", "");
                 Statement st = h2.createStatement()) {
                st.execute("DROP ALL OBJECTS");
            } catch (SQLException ignored) {
                // Best effort.
            }
        }
    }
}
