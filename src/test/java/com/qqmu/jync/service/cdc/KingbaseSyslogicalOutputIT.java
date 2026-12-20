package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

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
import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.converter.KingbaseDialect;
import com.qqmu.jync.service.metadata.PostgresMetadataReader;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * Opt-in live verification of KingbaseES's own {@code syslogical_output} plugin (binary
 * protocol v1 + publications) and Jync's inherited-plugin resolution.
 *
 * <pre>
 * JYNC_KINGBASE_IT_URL=jdbc:kingbase8://localhost:54321/test \
 * JYNC_KINGBASE_IT_USER=system JYNC_KINGBASE_IT_PASSWORD=... \
 * mvn -q test -Dtest=KingbaseSyslogicalOutputIT
 * </pre>
 */
@EnabledIfEnvironmentVariable(named = "JYNC_KINGBASE_IT_URL", matches = ".+")
class KingbaseSyslogicalOutputIT {

    private static final String H2_URL =
            "jdbc:h2:mem:kb_syslogical_it;DB_CLOSE_DELAY=-1;CASE_INSENSITIVE_IDENTIFIERS=TRUE";

    private static Connection source() throws SQLException {
        return DriverManager.getConnection(System.getenv("JYNC_KINGBASE_IT_URL"),
                System.getenv("JYNC_KINGBASE_IT_USER"),
                System.getenv("JYNC_KINGBASE_IT_PASSWORD"));
    }

    private static Connection target() throws SQLException {
        return DriverManager.getConnection(H2_URL, "sa", "");
    }

    private static void cleanSource(Connection conn) {
        try (Statement st = conn.createStatement()) {
            for (String sql : new String[]{
                    "SELECT pg_drop_replication_slot('jync_1')",
                    "SELECT pg_drop_replication_slot('jync_2')",
                    "SELECT pg_drop_replication_slot('jync_sys_it_slot')",
                    "DROP PUBLICATION IF EXISTS jync_pub_1",
                    "DROP PUBLICATION IF EXISTS jync_sys_it_pub",
                    "DROP TABLE IF EXISTS t",
                    "DROP TABLE IF EXISTS jync_sys_t",
                    "DROP TABLE IF EXISTS jync_sys_u",
                    "DROP TABLE IF EXISTS jync_partial_t"}) {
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

    private static TableMeta ordersMeta() {
        ColumnMeta id = new ColumnMeta();
        id.setName("id");
        id.setJdbcType(Types.BIGINT);
        id.setTypeName("BIGINT");
        id.setPrimaryKey(true);
        ColumnMeta name = new ColumnMeta();
        name.setName("name");
        name.setJdbcType(Types.VARCHAR);
        name.setTypeName("VARCHAR");
        name.setSize(64);
        TableMeta meta = new TableMeta();
        meta.setName("t");
        meta.setColumns(List.of(id, name));
        meta.setPrimaryKeys(List.of("id"));
        return meta;
    }

    private static PgLogicalCdcConsumer consumer(MetadataReader reader) throws SQLException {
        SyncConfig config = new SyncConfig();
        config.setTables(new LinkedHashSet<>(Set.of("t")));
        config.setObjectSelectionExplicit(true);
        DatabaseConfig sourceConfig = new DatabaseConfig();
        sourceConfig.setType(DatabaseType.KINGBASE);
        sourceConfig.setRole(ConnectionRole.SOURCE);
        sourceConfig.setSchemaName("public");
        sourceConfig.setName("kb-src");
        DatabaseConfig targetConfig = new DatabaseConfig();
        targetConfig.setType(DatabaseType.H2);
        targetConfig.setRole(ConnectionRole.TARGET);
        targetConfig.setName("h2-tgt");

        SyncContext ctx = SyncContext.builder()
                .config(config)
                .sourceConfig(sourceConfig)
                .targetConfig(targetConfig)
                .targetDialect(new GenericSqlDialect())
                .batchSize(100)
                .sourceReader(reader)
                .connectionProvider(cfg -> target())
                .build();
        SyncProperties properties = new SyncProperties();
        properties.getCdc().getPg().setGroupCommit(false);
        properties.getCdc().getPg().setBatchSize(100);
        Project project = new Project();
        project.setId(1L);
        project.setName("kb-syslogical");
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.flushDurably(org.mockito.ArgumentMatchers.anyLong()))
                .thenReturn(true);
        DataSourceManager dsm = mock(DataSourceManager.class);
        when(dsm.getConnection(any())).thenAnswer(inv -> source());
        when(dsm.openFreshConnection(any())).thenAnswer(inv -> source());
        return new PgLogicalCdcConsumer(project,
                mock(SyncLockService.LockHandle.class), ctx, positionStore,
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), dsm, new CdcRuntimeStats(), properties);
    }

    @Test
    void binaryMessagesParseAndDrainAppliesRows() throws Exception {
        try (Connection conn = source(); Statement st = conn.createStatement()) {
            cleanSource(conn);
            st.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            st.execute("CREATE TABLE jync_sys_u (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            st.execute("CREATE PUBLICATION jync_pub_1 FOR TABLE t");
            st.execute("SELECT pg_create_logical_replication_slot('jync_1',"
                    + " 'syslogical_output')");
            st.execute("INSERT INTO t VALUES (1, 'hello'), (2, 'world')");
            st.execute("INSERT INTO jync_sys_u VALUES (1, 'hidden')");
            st.execute("UPDATE t SET name = 'updated' WHERE id = 1");
            st.execute("DELETE FROM t WHERE id = 2");

            // Direct parser check: the syslogical_output wire format must match the shared
            // pgoutput protocol v1 parser.
            List<PgTestDecodingParser.ParsedChange> parsed = new ArrayList<>();
            PgOutputParser parser = new PgOutputParser();
            try (PreparedStatement ps = conn.prepareStatement(
                    PgLogicalCdcConsumer.BINARY_PEEK_SQL)) {
                ps.setString(1, "jync_1");
                ps.setInt(2, 100);
                ps.setString(3, "jync_pub_1");
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        PgTestDecodingParser.SlotLine line = parser.parse(rs.getBytes(2));
                        if (line != null && line.change != null && !line.change.isSkipped()) {
                            parsed.add(line.change);
                        }
                    }
                }
            }
            assertThat(parsed).anySatisfy(change -> {
                assertThat(change.op).isEqualTo(PgTestDecodingParser.Op.INSERT);
                assertThat(change.qualifiedTable).isEqualTo("public.t");
                assertThat(change.row.get("id")).isEqualTo(1L);
                assertThat(change.row.get("name")).isEqualTo("hello");
            });
            assertThat(parsed).anySatisfy(change ->
                    assertThat(change.row.get("name")).isEqualTo("world"));
            assertThat(parsed).anySatisfy(change -> {
                assertThat(change.op).isEqualTo(PgTestDecodingParser.Op.UPDATE);
                assertThat(change.row.get("id")).isEqualTo(1L);
                assertThat(change.row.get("name")).isEqualTo("updated");
            });
            assertThat(parsed).anySatisfy(change -> {
                assertThat(change.op).isEqualTo(PgTestDecodingParser.Op.DELETE);
                assertThat(change.row.get("id")).isEqualTo(2L);
            });
            // Publication filtering is applied by syslogical_output on the server: the
            // unpublished table's change must never reach the parser.
            assertThat(parsed).noneSatisfy(change ->
                    assertThat(change.qualifiedTable).isEqualTo("public.jync_sys_u"));

            // Inventory: inherited Kingbase plugin resolution sees the existing
            // syslogical_output slot.
            MetadataReader reader = mock(MetadataReader.class);
            when(reader.readTable(any(), anyString(), anyString()))
                    .thenReturn(ordersMeta());
            PgLogicalCdcConsumer consumer = consumer(reader);
            consumer.resolvePluginIfNeeded(conn, "jync_1");
            assertThat(consumer.decodingPlugin()).isEqualTo("syslogical_output");
            assertThat(consumer.binaryOutput()).isTrue();

            // The first direct parser pass advanced nothing (peek); drain now applies and
            // advances the slot through the real consumer binary path.
            try (Connection h2 = target(); Statement hst = h2.createStatement()) {
                hst.execute("DROP ALL OBJECTS");
                hst.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            }
            conn.setAutoCommit(true);
            consumer.drain(conn, "jync_1");
            try (Connection h2 = target(); Statement hst = h2.createStatement();
                 ResultSet rs = hst.executeQuery("SELECT COUNT(*), MAX(name) FROM t")) {
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(1);
                assertThat(rs.getString(2)).isEqualTo("updated");
            }
        } finally {
            try (Connection conn = source()) {
                cleanSource(conn);
            }
            try (Connection h2 = target(); Statement st = h2.createStatement()) {
                st.execute("DROP ALL OBJECTS");
            }
            // Release the cached pool-free connection held nowhere; nothing to close.
        }
    }

    @Test
    void freshKingbaseProjectProbesAndSelectsSyslogicalOutput() throws Exception {
        try (Connection conn = source(); Statement st = conn.createStatement()) {
            cleanSource(conn);
            st.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            MetadataReader reader = mock(MetadataReader.class);
            when(reader.readTable(any(), anyString(), anyString()))
                    .thenReturn(ordersMeta());
            // No existing slot: a fresh Kingbase project picks syslogical_output on this
            // kernel (probe creates and drops a throwaway slot).
            PgLogicalCdcConsumer fresh = consumer(reader);
            fresh.resolvePluginIfNeeded(conn, "jync_1");
            assertThat(fresh.decodingPlugin()).isEqualTo("syslogical_output");
            assertThat(fresh.binaryOutput()).isTrue();

            // The readiness probe must accept this KingbaseES source through its own
            // syslogical_output plugin (this kernel does not ship test_decoding).
            CdcProbeResult probe = new PgLogicalReplicationCdcProbe().probe(conn, List.of());
            assertThat(probe.failures()).isEmpty();
        } finally {
            try (Connection conn = source()) {
                cleanSource(conn);
            }
        }
    }
    @Test
    void partialUniqueIndexPredicateIsReadAndRecreatedOnKingbase() throws Exception {
        try (Connection conn = source(); Statement st = conn.createStatement()) {
            cleanSource(conn);
            st.execute("CREATE TABLE jync_partial_t (id BIGINT PRIMARY KEY,"
                    + " apply_id BIGINT, deleted BOOLEAN)");
            st.execute("CREATE UNIQUE INDEX jync_partial_uq ON jync_partial_t (apply_id)"
                    + " WHERE deleted = false");

            PostgresMetadataReader metadata = new PostgresMetadataReader();
            IndexMeta index = metadata.readTable(conn, "public", "jync_partial_t")
                    .secondaryIndexes().stream()
                    .filter(i -> i.getName().equalsIgnoreCase("jync_partial_uq"))
                    .findFirst().orElseThrow();
            assertThat(index.isUnique()).isTrue();
            assertThat(index.getPredicate()).isNotBlank().contains("deleted");

            String ddl = new KingbaseDialect().getCreateIndexSql(index, "public",
                    "jync_partial_t");
            assertThat(ddl).contains("WHERE").contains("deleted");

            // Drop and recreate through Jync's generated DDL: the WHERE predicate must
            // survive rather than becoming a stricter full unique index.
            st.execute("DROP INDEX jync_partial_uq");
            st.execute(ddl);
            IndexMeta recreated = metadata.readTable(conn, "public", "jync_partial_t")
                    .secondaryIndexes().stream()
                    .filter(i -> i.isUnique() && i.getColumns().stream()
                            .anyMatch(c -> c.equalsIgnoreCase("apply_id")))
                    .findFirst().orElseThrow();
            assertThat(recreated.getPredicate()).isNotBlank().contains("deleted");
        } finally {
            try (Connection conn = source()) {
                cleanSource(conn);
            }
        }
    }

    @Test
    void kingbaseSystemExtensionObjectsAreFilteredFromMetadata() throws Exception {
        try (Connection conn = source()) {
            PostgresMetadataReader metadata = new PostgresMetadataReader();
            List<String> views = metadata.listViewNames(conn, "public");
            List<String> routines = metadata.listProcedureNames(conn, "public");
            assertThat(views).doesNotContain("sys_stat_statements",
                    "sys_stat_statements_all");
            assertThat(routines).doesNotContain("sys_stat_statements",
                    "sys_stat_statements_all", "sys_stat_statements_reset",
                    "sys_stat_statements_limit_len");

            // A config saved before this filter (or created by selecting all objects)
            // still lists them: the metadata pass must skip them and mark them unreadable
            // so change detection never mistakes the skip for a source DROP.
            DatabaseMeta pass = metadata.readAll(conn, "public", List.of(),
                    List.of("sys_stat_statements", "sys_stat_statements_all"),
                    List.of("sys_stat_statements_reset"), true, true);
            assertThat(pass.getViews()).isEmpty();
            assertThat(pass.getProcedures()).isEmpty();
            assertThat(pass.getUnreadableViews())
                    .contains("SYS_STAT_STATEMENTS", "SYS_STAT_STATEMENTS_ALL");
            assertThat(pass.getUnreadableProcedures())
                    .contains("SYS_STAT_STATEMENTS_RESET");
        }
    }

    @Test
    void kingbaseSyslogicalBackendIsRecycledBeforeThePluginCallbackListOverflows()
            throws Exception {
        try (Connection conn = source(); Statement st = conn.createStatement()) {
            cleanSource(conn);
            st.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            st.execute("CREATE PUBLICATION jync_pub_1 FOR TABLE t");
            st.execute("SELECT pg_create_logical_replication_slot('jync_1',"
                    + " 'syslogical_output')");
            try (PreparedStatement ins = conn.prepareStatement(
                    "INSERT INTO t VALUES (?, ?)")) {
                for (int i = 0; i < 650; i++) {
                    ins.setLong(1, i);
                    ins.setString(2, "row-" + i);
                    ins.executeUpdate();
                }
            }
        }
        try (Connection h2 = target(); Statement st = h2.createStatement()) {
            st.execute("DROP ALL OBJECTS");
            st.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        }
        MetadataReader reader = mock(MetadataReader.class);
        when(reader.readTable(any(), anyString(), anyString())).thenReturn(ordersMeta());
        PgLogicalCdcConsumer consumer = consumer(reader);
        try (Connection probe = source()) {
            consumer.resolvePluginIfNeeded(probe, "jync_1");
        }
        try {
            Connection first = consumer.syslogicalSourceConnection();
            boolean recycled = false;
            for (int cycle = 0; cycle < 40; cycle++) {
                Connection current = consumer.syslogicalSourceConnection();
                if (current != first) {
                    recycled = true;
                }
                consumer.drain(current, "jync_1");
                try (Connection h2 = target(); Statement st = h2.createStatement();
                     ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM t")) {
                    rs.next();
                    if (rs.getInt(1) == 650) {
                        break;
                    }
                }
            }
            // The first backend handled six peeks and stopped cleanly before KingbaseES's
            // relcache callback list overflowed; the next cycle gets a fresh backend.
            assertThat(recycled).isTrue();
            assertThat(first.isClosed()).isTrue();
        } finally {
            consumer.closeSyslogicalSource();
            try (Connection c = source()) {
                cleanSource(c);
            }
        }
        try (Connection h2 = target(); Statement st = h2.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM t")) {
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(650);
        }
    }

}
