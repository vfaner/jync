package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.CdcPosition;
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
 * DM {@code RLOG_APPEND_LOGIC=1} compatibility: UPDATE redo has the key and changed
 * columns only. On a direct JDBC target Jync applies those as partial updates so the
 * untouched target columns keep their previous values; a missing target row or a moved
 * key still falls back to skip-and-count.
 */
class LogMinerDmPartialUpdateTest {

    private static final String H2_URL =
            "jdbc:h2:mem:lm_dm_partial;DB_CLOSE_DELAY=-1;CASE_INSENSITIVE_IDENTIFIERS=TRUE";

    private Connection source;
    private CdcPositionStore positionStore;
    private DataSourceManager dataSourceManager;
    private SyncTaskStore taskStore;
    private SyncStateWriter stateWriter;
    private SyncProperties properties;
    private CdcRuntimeStats stats;
    private final AtomicInteger cycle = new AtomicInteger();

    @BeforeEach
    void setUp() throws SQLException {
        try (Connection c = h2conn(); Statement st = c.createStatement()) {
            st.execute("CREATE TABLE dict (id BIGINT PRIMARY KEY, name VARCHAR(100),"
                    + " note VARCHAR(100))");
            st.execute("INSERT INTO dict VALUES (1, 'old', 'keep')");
        }
        source = mock(Connection.class);
        Statement probeStmt = mock(Statement.class);
        ResultSet emptyRs = mock(ResultSet.class);
        when(emptyRs.next()).thenReturn(false);
        when(probeStmt.executeQuery(anyString())).thenReturn(emptyRs);
        when(source.createStatement()).thenReturn(probeStmt);

        positionStore = mock(CdcPositionStore.class);
        CdcPosition anchored = new CdcPosition();
        anchored.setProjectId(1L);
        anchored.setScn(1_000L);
        anchored.setBaselineDone(true);
        when(positionStore.find(1L)).thenReturn(Optional.of(anchored));

        dataSourceManager = mock(DataSourceManager.class);
        when(dataSourceManager.getConnection(any())).thenReturn(source);

        taskStore = mock(SyncTaskStore.class);
        stateWriter = mock(SyncStateWriter.class);
        stats = new CdcRuntimeStats();
        properties = new SyncProperties();
        properties.getCdc().setReconnectBackoffMs(1L);
        properties.getCdc().setReconnectBackoffMaxMs(1L);
        properties.getCdc().getLogminer().setIdlePollMs(1);
    }

    @AfterEach
    void tearDown() throws SQLException {
        try (Connection c = h2conn(); Statement st = c.createStatement()) {
            st.execute("DROP ALL OBJECTS");
        }
    }

    @Test
    void dmRlogOneAppliesPartialUpdateAndKeepsUnchangedColumn() throws Exception {
        LogMinerCdcConsumer consumer = newConsumer(singleUpdateSession(
                "update \"SRC\".\"DICT\" set \"NAME\" = 'new' where \"ID\" = 1;"),
                new SyncConfig(), boundedLock(2));

        consumer.run();

        assertThat(row(1)).containsExactly(1L, "new", "keep");
        assertThat(stats.getSkippedMissingLob()).isZero();
        verify(taskStore, never()).recordCdcFailure(anyLong(), anyString());
    }

    @Test
    void dmRlogOneCountsPartialUpdateWhoseTargetRowIsMissing() throws Exception {
        LogMinerCdcConsumer consumer = newConsumer(singleUpdateSession(
                "update \"SRC\".\"DICT\" set \"NAME\" = 'new' where \"ID\" = 2;"),
                new SyncConfig(), boundedLock(2));

        consumer.run();

        assertThat(targetRowCount()).isEqualTo(1);
        assertThat(stats.getSkippedMissingLob()).isEqualTo(1);
        assertThat(stats.missingLobByTable()).containsEntry("SRC.DICT", 1L);
    }

    @Test
    void dmRlogOneSkipsAPrimaryKeyMoveInsteadOfPartialUpdating() throws Exception {
        LogMinerCdcConsumer consumer = newConsumer(singleUpdateSession(
                "update \"SRC\".\"DICT\" set \"ID\" = 2, \"NAME\" = 'new' where \"ID\" = 1;"),
                new SyncConfig(), boundedLock(2));

        consumer.run();

        assertThat(row(1)).containsExactly(1L, "old", "keep");
        assertThat(targetRowCount()).isEqualTo(1);
        assertThat(stats.getSkippedMissingLob()).isEqualTo(1);
    }

    @Test
    void aNonDmSessionDialectDoesNotUsePartialUpdates() throws Exception {
        LogMinerCdcConsumer consumer = newConsumer(singleUpdateSessionOracle(
                "update \"SRC\".\"DICT\" set \"NAME\" = 'new' where \"ID\" = 1;"),
                new SyncConfig(), boundedLock(2));

        consumer.run();

        assertThat(row(1)).containsExactly(1L, "old", "keep");
        assertThat(stats.getSkippedMissingLob()).isEqualTo(1);
    }

    @Test
    void fanoutTargetKeepsTheOldSkipBehaviour() throws Exception {
        SyncConfig config = new SyncConfig();
        config.setFanoutTargetDbIds(List.of(9L));
        LogMinerCdcConsumer consumer = newConsumer(singleUpdateSession(
                "update \"SRC\".\"DICT\" set \"NAME\" = 'new' where \"ID\" = 1;"),
                config, boundedLock(2));

        consumer.run();

        assertThat(row(1)).containsExactly(1L, "old", "keep");
        assertThat(stats.getSkippedMissingLob()).isEqualTo(1);
    }

    // --- fixtures -------------------------------------------------------------------

    private LogMinerCdcConsumer newConsumer(LogMinerSession session, SyncConfig config,
                                            SyncLockService.LockHandle lock)
            throws SQLException {
        MetadataReader reader = mock(MetadataReader.class);
        when(reader.readTable(any(), anyString(), anyString())).thenReturn(dictMeta());
        DatabaseConfig sourceConfig = new DatabaseConfig();
        sourceConfig.setType(DatabaseType.DM);
        SyncContext ctx = SyncContext.builder()
                .config(config)
                .sourceConfig(sourceConfig)
                .targetDialect(new GenericSqlDialect())
                .batchSize(100)
                .sourceReader(reader)
                .connectionProvider(cfg -> h2conn())
                .build();
        Project p = new Project();
        p.setId(1L);
        p.setName("lm-dm-partial");
        LogMinerSessionFactory factory = (c, s, b) -> session;
        return new LogMinerCdcConsumer(p, lock, ctx, positionStore,
                mock(CdcBaselineService.class), taskStore, stateWriter, dataSourceManager,
                stats, properties, factory);
    }

    private LogMinerSession singleUpdateSession(String redo) {
        int n = cycle.get() + 1;
        LogMinerSession.Row row = new LogMinerSession.Row("rs", 1_000L + n, "UPDATE",
                "SRC", "DICT", redo, new Timestamp(System.currentTimeMillis()), 0);
        return new LogMinerSession(null, 1_000L, 1_000L, null, null, DmLogMinerDialect.INSTANCE) {
            private boolean consumed;

            @Override
            public List<LogMinerSession.Row> nextBatch() {
                if (consumed) {
                    return Collections.emptyList();
                }
                consumed = true;
                return Collections.singletonList(row);
            }

            @Override
            public long highWaterScn() {
                return 1_000L + n;
            }

            @Override
            public void close() {
            }
        };
    }

    private LogMinerSession singleUpdateSessionOracle(String redo) {
        int n = cycle.get() + 1;
        LogMinerSession.Row row = new LogMinerSession.Row("rs", 1_000L + n, "UPDATE",
                "SRC", "DICT", redo, new Timestamp(System.currentTimeMillis()), 0);
        return new LogMinerSession(null, 1_000L, 1_000L, null, null) {
            private boolean consumed;

            @Override
            public List<LogMinerSession.Row> nextBatch() {
                if (consumed) {
                    return Collections.emptyList();
                }
                consumed = true;
                return Collections.singletonList(row);
            }

            @Override
            public long highWaterScn() {
                return 1_000L + n;
            }

            @Override
            public void close() {
            }
        };
    }

    private TableMeta dictMeta() {
        TableMeta meta = new TableMeta();
        meta.setName("dict");
        meta.getColumns().add(column("ID", Types.BIGINT, true));
        meta.getColumns().add(column("NAME", Types.VARCHAR, false));
        meta.getColumns().add(column("NOTE", Types.VARCHAR, false));
        meta.getPrimaryKeys().add("ID");
        return meta;
    }

    private static ColumnMeta column(String name, int jdbcType, boolean pk) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setJdbcType(jdbcType);
        column.setPrimaryKey(pk);
        return column;
    }

    private static SyncLockService.LockHandle boundedLock(int grants) {
        AtomicInteger remaining = new AtomicInteger(grants);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenAnswer(inv -> remaining.decrementAndGet() >= 0);
        return lock;
    }

    private static Connection h2conn() throws SQLException {
        return DriverManager.getConnection(H2_URL, "sa", "");
    }

    private int targetRowCount() throws SQLException {
        try (Connection c = h2conn();
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM dict")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private List<Object> row(long id) throws SQLException {
        try (Connection c = h2conn();
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, name, note FROM dict WHERE id = " + id)) {
            if (!rs.next()) {
                return List.of();
            }
            return List.of(rs.getLong(1), rs.getString(2), rs.getString(3));
        }
    }
}
