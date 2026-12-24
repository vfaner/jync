package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.monitor.CursorStrategy;

/**
 * Covers the guard against a stored cursor the active strategy cannot parse.
 *
 * <p>A null cursor means "start over" and is safe. A cursor that is present but unreadable —
 * a full-compare fingerprint surviving a switch to identity, or a corrupted value — used to
 * slip into the window predicate as {@code > NULL}: zero rows are read, yet the cycle still
 * advanced the cursor to the watermark, skipping the undelivered range forever. The recovery
 * is to treat it like no cursor at all and re-establish one via a full load.
 */
class DataSyncServiceCursorRecoveryTest {

    private static final CursorStrategy IDENTITY =
            CursorStrategy.identity("ID", Types.BIGINT, "numeric primary key");

    private Connection source;
    private Connection target;
    private SyncProperties properties;
    private DataSyncService service;
    private SyncContext ctx;
    private TableMeta table;

    @BeforeEach
    void setUp() throws SQLException {
        source = DriverManager.getConnection("jdbc:h2:mem:cursor_src;DB_CLOSE_DELAY=-1", "sa", "");
        target = DriverManager.getConnection("jdbc:h2:mem:cursor_tgt;DB_CLOSE_DELAY=-1", "sa", "");
        exec(source, "CREATE TABLE ITEMS (ID BIGINT PRIMARY KEY, NAME VARCHAR(50))");
        exec(target, "CREATE TABLE ITEMS (ID BIGINT PRIMARY KEY, NAME VARCHAR(50))");

        properties = new SyncProperties();
        service = new DataSyncService(properties);
        table = new TableMeta();
        table.setName("ITEMS");
        ctx = SyncContext.builder()
                .config(new SyncConfig())
                .sourceDialect(new GenericSqlDialect())
                .targetDialect(new GenericSqlDialect())
                .batchSize(50)
                .build();
    }

    @AfterEach
    void tearDown() throws SQLException {
        exec(source, "DROP ALL OBJECTS");
        exec(target, "DROP ALL OBJECTS");
        source.close();
        target.close();
    }

    @Test
    void anUnreadableCursorTriggersAFullReloadInsteadOfSkippingTheTable() throws SQLException {
        insert(source, 1, 2, 3);

        SyncProgress progress = new SyncProgress();
        progress.setInitialLoadDone(true);
        // The fingerprint a full-compare strategy stores, surviving a switch to identity.
        progress.setLastSyncValue("fc:2");

        DataSyncService.TableSyncResult result =
                service.syncTable(source, target, table, IDENTITY, progress, ctx);

        assertThat(result.isSuccess()).isTrue();
        assertThat(result.isInitialLoad()).isTrue();
        // The undelivered rows arrive instead of being skipped...
        assertThat(count()).isEqualTo(3);
        // ...and the new cursor is one the identity strategy can actually read.
        assertThat(result.getNewCursorValue()).isEqualTo("3");
    }

    @Test
    void anyGarbageCursorRecoversTheSameWay() throws SQLException {
        insert(source, 1, 2);

        SyncProgress progress = new SyncProgress();
        progress.setInitialLoadDone(true);
        progress.setLastSyncValue("not-a-number");

        DataSyncService.TableSyncResult result =
                service.syncTable(source, target, table, IDENTITY, progress, ctx);

        assertThat(result.isSuccess()).isTrue();
        assertThat(result.isInitialLoad()).isTrue();
        assertThat(count()).isEqualTo(2);
        assertThat(result.getNewCursorValue()).isEqualTo("2");
    }

    @Test
    void aReadableCursorStillSyncsOnlyTheNewWindow() throws SQLException {
        // The recovery must not over-trigger: a parseable cursor keeps incremental semantics,
        // otherwise every cycle would degrade into a full reload.
        insert(source, 1, 2, 3);
        insert(target, 1);

        SyncProgress progress = new SyncProgress();
        progress.setInitialLoadDone(true);
        progress.setLastSyncValue("1");

        DataSyncService.TableSyncResult result =
                service.syncTable(source, target, table, IDENTITY, progress, ctx);

        assertThat(result.isSuccess()).isTrue();
        assertThat(result.isInitialLoad()).isFalse();
        assertThat(result.getRowsWritten()).isEqualTo(2);
        assertThat(count()).isEqualTo(3);
        assertThat(result.getNewCursorValue()).isEqualTo("3");
    }

    /**
     * The cursor column is entirely NULL: the full load seeds the target but stores no
     * cursor. Without the marker this state looks like "never loaded" forever — a keyed
     * table re-upserts itself on every poll, and a keyless one is refused every cycle.
     */
    @Test
    void aTableWhoseCursorColumnIsAllNullStillDeliversNullRowsByBoundedPkScan()
            throws SQLException {
        exec(source, "ALTER TABLE ITEMS ADD UPDATED TIMESTAMP");
        exec(target, "ALTER TABLE ITEMS ADD UPDATED TIMESTAMP");
        exec(source, "INSERT INTO ITEMS VALUES (1, 'a', NULL), (2, 'b', NULL), (3, 'c', NULL)");
        exec(target, "INSERT INTO ITEMS VALUES (1, 'a', NULL), (2, 'b', NULL), (3, 'c', NULL)");
        CursorStrategy byUpdated = CursorStrategy.timestamp("UPDATED", Types.TIMESTAMP,
                "nullable updated timestamp");

        SyncProgress progress = new SyncProgress();
        progress.setInitialLoadDone(true);
        progress.setLastSyncValue(null);
        progress.setFullLoadWithoutCursor(true);

        DataSyncService.TableSyncResult result =
                service.syncTable(source, target, keyedItems(), byUpdated, progress, ctx);

        assertThat(result.isSuccess()).isTrue();
        assertThat(result.isInitialLoad()).isFalse();
        assertThat(result.isSkipped()).isFalse();
        assertThat(result.getRowsWritten()).isEqualTo(3);
        assertThat(result.getNewCursorValue()).isNull();

        // A newly inserted NULL-cursor row is delivered on the next cycle through the
        // pk-range branch, without replaying the rows already covered by the full scan.
        exec(source, "INSERT INTO ITEMS VALUES (4, 'd', NULL)");
        DataSyncService.TableSyncResult next =
                service.syncTable(source, target, keyedItems(), byUpdated, progress, ctx);
        assertThat(next.isSuccess()).isTrue();
        assertThat(next.getRowsWritten()).isEqualTo(1);
        assertThat(count()).isEqualTo(4);
    }

    /** A keyless table in the same state used to fail every cycle ("target holds rows"). */
    @Test
    void aKeylessTableWithAnAllNullCursorIsSkippedInsteadOfFailingEveryCycle()
            throws SQLException {
        exec(source, "CREATE TABLE KEYLESS (ID BIGINT, NAME VARCHAR(50), UPDATED TIMESTAMP)");
        exec(target, "CREATE TABLE KEYLESS (ID BIGINT, NAME VARCHAR(50), UPDATED TIMESTAMP)");
        exec(source, "INSERT INTO KEYLESS VALUES (1, 'a', NULL)");
        exec(target, "INSERT INTO KEYLESS VALUES (1, 'a', NULL)");
        TableMeta keyless = new TableMeta();
        keyless.setName("KEYLESS");
        keyless.getColumns().add(column("ID", Types.BIGINT));
        keyless.getColumns().add(column("NAME", Types.VARCHAR));
        keyless.getColumns().add(column("UPDATED", Types.TIMESTAMP));
        CursorStrategy byUpdated = CursorStrategy.timestamp("UPDATED", Types.TIMESTAMP,
                "nullable updated timestamp");

        SyncProgress progress = new SyncProgress();
        progress.setInitialLoadDone(true);
        progress.setFullLoadWithoutCursor(true);

        DataSyncService.TableSyncResult result =
                service.syncTable(source, target, keyless, byUpdated, progress, ctx);

        assertThat(result.isSuccess()).isTrue();
        assertThat(result.isSkipped()).isTrue();
        assertThat(result.getError()).isNull();
        assertThat(result.isDeletionSyncStillValid()).isTrue();
    }

    /**
     * A keyless table cannot be reloaded while the marker is set (the target holds the seeded
     * rows and a re-insert would duplicate them). It must idle with the remedy in the reason,
     * not fall back into the permanent "target already holds rows" error.
     */
    @Test
    void aKeylessTableWithCursorValuesStillIdlesInsteadOfFailing() throws SQLException {
        exec(source, "CREATE TABLE KEYLESS2 (ID BIGINT, UPDATED TIMESTAMP)");
        exec(target, "CREATE TABLE KEYLESS2 (ID BIGINT, UPDATED TIMESTAMP)");
        exec(source, "INSERT INTO KEYLESS2 VALUES (1, TIMESTAMP '2026-01-01 00:00:00')");
        exec(target, "INSERT INTO KEYLESS2 VALUES (1, NULL)");
        TableMeta keyless = new TableMeta();
        keyless.setName("KEYLESS2");
        keyless.getColumns().add(column("ID", Types.BIGINT));
        keyless.getColumns().add(column("UPDATED", Types.TIMESTAMP));
        CursorStrategy byUpdated = CursorStrategy.timestamp("UPDATED", Types.TIMESTAMP, "t");

        SyncProgress progress = new SyncProgress();
        progress.setInitialLoadDone(true);
        progress.setFullLoadWithoutCursor(true);

        DataSyncService.TableSyncResult result =
                service.syncTable(source, target, keyless, byUpdated, progress, ctx);

        assertThat(result.isSuccess()).isTrue();
        assertThat(result.isSkipped()).isTrue();
        assertThat(result.getSkipReason()).contains("reset the cursor");
        assertThat(result.getError()).isNull();
    }

    /** Once the column gains a value the stored null cursor reloads and re-establishes it. */
    @Test
    void aTableThatGainsCursorValuesReloadsOnceAndResumes() throws SQLException {
        exec(source, "ALTER TABLE ITEMS ADD UPDATED TIMESTAMP");
        exec(target, "ALTER TABLE ITEMS ADD UPDATED TIMESTAMP");
        exec(source, "INSERT INTO ITEMS VALUES (1, 'row1', TIMESTAMP '2026-01-01 00:00:00')");
        exec(target, "INSERT INTO ITEMS VALUES (1, 'row1', NULL)");
        CursorStrategy byUpdated = CursorStrategy.timestamp("UPDATED", Types.TIMESTAMP,
                "nullable updated timestamp");

        SyncProgress progress = new SyncProgress();
        progress.setInitialLoadDone(true);
        progress.setLastSyncValue(null);
        progress.setFullLoadWithoutCursor(true);

        DataSyncService.TableSyncResult result =
                service.syncTable(source, target, keyedItems(), byUpdated, progress, ctx);

        assertThat(result.isSuccess()).isTrue();
        assertThat(result.isInitialLoad()).isTrue();
        assertThat(result.getNewCursorValue()).isNotNull();
        assertThat(count()).isEqualTo(1);
    }

    /**
     * A cursor column that is permanently NULL must not make every poll re-read every such
     * row. Between the periodic full NULL rescans, only NULL rows with a primary key above
     * the last covered key are read — so a new NULL row arrives next poll, while an UPDATE
     * to an already-delivered NULL row waits for the rescan.
     */
    @Test
    void nullCursorRowsAreTargetedBetweenPeriodicFullRescans() throws SQLException {
        exec(source, "ALTER TABLE ITEMS ADD UPDATED TIMESTAMP");
        exec(target, "ALTER TABLE ITEMS ADD UPDATED TIMESTAMP");
        exec(source, "INSERT INTO ITEMS VALUES"
                + " (1, 'a', TIMESTAMP '2026-01-01 00:00:01'),"
                + " (2, 'b', TIMESTAMP '2026-01-01 00:00:02'),"
                + " (3, 'c', NULL)");
        CursorStrategy byUpdated = CursorStrategy.timestamp("UPDATED", Types.TIMESTAMP,
                "nullable updated timestamp");
        TableMeta keyed = keyedItems();
        keyed.column("UPDATED").orElseThrow().setNullable(true);

        SyncProgress progress = new SyncProgress();
        progress.setInitialLoadDone(true);
        progress.setLastSyncValue("2026-01-01 00:00:00");

        DataSyncService.TableSyncResult first =
                service.syncTable(source, target, keyed, byUpdated, progress, ctx);
        assertThat(first.isSuccess()).isTrue();
        assertThat(targetName(3)).isEqualTo("c");
        progress.setLastSyncValue(first.getNewCursorValue());

        // An UPDATE whose cursor stays NULL, plus a new NULL row with a higher key.
        exec(source, "UPDATE ITEMS SET NAME = 'c2' WHERE ID = 3");
        exec(source, "INSERT INTO ITEMS VALUES (4, 'd', NULL)");

        DataSyncService.TableSyncResult second =
                service.syncTable(source, target, keyed, byUpdated, progress, ctx);
        assertThat(second.isSuccess()).isTrue();
        assertThat(targetName(4)).as("new NULL row delivered by the PK bound")
                .isEqualTo("d");
        assertThat(targetName(3)).as("old NULL row waits for the periodic rescan")
                .isEqualTo("c");

        // The next window after the refresh interval is a full NULL rescan.
        properties.setNullCursorRefreshMs(0);
        progress.setLastSyncValue(second.getNewCursorValue());
        service.syncTable(source, target, keyed, byUpdated, progress, ctx);
        assertThat(targetName(3)).isEqualTo("c2");
    }

    /**
     * A NULL-cursor row must still arrive when the cursor watermark has not moved at all
     * (the range window is empty). Numeric identity watermarks are not rewound by the
     * safety margin, so this is the common shape for a quiet table.
     */
    @Test
    void aNewNullCursorRowArrivesEvenWhenTheWatermarkHasNotMoved() throws SQLException {
        exec(source, "ALTER TABLE ITEMS ADD SEQ BIGINT");
        exec(target, "ALTER TABLE ITEMS ADD SEQ BIGINT");
        exec(source, "INSERT INTO ITEMS VALUES"
                + " (1, 'a', 10), (2, 'b', 20), (3, 'c', NULL)");
        TableMeta withSeq = new TableMeta();
        withSeq.setName("ITEMS");
        withSeq.getColumns().add(column("ID", Types.BIGINT));
        withSeq.getColumns().add(column("NAME", Types.VARCHAR));
        com.qqmu.jync.dto.meta.ColumnMeta seq = column("SEQ", Types.BIGINT);
        seq.setNullable(true);
        withSeq.getColumns().add(seq);
        withSeq.getPrimaryKeys().add("ID");
        CursorStrategy bySeq = CursorStrategy.identity("SEQ", Types.BIGINT,
                "nullable numeric cursor");

        SyncProgress progress = new SyncProgress();
        progress.setInitialLoadDone(true);
        progress.setLastSyncValue("0");

        DataSyncService.TableSyncResult first =
                service.syncTable(source, target, withSeq, bySeq, progress, ctx);
        assertThat(first.isSuccess()).isTrue();
        assertThat(targetName(3)).isEqualTo("c");
        progress.setLastSyncValue(first.getNewCursorValue());

        // MAX(SEQ) is still 20: the range window is empty, only the NULL branch can help.
        exec(source, "INSERT INTO ITEMS VALUES (4, 'd', NULL)");

        DataSyncService.TableSyncResult second =
                service.syncTable(source, target, withSeq, bySeq, progress, ctx);
        assertThat(second.isSuccess()).isTrue();
        assertThat(targetName(4)).isEqualTo("d");
        assertThat(second.getNewCursorValue()).isNull();
    }

    @Test
    void compositePrimaryKeyNullCursorRescanIsThrottledBetweenRefreshes() throws SQLException {
        exec(source, "CREATE TABLE PAIRS (K1 BIGINT, K2 BIGINT, NAME VARCHAR(50),"
                + " UPDATED TIMESTAMP, PRIMARY KEY (K1, K2))");
        exec(target, "CREATE TABLE PAIRS (K1 BIGINT, K2 BIGINT, NAME VARCHAR(50),"
                + " UPDATED TIMESTAMP, PRIMARY KEY (K1, K2))");
        exec(source, "INSERT INTO PAIRS VALUES"
                + " (1, 1, 'a', TIMESTAMP '2026-01-01 00:00:01'),"
                + " (2, 1, 'b', NULL)");
        TableMeta pairs = new TableMeta();
        pairs.setName("PAIRS");
        pairs.getColumns().add(column("K1", Types.BIGINT));
        pairs.getColumns().add(column("K2", Types.BIGINT));
        pairs.getColumns().add(column("NAME", Types.VARCHAR));
        com.qqmu.jync.dto.meta.ColumnMeta updated = column("UPDATED", Types.TIMESTAMP);
        updated.setNullable(true);
        pairs.getColumns().add(updated);
        pairs.setPrimaryKeys(new java.util.ArrayList<>(java.util.List.of("K1", "K2")));
        CursorStrategy byUpdated = CursorStrategy.timestamp("UPDATED", Types.TIMESTAMP,
                "nullable updated timestamp");

        SyncProgress progress = new SyncProgress();
        DataSyncService.TableSyncResult seed =
                service.syncTable(source, target, pairs, byUpdated, progress, ctx);
        assertThat(seed.isSuccess()).isTrue();
        progress.setInitialLoadDone(true);
        progress.setLastSyncValue(seed.getNewCursorValue());

        // First incremental poll establishes the NULL-scan state.
        DataSyncService.TableSyncResult first =
                service.syncTable(source, target, pairs, byUpdated, progress, ctx);
        assertThat(first.isSuccess()).isTrue();
        progress.setLastSyncValue(first.getNewCursorValue());

        exec(source, "UPDATE PAIRS SET NAME = 'b2' WHERE K1 = 2");
        DataSyncService.TableSyncResult throttled =
                service.syncTable(source, target, pairs, byUpdated, progress, ctx);
        assertThat(throttled.isSuccess()).isTrue();
        assertThat(pairName(2)).as("full NULL rescan waits for the refresh interval")
                .isEqualTo("b");

        properties.setNullCursorRefreshMs(0);
        progress.setLastSyncValue(throttled.getNewCursorValue());
        service.syncTable(source, target, pairs, byUpdated, progress, ctx);
        assertThat(pairName(2)).isEqualTo("b2");
    }

    private String pairName(long k1) throws SQLException {
        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT NAME FROM PAIRS WHERE K1 = " + k1)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private static TableMeta keyedItems() {
        TableMeta meta = new TableMeta();
        meta.setName("ITEMS");
        meta.getColumns().add(column("ID", Types.BIGINT));
        meta.getColumns().add(column("NAME", Types.VARCHAR));
        meta.getColumns().add(column("UPDATED", Types.TIMESTAMP));
        meta.getPrimaryKeys().add("ID");
        return meta;
    }

    private static com.qqmu.jync.dto.meta.ColumnMeta column(String name, int jdbcType) {
        com.qqmu.jync.dto.meta.ColumnMeta column = new com.qqmu.jync.dto.meta.ColumnMeta();
        column.setName(name);
        column.setJdbcType(jdbcType);
        return column;
    }

    private String targetName(long id) throws SQLException {
        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT NAME FROM ITEMS WHERE ID = " + id)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private long count() throws SQLException {
        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM ITEMS")) {
            return rs.next() ? rs.getLong(1) : -1;
        }
    }

    private void insert(Connection conn, long... ids) throws SQLException {
        for (long id : ids) {
            exec(conn, "INSERT INTO ITEMS VALUES (" + id + ", 'row" + id + "')");
        }
    }

    private void exec(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }
}
