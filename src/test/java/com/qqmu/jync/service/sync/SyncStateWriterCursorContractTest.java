package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Types;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import tools.jackson.databind.ObjectMapper;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.repository.SyncProgressRepository;
import com.qqmu.jync.service.metadata.MetadataSnapshotService;
import com.qqmu.jync.service.monitor.CursorStrategy;

/**
 * The cursor-row handoff between an audit repair and the cursor advance that follows it in the
 * same cycle.
 *
 * <p>Every {@link SyncStateWriter} call commits in its own {@code REQUIRES_NEW} transaction, so
 * the entity a cycle carries between calls is detached, and {@code save()} merges it into a
 * fresh persistence context whose version is bumped at commit. A caller that keeps its own
 * reference after such a write therefore holds a stale version — which is exactly what made a
 * mid-run target truncate explode with {@code StaleObjectStateException}: the row-count audit
 * cleared the cursor (committing version N+1) and the cycle later advanced the cursor with its
 * version-N instance.
 *
 * <p>The contract pinned here: {@code clearCursor} hands back the instance to continue with,
 * and continuing with the caller's old reference fails the optimistic lock. The writer is
 * imported as a real bean so the calls run through the transactional proxy — committed
 * {@code REQUIRES_NEW} transactions and Spring's exception translation, same as production.
 */
@DataJpaTest
@Import({SyncStateWriter.class, MetadataSnapshotService.class})
class SyncStateWriterCursorContractTest {

    /** MetadataSnapshotService wants a mapper; the JPA slice does not provide one. */
    @TestConfiguration
    static class Json {
        @Bean
        ObjectMapper objectMapper() {
            return new ObjectMapper();
        }
    }

    @Autowired private SyncStateWriter writer;
    @Autowired private SyncProgressRepository progressRepository;
    @Autowired private com.qqmu.jync.repository.ChunkCheckpointRepository checkpoints;
    @Autowired private PlatformTransactionManager transactionManager;

    private TransactionTemplate requiresNew;

    @BeforeEach
    void setUp() {
        requiresNew = new TransactionTemplate(transactionManager);
        requiresNew.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    /**
     * Seeds a cursor the way a completed cycle would — in its own committed transaction — and
     * returns the detached row a fresh cycle then loads, mirroring
     * {@code SyncEngine.syncOneTable}'s opening call.
     */
    private SyncProgress seededProgress(long projectId, String table, String cursorValue) {
        writer.loadOrCreateProgress(projectId, table);
        requiresNew.executeWithoutResult(status -> {
            SyncProgress p = progressRepository
                    .findByProjectIdAndObjectTypeAndObjectName(projectId, ObjectType.TABLE, table)
                    .orElseThrow(IllegalStateException::new);
            p.setLastSyncValue(cursorValue);
            p.setInitialLoadDone(true);
            progressRepository.save(p);
        });
        return writer.loadOrCreateProgress(projectId, table);
    }

    private SyncProgress reload(long projectId, String table) {
        SyncProgress row = requiresNew.execute(status -> progressRepository
                .findByProjectIdAndObjectTypeAndObjectName(projectId, ObjectType.TABLE, table)
                .orElseThrow(IllegalStateException::new));
        return row;
    }

    /**
     * The fixed cycle: audit repair clears the cursor, the full reload runs, and the advance
     * afterwards uses the instance {@code clearCursor} returned. No exception, and the row ends
     * up advanced with the cursor still cleared (the reload produced no new cursor value).
     */
    @Test
    void advancingWithTheInstanceClearCursorReturnsCommitsCleanly() {
        SyncProgress progress = seededProgress(901L, "orders", "41");

        SyncProgress cleared = writer.clearCursor(progress);
        assertThat(cleared).isNotNull();

        assertThatCode(() -> writer.advanceCursor(cleared,
                new DataSyncService.TableSyncResult(),
                CursorStrategy.identity("id", Types.INTEGER, "test")))
                .doesNotThrowAnyException();

        SyncProgress row = reload(901L, "orders");
        assertThat(row.getLastSyncValue()).isNull();
        assertThat(row.getCursorColumn()).isEqualTo("id");
        assertThat(row.getCursorStrategy()).isEqualTo("IDENTITY");
        assertThat(row.getInitialLoadDone()).isTrue();
    }

    /**
     * A full load that produced no cursor leaves no usable position — including a stale
     * unparseable fingerprint it was recovering from. The row must record that state, or the
     * next cycle mistakes it for "never loaded" and re-runs the whole load every poll.
     */
    @Test
    void aCursorlessFullLoadClearsAStaleCursorAndMarksTheRow() {
        SyncProgress progress = seededProgress(904L, "orders", "fc:2");
        DataSyncService.TableSyncResult fullLoad = new DataSyncService.TableSyncResult();
        fullLoad.setInitialLoad(true);

        writer.advanceCursor(progress, fullLoad,
                CursorStrategy.identity("id", Types.INTEGER, "test"));

        SyncProgress row = reload(904L, "orders");
        assertThat(row.getLastSyncValue()).isNull();
        assertThat(row.getFullLoadWithoutCursor()).isTrue();
    }

    /** The operator's reload request must clear the marker, or the idle skip swallows it. */
    @Test
    void clearingACursorReArmsTheReload() {
        seededProgress(905L, "orders", null);
        requiresNew.executeWithoutResult(status -> {
            SyncProgress row = progressRepository
                    .findByProjectIdAndObjectTypeAndObjectName(905L, ObjectType.TABLE, "orders")
                    .orElseThrow(IllegalStateException::new);
            row.setFullLoadWithoutCursor(true);
            progressRepository.save(row);
        });
        SyncProgress seeded = writer.loadOrCreateProgress(905L, "orders");

        writer.clearCursor(seeded);

        assertThat(reload(905L, "orders").getFullLoadWithoutCursor()).isFalse();
    }

    /**
     * The bug the return value exists to prevent: ignore what {@code clearCursor} saved,
     * advance with the instance the caller already held, and the optimistic lock rejects the
     * write. {@link SyncEngine} treats this as recoverable — reload the row, advance once more —
     * but the failure itself must stay loud enough for that path to trigger.
     */
    @Test
    void advancingWithTheCallersStaleInstanceFailsTheOptimisticLock() {
        SyncProgress progress = seededProgress(902L, "orders", "41");

        writer.clearCursor(progress); // return value deliberately ignored

        assertThatThrownBy(() -> writer.advanceCursor(progress,
                new DataSyncService.TableSyncResult(),
                CursorStrategy.identity("id", Types.INTEGER, "test")))
                .isInstanceOf(OptimisticLockingFailureException.class);
    }

    /**
     * The table-scoped variant used when a table's cursor column changes: that table loses
     * its watermark while the others keep theirs, and {@code initialLoadDone} stays set so
     * the reload it triggers does not also re-arm {@code truncateBeforeInitialLoad}. A table
     * with no progress row yet is a no-op rather than a failure.
     */
    @Test
    void theTableScopedClearRebaselinesOnlyThatTable() {
        seededProgress(904L, "orders", "41");
        seededProgress(904L, "customers", "77");

        writer.clearCursor(904L, "orders");
        writer.clearCursor(904L, "not_synced_yet");

        assertThat(reload(904L, "orders").getLastSyncValue()).isNull();
        assertThat(reload(904L, "orders").getInitialLoadDone()).isTrue();
        assertThat(reload(904L, "customers").getLastSyncValue()).isEqualTo("77");
    }

    /**
     * The resume verdict (task book A1's UI signal) is decided by full-load cycles only:
     * recorded when the result carries one, preserved when a later incremental cycle does not.
     */
    @Test
    void theResumeVerdictOfAFullLoadIsRecordedAndIncrementalCyclesLeaveItAlone() {
        SyncProgress progress = seededProgress(903L, "orders", "41");

        DataSyncService.TableSyncResult fullLoad = new DataSyncService.TableSyncResult();
        fullLoad.setResumableLoad(false);
        writer.advanceCursor(progress, fullLoad,
                CursorStrategy.identity("id", Types.INTEGER, "test"));
        assertThat(reload(903L, "orders").getResumableLoad()).isFalse();

        SyncProgress fresh = writer.loadOrCreateProgress(903L, "orders");
        writer.advanceCursor(fresh, new DataSyncService.TableSyncResult(),
                CursorStrategy.identity("id", Types.INTEGER, "test"));
        // The incremental result decided nothing; the recorded verdict must survive.
        assertThat(reload(903L, "orders").getResumableLoad()).isFalse();
    }

    /**
     * A cursor reset must also drop the table's chunk checkpoints. They carry the OLD
     * cursor column's watermark; resuming the PK ranges is harmless, but writing that
     * stale watermark back as the new cursor would silently skip every row below it.
     */
    @Test
    void aCursorResetDropsTheTablesChunkCheckpoints() {
        SyncProgress progress = seededProgress(905L, "orders", "41");
        requiresNew.executeWithoutResult(status -> checkpoints.save(
                new com.qqmu.jync.model.ChunkCheckpoint(
                        905L, "orders", 0, 2, "[41]", 2000,
                        com.qqmu.jync.model.ChunkCheckpoint.STATUS_CHUNK)));
        assertThat(checkpoints.findByProjectIdAndTableName(905L, "orders")).isNotEmpty();

        writer.clearCursor(progress);

        assertThat(checkpoints.findByProjectIdAndTableName(905L, "orders")).isEmpty();
    }
}
