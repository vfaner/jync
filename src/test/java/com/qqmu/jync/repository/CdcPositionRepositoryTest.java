package com.qqmu.jync.repository;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.context.annotation.Import;

import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.service.cdc.CdcPositionStore;

@DataJpaTest
@Import(CdcPositionStore.class)
class CdcPositionRepositoryTest {

    @Autowired
    private CdcPositionRepository repository;

    @Autowired
    private CdcPositionStore store;

    @Test
    void recordBaselineStartCreatesRowWithBaselinePending() {
        CdcPosition saved = store.recordBaselineStart(7L, "mysql-bin.000003", 12345L, null, 612007L);
        assertThat(saved.getId()).isNotNull();
        assertThat(saved.isBaselineDone()).isFalse();
        assertThat(saved.getServerId()).isEqualTo(612007L);

        Optional<CdcPosition> found = store.find(7L);
        assertThat(found).isPresent();
        assertThat(found.get().getBinlogFile()).isEqualTo("mysql-bin.000003");
        assertThat(found.get().getBinlogPos()).isEqualTo(12345L);
        assertThat(found.get().getGtidSet()).isNull();
    }

    @Test
    void recordBaselineStartIsIdempotentUpsertPerProject() {
        store.recordBaselineStart(9L, "mysql-bin.000001", 4L, null, 612009L);
        CdcPosition second = store.recordBaselineStart(9L, "mysql-bin.000002", 88L, "uuid:1-5", 612009L);
        assertThat(repository.findAll().stream().filter(p -> p.getProjectId().equals(9L)).count())
                .isEqualTo(1);
        assertThat(second.getBinlogFile()).isEqualTo("mysql-bin.000002");
        assertThat(second.getGtidSet()).isEqualTo("uuid:1-5");
        assertThat(second.isBaselineDone()).isFalse();
    }

    @Test
    void markBaselineDoneAndAdvancePersist() {
        store.recordBaselineStart(11L, "mysql-bin.000001", 4L, "uuid:1-2", 612011L);
        store.markBaselineDone(11L, "JSON|jync:11:");
        store.advance(11L, "mysql-bin.000001", 900L, "uuid:1-9");

        CdcPosition pos = store.find(11L).orElseThrow();
        assertThat(pos.isBaselineDone()).isTrue();
        assertThat(pos.getBinlogPos()).isEqualTo(900L);
        assertThat(pos.getGtidSet()).isEqualTo("uuid:1-9");
        assertThat(pos.getProjectionSignature()).isEqualTo("JSON|jync:11:");
    }

    @Test
    void aNewBaselineKeepsTheOldSignatureUntilACacheBaselineCompletes() {
        // The signature describes the keys that are in Redis NOW, and an anchored-but-not-done
        // baseline has not rewritten them yet. Dropping it at the start lost the only record of
        // their type whenever the load failed or was stopped, so a later value-format change
        // reached the keys unannounced (WRONGTYPE). Only a completed cache baseline replaces
        // the signature — with the contract it actually wrote.
        store.recordBaselineStart(15L, "mysql-bin.000001", 4L, null, 612015L);
        store.markBaselineDone(15L, "JSON|jync:15:");

        store.recordBaselineStart(15L, "mysql-bin.000002", 8L, null, 612015L);

        CdcPosition restarted = store.find(15L).orElseThrow();
        assertThat(restarted.isBaselineDone()).isFalse();
        assertThat(restarted.getProjectionSignature()).isEqualTo("JSON|jync:15:");

        // A database baseline completes through the no-argument variant: it must leave the
        // Redis contract alone, because that baseline never touched the cache.
        store.markBaselineDone(15L);
        assertThat(store.find(15L).orElseThrow().getProjectionSignature())
                .isEqualTo("JSON|jync:15:");
    }

    @Test
    void baselineScopeAndPerTableAnchorsPersistAcrossStoreCalls() {
        store.recordBaselineStart(41L, "mysql-bin.000001", 4L, null, 612041L);
        store.markBaselineDoneWithTables(41L, java.util.Set.of("orders", "customers"));
        store.recordTableBaselineAnchors(41L,
                java.util.Map.of("orders", "mysql-bin.000001:900"));
        store.recordTableBaselineAnchors(41L,
                java.util.Map.of("new_orders", "mysql-bin.000001:1200"));

        CdcPosition pos = store.find(41L).orElseThrow();
        assertThat(pos.baselineTableNames()).containsExactlyInAnyOrder("orders", "customers");
        assertThat(pos.baselineAnchorMap())
                .containsEntry("orders", "mysql-bin.000001:900")
                .containsEntry("NEW_ORDERS", "mysql-bin.000001:1200");

        store.updateBaselineTableScope(41L, java.util.Set.of("orders"));
        CdcPosition pruned = store.find(41L).orElseThrow();
        assertThat(pruned.baselineTableNames()).containsExactly("orders");
        assertThat(pruned.baselineAnchorMap()).containsOnlyKeys("orders");

        // A fresh project-wide baseline clears the targeted floors and scope.
        store.recordBaselineStart(41L, "mysql-bin.000002", 4L, null, 612041L);
        CdcPosition reset = store.find(41L).orElseThrow();
        assertThat(reset.hasBaselineTableScope()).isFalse();
        assertThat(reset.baselineAnchorMap()).isEmpty();
    }

    @Test
    void externalAllTablesSentinelDoesNotBecomeAPermanentBaselineScope() {
        store.adoptExternalBaseline(42L, null, null, null, null, "0/16B6C50", null,
                java.util.Set.of(CdcPosition.EXTERNAL_ALL_TABLES));
        CdcPosition found = store.find(42L).orElseThrow();
        assertThat(found.externalBaselineIsAllTables()).isTrue();
        assertThat(found.hasBaselineTableScope()).isFalse();
        assertThat(found.baselineCoversAllTables()).isFalse();
    }

    @Test
    void advanceWithoutRowIsIgnored() {
        store.advance(404L, "mysql-bin.000009", 1L, null); // must not throw
        assertThat(store.find(404L)).isEmpty();
    }

    @Test
    void deleteRemovesRow() {
        store.recordBaselineStart(13L, "mysql-bin.000001", 4L, null, 612013L);
        store.delete(13L);
        assertThat(store.find(13L)).isEmpty();
    }

    // —— v1.6.0 LogMiner SCN variants ——

    @Test
    void recordBaselineStartScnCreatesRowWithoutBinlogColumns() {
        CdcPosition saved = store.recordBaselineStartScn(21L, 2_100_000L);
        assertThat(saved.getId()).isNotNull();
        assertThat(saved.isBaselineDone()).isFalse();
        assertThat(saved.getScn()).isEqualTo(2_100_000L);
        // The two strategies carry their own columns — binlog fields stay untouched.
        assertThat(saved.getBinlogFile()).isNull();
        assertThat(saved.getBinlogPos()).isNull();
        assertThat(saved.getGtidSet()).isNull();
        assertThat(saved.getServerId()).isNull();
    }

    @Test
    void advanceScnUpdatesRowAndWarnsWhenMissing() {
        store.recordBaselineStartScn(7L, 1_234_567L);
        store.markBaselineDone(7L);
        store.advanceScn(7L, 1_234_999L);

        CdcPosition pos = store.find(7L).orElseThrow();
        assertThat(pos.getScn()).isEqualTo(1_234_999L);
        assertThat(pos.isBaselineDone()).isTrue();
        // Advance on a deleted row logs WARN but never throws (same contract as advance()).
        store.delete(7L);
        store.advanceScn(7L, 1_235_000L);
    }

    @Test
    void binlogAndScnColumnsCoexistWithoutPollution() {
        // A project recorded via binlog must not leak into the SCN column, and vice versa.
        store.recordBaselineStart(31L, "mysql-bin.000001", 100L, null, 612031L);
        assertThat(store.find(31L).orElseThrow().getScn()).isNull();

        store.recordBaselineStartScn(32L, 5_000_000L);
        CdcPosition scnPos = store.find(32L).orElseThrow();
        assertThat(scnPos.getBinlogFile()).isNull();
        assertThat(scnPos.getServerId()).isNull();
    }
}
