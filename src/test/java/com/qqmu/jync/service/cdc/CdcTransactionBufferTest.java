package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;

/**
 * One source transaction's folded rows, shared by the Oracle and PostgreSQL engines. The
 * folding rule is the MySQL handler's: a row's net effect is its LAST image, applied as
 * either an upsert or a delete, never both.
 */
class CdcTransactionBufferTest {

    private static CdcTableBinding binding(String table) {
        TableMeta meta = new TableMeta();
        meta.setName(table);
        ColumnMeta id = new ColumnMeta();
        id.setName("id");
        id.setJdbcType(Types.BIGINT);
        id.setPrimaryKey(true);
        ColumnMeta name = new ColumnMeta();
        name.setName("name");
        name.setJdbcType(Types.VARCHAR);
        meta.getColumns().add(id);
        meta.getColumns().add(name);
        meta.getPrimaryKeys().add("id");
        return CdcTableBinding.of("APP", table, meta, table + "_dst", null);
    }

    private static Map<String, Object> row(long id, String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        return row;
    }

    @Test
    void beforeImageKeepsTheFirstUpdateAndStaysAbsentForInsertOrDeleteSequences() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.trackBefore(true);
        tx.upsert(orders, row(1L, "after-1"), row(1L, "before-1"));
        tx.upsert(orders, row(1L, "after-2"), row(1L, "before-2"));
        tx.upsert(orders, row(2L, "inserted"));
        tx.upsert(orders, row(2L, "updated"), row(2L, "before-insert"));
        tx.delete(orders, row(3L, "deleted"));
        tx.upsert(orders, row(3L, "reinserted"), row(3L, "before-delete"));

        assertThat(tx.beforeFor(orders, row(1L, "after-2")))
                .containsEntry("name", "before-1");
        assertThat(tx.beforeFor(orders, row(2L, "updated"))).isNull();
        assertThat(tx.beforeFor(orders, row(3L, "reinserted"))).isNull();

        CdcTransactionBuffer copy = tx.copy();
        assertThat(copy.beforeFor(orders, row(1L, "after-2")))
                .containsEntry("name", "before-1");

        CdcTransactionBuffer first = new CdcTransactionBuffer();
        first.trackBefore(true);
        first.upsert(orders, row(4L, "a"), row(4L, "first-before"));
        CdcTransactionBuffer second = new CdcTransactionBuffer();
        second.trackBefore(true);
        second.upsert(orders, row(4L, "b"), row(4L, "second-before"));
        CdcTransactionBuffer group = new CdcTransactionBuffer();
        group.mergeFrom(first);
        group.mergeFrom(second);
        assertThat(group.beforeFor(orders, row(4L, "b")))
                .containsEntry("name", "first-before");
    }

    @Test
    void beforeImagesAreChargedAndDiscardedBytesIncludeThem() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.trackBefore(true);
        tx.trackBudget(new CdcTransactionBudget(0, 100_000));
        tx.upsert(orders, row(1L, "after-1"), row(1L, "b".repeat(100)));
        CdcTransactionBuffer snapshot = tx.copy();
        Map<String, Object> secondBefore = row(2L, "c".repeat(100));
        tx.upsert(orders, row(2L, "after-2"), secondBefore);

        long[] discarded = tx.discardedAgainst(snapshot);

        assertThat(discarded[0]).isEqualTo(1L);
        assertThat(discarded[1]).isGreaterThan(
                CdcTransactionBudget.estimateBytes(secondBefore));
        tx.restoreFrom(snapshot);
        assertThat(tx.beforeFor(orders, row(2L, "after-2"))).isNull();
        assertThat(tx.beforeFor(orders, row(1L, "after-1")))
                .containsEntry("name", "b".repeat(100));
    }

    @Test
    void restoringASavepointWithoutRechargeDoesNotTripOnBeforeImages() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.trackBefore(true);
        Map<String, Object> before = row(1L, "b".repeat(100));
        Map<String, Object> later = row(2L, "c".repeat(100));
        long limit = CdcTransactionBudget.estimateBytes(before);
        CdcTransactionBudget budget = new CdcTransactionBudget(0, limit);
        tx.trackBudget(budget);
        tx.upsert(orders, row(1L, "after"), before);
        CdcTransactionBuffer snapshot = tx.copy();

        // A delete releases the before image; the next row fills the byte budget again so
        // charging the snapshot's before image a second time would exceed the limit even
        // though the rollback is about to restore the saved counters.
        tx.delete(orders, row(1L, "gone"));
        budget.add(later);

        assertThatThrownBy(() -> tx.restoreFrom(snapshot, true))
                .isInstanceOf(CdcTransactionBudget.CdcTransactionTooLargeException.class);
        tx.restoreFrom(snapshot, false);
        assertThat(tx.beforeFor(orders, row(1L, "after")))
                .containsEntry("name", "b".repeat(100));
    }

    @Test
    void truncateDropsEarlierRowsAndKeepsLaterOperations() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.trackBefore(true);
        tx.upsert(orders, row(1L, "before-truncate"), row(1L, "old"));
        tx.delete(orders, row(2L, "deleted"));
        tx.truncate(orders, true);
        tx.upsert(orders, row(3L, "after-truncate"));

        assertThat(tx.truncates()).containsEntry(orders, true);
        assertThat(tx.fullUpserts().get(orders)).hasSize(1);
        assertThat(tx.fullUpserts().get(orders).get(0)).containsEntry("id", 3L);
        assertThat(tx.deletes()).isEmpty();
        assertThat(tx.beforeFor(orders, row(3L, "after-truncate"))).isNull();
        assertThat(tx.isEmpty()).isFalse();

        CdcTransactionBuffer copy = tx.copy();
        assertThat(copy.truncates()).containsEntry(orders, true);
        tx.clear();
        assertThat(tx.isEmpty()).isTrue();
        assertThat(tx.truncates()).isEmpty();
    }

    @Test
    void mergingATruncatingTransactionClearsEarlierGroupRows() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer first = new CdcTransactionBuffer();
        first.upsert(orders, row(1L, "old"));
        CdcTransactionBuffer second = new CdcTransactionBuffer();
        second.truncate(orders, false);
        second.upsert(orders, row(2L, "new"));
        CdcTransactionBuffer group = new CdcTransactionBuffer();
        group.mergeFrom(first);
        group.mergeFrom(second);

        assertThat(group.truncates()).containsEntry(orders, false);
        assertThat(group.fullUpserts().get(orders)).hasSize(1);
        assertThat(group.fullUpserts().get(orders).get(0)).containsEntry("id", 2L);
    }

    @Test
    void deletingAKeyReleasesItsBeforeImageByteCharge() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.trackBefore(true);
        tx.trackBudget(new CdcTransactionBudget(0, 300));

        tx.upsert(orders, row(1L, "a"), row(1L, "x".repeat(60)));
        tx.delete(orders, row(1L, "gone"));
        tx.upsert(orders, row(2L, "b"), row(2L, "y".repeat(60)));

        assertThat(tx.beforeFor(orders, row(2L, "b")))
                .containsEntry("name", "y".repeat(60));
    }

    @Test
    void beforeImageBytesCanTripTheByteBudget() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.trackBefore(true);
        tx.trackBudget(new CdcTransactionBudget(0, 120));

        assertThatThrownBy(() -> tx.upsert(orders, row(1L, "after"),
                row(1L, "x".repeat(100))))
                .isInstanceOf(CdcTransactionBudget.CdcTransactionTooLargeException.class);
    }

    @Test
    void rebindMovesDeleteBeforeReservationSoLaterUpdateOmitsBefore() {
        CdcTableBinding before = binding("orders");
        CdcTableBinding after = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.trackBefore(true);

        tx.delete(before, row(1L, "gone"));
        tx.rebind(before, after);
        tx.upsert(after, row(1L, "updated"), row(1L, "old"));

        assertThat(tx.beforeFor(after, row(1L, "updated"))).isNull();
        assertThat(tx.upserts().get(after)).extracting(r -> r.get("name"))
                .containsExactly("updated");
    }

    @Test
    void mergingALaterDeleteKeepsTheNetDelete() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer first = new CdcTransactionBuffer();
        first.upsert(orders, row(1L, "was here"));
        CdcTransactionBuffer second = new CdcTransactionBuffer();
        second.delete(orders, row(1L, "gone"));

        CdcTransactionBuffer group = new CdcTransactionBuffer();
        group.mergeFrom(first);
        group.mergeFrom(second);

        assertThat(group.deletes().get(orders)).extracting(r -> r.get("id"))
                .containsExactly(1L);
        assertThat(group.upserts()).doesNotContainKey(orders);
    }

    @Test
    void mergingALaterUpsertResurrectsAnEarlierDelete() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer first = new CdcTransactionBuffer();
        first.delete(orders, row(1L, "gone"));
        CdcTransactionBuffer second = new CdcTransactionBuffer();
        second.upsert(orders, row(1L, "back"));

        CdcTransactionBuffer group = new CdcTransactionBuffer();
        group.mergeFrom(first);
        group.mergeFrom(second);

        assertThat(group.upserts().get(orders)).extracting(r -> r.get("name"))
                .containsExactly("back");
        assertThat(group.deletes()).doesNotContainKey(orders);
    }

    @Test
    void anUpsertCancelsABufferedDeleteOfTheSameKey() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.delete(orders, row(1L, "gone"));
        tx.upsert(orders, row(1L, "back"));

        assertThat(tx.upserts().get(orders)).extracting(r -> r.get("name"))
                .containsExactly("back");
        assertThat(tx.deletes()).doesNotContainKey(orders);
    }

    @Test
    void aDeleteCancelsABufferedUpsertOfTheSameKey() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.upsert(orders, row(1L, "was here"));
        tx.delete(orders, row(1L, "gone"));

        assertThat(tx.deletes().get(orders)).extracting(r -> r.get("id"))
                .containsExactly(1L);
        assertThat(tx.upserts()).doesNotContainKey(orders);
    }

    @Test
    void theSameKeyWrittenTwiceKeepsOnlyTheLastImage() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.upsert(orders, row(1L, "first"));
        tx.upsert(orders, row(1L, "last"));

        assertThat(tx.upserts().get(orders)).hasSize(1);
        assertThat(tx.upserts().get(orders).get(0)).containsEntry("name", "last");
    }

    @Test
    void netOrderIsTheOrderOfEachKeysLastOccurrence() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.upsert(orders, row(1L, "a"));
        tx.upsert(orders, row(2L, "b"));
        tx.upsert(orders, row(1L, "a2"));

        assertThat(tx.upserts().get(orders)).extracting(r -> r.get("id"))
                .containsExactly(2L, 1L);
    }

    @Test
    void bindingsAreFoldedIndependently() {
        CdcTableBinding orders = binding("orders");
        CdcTableBinding items = binding("items");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.upsert(orders, row(1L, "o"));
        tx.upsert(items, row(1L, "i"));

        assertThat(tx.upserts().keySet()).containsExactly(orders, items);
    }

    @Test
    void emptinessAndSizeCoverBothDirections() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        assertThat(tx.isEmpty()).isTrue();
        assertThat(tx.size()).isZero();

        tx.delete(orders, row(1L, "gone"));
        assertThat(tx.isEmpty()).isFalse();
        assertThat(tx.size()).isEqualTo(1);

        tx.clear();
        assertThat(tx.isEmpty()).isTrue();
        assertThat(tx.upserts()).isEmpty();
        assertThat(tx.deletes()).isEmpty();
    }

    @Test
    void aBindingWithNoRowsOfOneDirectionIsAbsentFromThatMap() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.upsert(orders, row(1L, "only"));

        assertThat(tx.upserts().get(orders)).hasSize(1);
        assertThat(tx.deletes()).doesNotContainKey(orders);
        assertThat(tx.upserts().get(orders)).isInstanceOf(List.class);
    }

    // —— v1.9.0 YStream: SAVEPOINT / ROLLBACK TO SAVEPOINT ——

    @Test
    void aCopyIsIndependentOfTheBufferItWasTakenFrom() {
        // YStream 是唯一携带 SAVEPOINT 的流:回滚到保存点要把缓冲退回到快照时刻。
        // 折叠缓冲无法"撤销"最后一次覆盖,只能整份快照。
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.upsert(orders, row(1L, "before"));

        CdcTransactionBuffer snapshot = tx.copy();
        tx.upsert(orders, row(1L, "after"));
        tx.upsert(orders, row(2L, "new"));

        assertThat(snapshot.upserts().get(orders)).hasSize(1);
        assertThat(snapshot.upserts().get(orders).get(0)).containsEntry("name", "before");
        assertThat(snapshot.size()).isEqualTo(1);
        assertThat(tx.size()).isEqualTo(2);
    }

    @Test
    void restoringFromASnapshotDiscardsEverythingBufferedAfterIt() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.upsert(orders, row(1L, "before"));
        CdcTransactionBuffer snapshot = tx.copy();

        tx.upsert(orders, row(1L, "after"));
        tx.delete(orders, row(2L, "gone"));
        tx.restoreFrom(snapshot);

        assertThat(tx.size()).isEqualTo(1);
        assertThat(tx.upserts().get(orders).get(0)).containsEntry("name", "before");
        assertThat(tx.deletes()).isEmpty();
    }

    @Test
    void restoringFromAnEmptySnapshotEmptiesTheBuffer() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer snapshot = new CdcTransactionBuffer();
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.upsert(orders, row(1L, "after"));

        tx.restoreFrom(snapshot);

        assertThat(tx.isEmpty()).isTrue();
    }

    @Test
    void theSnapshotItselfSurvivesTheRestore() {
        // ROLLBACK TO SAVEPOINT 不弹出保存点:同一个保存点可以再回滚一次。
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.upsert(orders, row(1L, "before"));
        CdcTransactionBuffer snapshot = tx.copy();

        tx.upsert(orders, row(1L, "after-1"));
        tx.restoreFrom(snapshot);
        tx.upsert(orders, row(1L, "after-2"));
        tx.restoreFrom(snapshot);

        assertThat(tx.upserts().get(orders).get(0)).containsEntry("name", "before");
    }

    // —— 绑定刷新后的重新归属 ——

    @Test
    void rebindMovesPartialUpsertsToTheRefreshedBinding() {
        CdcTableBinding stale = binding("orders");
        CdcTableBinding refreshed = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.partialUpsert(stale, partialRow(1L, "stale"));

        tx.rebind(stale, refreshed);

        assertThat(tx.partialUpserts()).doesNotContainKey(stale);
        assertThat(tx.partialUpserts().get(refreshed)).hasSize(1);
        assertThat(tx.partialUpserts().get(refreshed).get(0))
                .containsEntry("name", "stale");
    }

    @Test
    void aNewerFullImageUnderTheRefreshedBindingWinsOverTheStalePartial() {
        CdcTableBinding stale = binding("orders");
        CdcTableBinding refreshed = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.partialUpsert(stale, partialRow(1L, "stale"));
        tx.upsert(refreshed, row(1L, "fresh"));

        tx.rebind(stale, refreshed);

        assertThat(tx.fullUpserts().get(refreshed)).hasSize(1);
        assertThat(tx.fullUpserts().get(refreshed).get(0)).containsEntry("name", "fresh");
        // Applying the stale partial after the full image would revert the column.
        assertThat(tx.partialUpserts()).doesNotContainKey(refreshed);
    }


    @Test
    void aFullImageKeepsItsOriginalBindingAcrossARefresh() {
        CdcTableBinding stale = binding("orders");
        CdcTableBinding refreshed = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.upsert(stale, row(1L, "old-column-set"));

        tx.rebind(stale, refreshed);

        // A full image buffered before an ADD COLUMN lacks the new column; moving it to the
        // refreshed binding would bind that column as NULL.
        assertThat(tx.fullUpserts().get(stale)).hasSize(1);
        assertThat(tx.fullUpserts()).doesNotContainKey(refreshed);
    }

    // —— 部分行(未变化的 TOAST 列不在流里) ——

    private static Map<String, Object> partialRow(long id, String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        return row;
    }

    @Test
    void aPartialRowStaysUpdateOnlyUntilAFullImageArrives() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.partialUpsert(orders, partialRow(1L, "first"));

        assertThat(tx.partialUpserts().get(orders)).hasSize(1);
        assertThat(tx.fullUpserts()).doesNotContainKey(orders);

        // Two partials of one key merge; the last value wins.
        tx.partialUpsert(orders, partialRow(1L, "second"));
        assertThat(tx.partialUpserts().get(orders)).hasSize(1);
        assertThat(tx.partialUpserts().get(orders).get(0)).containsEntry("name", "second");

        // A full image supplies the missing columns: the entry becomes a normal upsert.
        tx.upsert(orders, row(1L, "full"));
        assertThat(tx.partialUpserts()).doesNotContainKey(orders);
        assertThat(tx.fullUpserts().get(orders)).hasSize(1);
        assertThat(tx.fullUpserts().get(orders).get(0)).containsEntry("name", "full");
    }

    @Test
    void aPartialAfterAFullImageMergesItsColumnsIntoTheFullRow() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.upsert(orders, row(1L, "full"));
        tx.partialUpsert(orders, partialRow(1L, "refined"));

        assertThat(tx.partialUpserts()).doesNotContainKey(orders);
        assertThat(tx.fullUpserts().get(orders)).hasSize(1);
        assertThat(tx.fullUpserts().get(orders).get(0)).containsEntry("name", "refined");
    }

    @Test
    void aDeleteAfterAPartialRowRemovesIt() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.partialUpsert(orders, partialRow(1L, "x"));
        tx.delete(orders, row(1L, "gone"));

        assertThat(tx.upserts()).doesNotContainKey(orders);
        assertThat(tx.partialUpserts()).doesNotContainKey(orders);
        assertThat(tx.deletes().get(orders)).extracting(r -> r.get("id"))
                .containsExactly(1L);
    }

    @Test
    void aSnapshotRestoresPartialMarksToo() {
        CdcTableBinding orders = binding("orders");
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.partialUpsert(orders, partialRow(1L, "partial"));
        CdcTransactionBuffer snapshot = tx.copy();

        tx.upsert(orders, row(1L, "full"));
        assertThat(tx.partialUpserts()).doesNotContainKey(orders);

        tx.restoreFrom(snapshot);
        assertThat(tx.partialUpserts().get(orders)).hasSize(1);
        assertThat(tx.partialUpserts().get(orders).get(0)).containsEntry("name", "partial");
    }
}
