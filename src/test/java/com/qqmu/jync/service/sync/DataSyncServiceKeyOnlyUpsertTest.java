package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;

/**
 * openGauss/GaussDB 的 ON DUPLICATE KEY UPDATE 不能给主键赋值，所有列都是主键的表必须
 * 改走 update-then-insert 模拟；识别「主键覆盖全部列」时大小写不敏感。
 */
class DataSyncServiceKeyOnlyUpsertTest {

    @Test
    void aKeyThatCoversEveryColumnIsRecognised() {
        assertThat(DataSyncService.coversAllColumns(List.of("ID"), List.of("id"))).isTrue();
        assertThat(DataSyncService.coversAllColumns(
                List.of("id", "name"), List.of("ID", "NAME"))).isTrue();
    }

    @Test
    void aKeyThatLeavesAStandardColumnOutIsNotKeyOnly() {
        assertThat(DataSyncService.coversAllColumns(List.of("id"), List.of("id", "name")))
                .isFalse();
        assertThat(DataSyncService.coversAllColumns(List.of("id", "name"), List.of("id")))
                .isFalse();
        assertThat(DataSyncService.coversAllColumns(List.of(), List.of("id"))).isFalse();
    }
}
