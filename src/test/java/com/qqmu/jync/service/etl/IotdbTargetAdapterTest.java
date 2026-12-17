package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlWriteMode;

class IotdbTargetAdapterTest {

    @Test
    void onlyAppendIsSupportedForIotdbTargets() {
        assertThat(IotdbTargetAdapter.supportsWriteMode(EtlWriteMode.APPEND)).isTrue();
        assertThat(IotdbTargetAdapter.supportsWriteMode(EtlWriteMode.UPSERT)).isFalse();
        assertThat(IotdbTargetAdapter.supportsWriteMode(EtlWriteMode.OVERWRITE)).isFalse();
        assertThat(IotdbTargetAdapter.supportsWriteMode(EtlWriteMode.RANGE_OVERWRITE)).isFalse();

        assertThatThrownBy(() -> IotdbTargetAdapter.requireSupportedWriteMode(
                EtlWriteMode.OVERWRITE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.iotdb.writeMode");
    }

    @Test
    void onlyIotdbSkipsTheColumnWritableFlag() {
        // The workaround is deliberately scoped to IoTDB: other drivers' isWritable flags
        // identify generated columns and must keep filtering them out.
        assertThat(IotdbTargetAdapter.trustsColumnWritableFlag(DatabaseType.IOTDB)).isFalse();
        assertThat(IotdbTargetAdapter.trustsColumnWritableFlag(DatabaseType.POSTGRESQL)).isTrue();
        assertThat(IotdbTargetAdapter.trustsColumnWritableFlag(DatabaseType.MYSQL)).isTrue();
    }

    @Test
    void aWideTableCapsTheRowsInOneMultiRowInsert() {
        assertThat(IotdbTargetAdapter.segmentRowLimit(2000, 3)).isEqualTo(2000);
        assertThat(IotdbTargetAdapter.segmentRowLimit(2000, 13)).isEqualTo(1538);
        assertThat(IotdbTargetAdapter.segmentRowLimit(100, 20_000)).isEqualTo(1);
    }
}
