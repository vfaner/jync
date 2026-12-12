package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Timestamp;
import java.time.Instant;

import org.junit.jupiter.api.Test;

/**
 * The watermark comparison must understand the two sentinel literals the cursor parser
 * keeps as text (-infinity, MySQL zero dates). They are the smallest possible value; if a
 * MAX regresses to one (the maximum row deleted or rewritten), treating it as "after" the
 * finite watermark moved the cursor backwards and re-delivered the table.
 */
class DataSyncServiceCursorOrderTest {

    private static final Timestamp FINITE = Timestamp.from(Instant.parse("2026-01-01T00:00:00Z"));

    @Test
    void aSentinelCandidateIsNeverAfterAFiniteWatermark() {
        assertThat(DataSyncService.isAfter("-infinity", FINITE)).isFalse();
        assertThat(DataSyncService.isAfter("0000-00-00", FINITE)).isFalse();
        assertThat(DataSyncService.isAfter("0000-00-00 00:00:00", FINITE)).isFalse();
    }

    @Test
    void everyFiniteValueIsAfterASentinelWatermark() {
        assertThat(DataSyncService.isAfter(FINITE, "-infinity")).isTrue();
        assertThat(DataSyncService.isAfter(FINITE, "0000-00-00")).isTrue();
    }

    @Test
    void binaryRowversionCursorsOrderByUnsignedBytes() {
        byte[] low = new byte[]{0, 0, 0, 1};
        byte[] high = new byte[]{0, 0, 0, 2};
        assertThat(DataSyncService.isAfter(high, low)).isTrue();
        assertThat(DataSyncService.isAfter(low, high)).isFalse();
        assertThat(DataSyncService.isAfter(new byte[]{0, 0, 0, 1}, new byte[]{0, 0, 0, 1}))
                .isFalse();
        // Unsigned comparison: 0xFF is greater than 0x01 in the high byte.
        assertThat(DataSyncService.isAfter(new byte[]{(byte) 0xFF}, new byte[]{0x01})).isTrue();
    }

    @Test
    void sentinelsAndFiniteValuesStillOrderAmongThemselves() {
        assertThat(DataSyncService.isAfter("-infinity", "-infinity")).isFalse();
        assertThat(DataSyncService.isAfter(FINITE, FINITE)).isFalse();
        assertThat(DataSyncService.isAfter(
                Timestamp.from(FINITE.toInstant().plusSeconds(1)), FINITE)).isTrue();
    }
}
