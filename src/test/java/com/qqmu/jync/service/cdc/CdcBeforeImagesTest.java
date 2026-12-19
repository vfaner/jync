package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.junit.jupiter.api.Test;

class CdcBeforeImagesTest {

    @Test
    void utf8ExceedsCountsUtf8BytesWithoutAllocating() {
        assertThat(CdcBeforeImages.utf8Exceeds("abc", 3)).isFalse();
        assertThat(CdcBeforeImages.utf8Exceeds("abc", 2)).isTrue();
        // Each CJK char is 3 UTF-8 bytes; 2 chars = 6 bytes.
        assertThat(CdcBeforeImages.utf8Exceeds("中文", 6)).isFalse();
        assertThat(CdcBeforeImages.utf8Exceeds("中文", 5)).isTrue();
        // Surrogate pair is 4 UTF-8 bytes.
        String emoji = "😀";
        assertThat(CdcBeforeImages.utf8Exceeds(emoji, 4)).isFalse();
        assertThat(CdcBeforeImages.utf8Exceeds(emoji, 3)).isTrue();
        assertThat(CdcBeforeImages.utf8Exceeds("x", 0)).isFalse();
    }

    @Test
    void anyValueExceedsDetectsDefinitelyOversizedBeforeValues() {
        assertThat(CdcBeforeImages.anyValueExceeds(Map.of("id", 1, "note", "short"), 10))
                .isFalse();
        assertThat(CdcBeforeImages.anyValueExceeds(Map.of("note", "01234567890"), 10))
                .isTrue();
        assertThat(CdcBeforeImages.anyValueExceeds(Map.of("note", "中文"), 6))
                .isFalse();
        assertThat(CdcBeforeImages.anyValueExceeds(Map.of("note", "中文"), 5))
                .isTrue();
        assertThat(CdcBeforeImages.anyValueExceeds(Map.of("blob", new byte[11]), 10))
                .isTrue();
        assertThat(CdcBeforeImages.anyValueExceeds(Map.of("blob", new byte[10]), 10))
                .isFalse();
    }
}
