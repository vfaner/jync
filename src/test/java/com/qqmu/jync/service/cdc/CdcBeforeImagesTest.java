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
        com.qqmu.jync.service.lob.LobValue bigText = lob(com.qqmu.jync.service.lob.LobValue.Kind.TEXT, 11);
        com.qqmu.jync.service.lob.LobValue fittingText = lob(com.qqmu.jync.service.lob.LobValue.Kind.TEXT, 10);
        assertThat(CdcBeforeImages.anyValueExceeds(Map.of("note", bigText), 10)).isTrue();
        assertThat(CdcBeforeImages.anyValueExceeds(Map.of("note", fittingText), 10)).isFalse();
    }

    private static com.qqmu.jync.service.lob.LobValue lob(
            com.qqmu.jync.service.lob.LobValue.Kind kind, long length) {
        return new com.qqmu.jync.service.lob.LobValue() {
            @Override
            public Kind kind() {
                return kind;
            }

            @Override
            public long length() {
                return length;
            }

            @Override
            public boolean replayable() {
                return true;
            }

            @Override
            public java.io.Reader openReader() {
                throw new UnsupportedOperationException();
            }

            @Override
            public java.io.InputStream openStream() {
                throw new UnsupportedOperationException();
            }

            @Override
            public void release() {
            }
        };
    }

    @Test
    void requestExceedsMeasuresUtf8WithoutEncodingThePayload() {
        String key = "k";
        String value = "中文"; // 6 UTF-8 bytes
        String table = "t";
        String schema = "s";
        // 256 fixed + key 1 + value 6 + table 1 + schema 1 + projectId 2 = 267
        assertThat(CdcBeforeImages.requestExceeds(key, value, 267, table, schema, 42L))
                .isFalse();
        assertThat(CdcBeforeImages.requestExceeds(key, value, 266, table, schema, 42L))
                .isTrue();
        // A 4-byte surrogate pair counts as 4, not 2 or 6.
        // 256 + key 1 + emoji 4 + table 1 + schema 1 + projectId 2 = 265
        assertThat(CdcBeforeImages.requestExceeds(key, "😀", 265, table, schema, 42L))
                .isFalse();
        assertThat(CdcBeforeImages.requestExceeds(key, "😀", 264, table, schema, 42L))
                .isTrue();
        assertThat(CdcBeforeImages.requestExceeds(key, value, 0, table, schema, 42L))
                .isFalse();
    }
}
