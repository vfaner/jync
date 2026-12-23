package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.qqmu.jync.service.lob.LobValue;
import com.qqmu.jync.service.lob.LobValues;

/**
 * COPY used to be disabled for any table with a streamed column because the CSV renderer
 * cannot print a {@link LobValue}. The fast path now materializes a replayable value from
 * its spill file, or a one-shot value straight from the live source stream up to a
 * configured cap; beyond the cap the value is spilled for the batched fallback.
 */
class DataSyncServiceCopyLobTest {

    @TempDir
    Path spillDir;

    @Test
    void aReplayableTextValueBecomesAPlainString() throws Exception {
        Map<String, Object> row = row("v", LobValues.text("hello"));

        assertThat(DataSyncService.materializeCopyLobs(
                row, List.of("v"), 1024, spillDir)).isTrue();
        assertThat(row.get("v")).isEqualTo("hello");
    }

    @Test
    void aReplayableBinaryValueBecomesAByteArray() throws Exception {
        byte[] payload = "payload".getBytes(StandardCharsets.UTF_8);
        Map<String, Object> row = row("v", LobValues.binary(payload));

        assertThat(DataSyncService.materializeCopyLobs(
                row, List.of("v"), 1024, spillDir)).isTrue();
        assertThat(row.get("v")).isEqualTo(payload);
    }

    @Test
    void aOneShotValueWithinTheCapIsMaterializedFromTheLiveStream() throws Exception {
        Map<String, Object> row = row("v", LobValues.oneShotText(new StringReader("abc"), -1));

        assertThat(DataSyncService.materializeCopyLobs(
                row, List.of("v"), 1024, spillDir)).isTrue();
        assertThat(row.get("v")).isEqualTo("abc");
    }

    @Test
    void aOneShotValueBeyondTheCapIsSpilledForTheBatchedFallback() throws Exception {
        Map<String, Object> row = row("v", LobValues.oneShotText(
                new StringReader("abcdef"), -1));

        assertThat(DataSyncService.materializeCopyLobs(
                row, List.of("v"), 3, spillDir)).isFalse();
        Object spilled = row.get("v");
        assertThat(spilled).isInstanceOf(LobValue.class);
        // The original stream was consumed exactly once, but the value survives on disk —
        // the batched fallback can still bind it.
        try (var reader = ((LobValue) spilled).openReader()) {
            StringBuilder text = new StringBuilder();
            char[] buffer = new char[16];
            int n;
            while ((n = reader.read(buffer)) != -1) {
                text.append(buffer, 0, n);
            }
            assertThat(text.toString()).isEqualTo("abcdef");
        }
    }

    @Test
    void aZeroCapLeavesAOneShotStreamUnconsumedForTheBatchedPath() throws Exception {
        LobValue value = LobValues.oneShotText(new StringReader("abc"), -1);
        Map<String, Object> row = row("v", value);

        assertThat(DataSyncService.materializeCopyLobs(
                row, List.of("v"), 0, spillDir)).isFalse();
        assertThat(row.get("v")).isSameAs(value);
        // Not read: the batched fallback binds the live stream itself.
        try (var reader = value.openReader()) {
            assertThat((char) reader.read()).isEqualTo('a');
        }
    }

    @Test
    void aReplayableValueAboveTheCapKeepsTheTableOnTheBatchedPath() throws Exception {
        Map<String, Object> row = row("v", LobValues.text("abcdef"));

        assertThat(DataSyncService.materializeCopyLobs(
                row, List.of("v"), 3, spillDir)).isFalse();
        assertThat(row.get("v")).isInstanceOf(LobValue.class);
    }

    @Test
    void aSpilledValueAboveTheCapStaysSpilledForTheFallback(@TempDir Path dir)
            throws Exception {
        Path file = Files.writeString(dir.resolve("lob.txt"), "abcdef");
        Map<String, Object> row = row("v", LobValues.spilled(file, LobValue.Kind.TEXT, 6));

        assertThat(DataSyncService.materializeCopyLobs(
                row, List.of("v"), 3, spillDir)).isFalse();
        assertThat(row.get("v")).isInstanceOf(LobValue.class);
        assertThat(Files.exists(file)).isTrue();   // fallback can still bind it
    }

    @Test
    void aSpilledValueWithinTheCapIsMaterializedAndReleased(@TempDir Path dir)
            throws Exception {
        Path file = Files.writeString(dir.resolve("lob.txt"), "abcdef");
        Map<String, Object> row = row("v", LobValues.spilled(file, LobValue.Kind.TEXT, 6));

        assertThat(DataSyncService.materializeCopyLobs(
                row, List.of("v"), 64, spillDir)).isTrue();
        assertThat(row.get("v")).isEqualTo("abcdef");
        assertThat(Files.exists(file)).isFalse();
    }

    @Test
    void anEarlierColumnStaysMaterializedWhenALaterOneExceedsTheCap() throws Exception {
        Map<String, Object> row = row("ok", LobValues.text("abc"));
        row.put("big", LobValues.text("0123456789"));

        assertThat(DataSyncService.materializeCopyLobs(
                row, List.of("ok", "big"), 5, spillDir)).isFalse();
        assertThat(row.get("ok")).isEqualTo("abc");
        assertThat(row.get("big")).isInstanceOf(LobValue.class);
    }

    @Test
    void aColumnSpellingThatDiffersOnlyInCaseStillMaterializesTheValue() throws Exception {
        Map<String, Object> row = row("V", LobValues.text("hello"));

        assertThat(DataSyncService.materializeCopyLobs(
                row, List.of("v"), 1024, spillDir)).isTrue();
        assertThat(row.get("V")).isEqualTo("hello");
        assertThat(row).doesNotContainKey("v");
    }

    @Test
    void nonLobValuesAreLeftUntouched() throws Exception {
        Map<String, Object> row = row("v", "plain");

        assertThat(DataSyncService.materializeCopyLobs(
                row, List.of("v"), 1024, spillDir)).isTrue();
        assertThat(row.get("v")).isEqualTo("plain");
    }

    private static Map<String, Object> row(String column, Object value) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put(column, value);
        return row;
    }
}
