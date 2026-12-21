package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

class PgCopyCsvTrackerTest {

    @Test
    void tracksLastRowAcrossArbitraryChunkBoundariesWithQuotedValues() throws Exception {
        String csv = "1,plain,ignored\n"
                + "2,\"comma,value\",ignored\n"
                + "3,\"line1\nline2\",ignored\n"
                + "4,\"quote\"\"inside\",ignored\n";
        byte[] bytes = csv.getBytes(StandardCharsets.UTF_8);
        PgCopyCsvTracker tracker = new PgCopyCsvTracker(
                List.of(Types.BIGINT, Types.VARCHAR), List.of("int8", "varchar"));
        // Feed one byte at a time: every quote, delimiter and newline crosses a chunk edge.
        for (byte b : bytes) {
            tracker.feed(new byte[]{b}, 1);
        }
        tracker.finish();

        assertThat(tracker.rows()).isEqualTo(4);
        assertThat(tracker.lastPk()).containsExactly(4L, "quote\"inside");
    }

    @Test
    void parsesCompositeKeysAndNumericAndTemporalBoundaries() throws Exception {
        String csv = "10,2.50,2026-01-02,\"2026-01-02 03:04:05.123\",x\n"
                + "11,3.75,2026-01-03,\"2026-01-03 04:05:06\",y\n";
        PgCopyCsvTracker tracker = new PgCopyCsvTracker(
                List.of(Types.INTEGER, Types.DECIMAL, Types.DATE, Types.TIMESTAMP),
                List.of("int4", "numeric", "date", "timestamp"));
        byte[] bytes = csv.getBytes(StandardCharsets.UTF_8);
        int split = bytes.length / 2;
        tracker.feed(bytes, split);
        tracker.feed(java.util.Arrays.copyOfRange(bytes, split, bytes.length),
                bytes.length - split);
        tracker.finish();

        assertThat(tracker.rows()).isEqualTo(2);
        List<Object> pk = tracker.lastPk();
        assertThat(pk.get(0)).isEqualTo(11);
        assertThat(pk.get(1)).isEqualTo(new BigDecimal("3.75"));
        assertThat(pk.get(2)).isEqualTo(java.sql.Date.valueOf("2026-01-03"));
        assertThat(pk.get(3)).isEqualTo(java.sql.Timestamp.valueOf("2026-01-03 04:05:06"));
    }

    @Test
    void anEmptyStreamHasNoBoundaryAndAnEmptyQuotedKeyStaysNonNull() throws Exception {
        PgCopyCsvTracker empty = new PgCopyCsvTracker(
                List.of(Types.BIGINT), List.of("int8"));
        empty.finish();
        assertThat(empty.rows()).isZero();
        assertThat(empty.lastPk()).isNull();

        PgCopyCsvTracker tracker = new PgCopyCsvTracker(
                List.of(Types.BIGINT, Types.VARCHAR), List.of("int8", "varchar"));
        String csv = "1,\"\"\n";
        byte[] bytes = csv.getBytes(StandardCharsets.UTF_8);
        tracker.feed(bytes, bytes.length);
        tracker.finish();
        assertThat(tracker.lastPk()).isEqualTo(List.of(1L, ""));
    }

    @Test
    void nullPrimaryKeyIsRejectedAndUnsupportedTypesAreNotFastPathEligible() throws Exception {
        assertThat(PgCopyCsvTracker.supportsPkColumn(Types.TIMESTAMP,
                "timestamp with time zone")).isFalse();
        assertThat(PgCopyCsvTracker.supportsPkColumn(Types.BINARY, "bytea")).isFalse();
        assertThat(PgCopyCsvTracker.supportsPkColumn(Types.BIGINT, "int8")).isTrue();
        assertThat(PgCopyCsvTracker.supportsPkColumn(Types.VARCHAR, "varchar")).isTrue();

        PgCopyCsvTracker tracker = new PgCopyCsvTracker(
                List.of(Types.BIGINT, Types.VARCHAR), List.of("int8", "varchar"));
        byte[] bytes = "1,\n".getBytes(StandardCharsets.UTF_8);
        tracker.feed(bytes, bytes.length);
        tracker.finish();
        assertThatThrownBy(tracker::lastPk).isInstanceOf(java.sql.SQLException.class);
    }

    @Test
    void nativeUuidPrimaryKeyIsTrackedAsItsCanonicalText() throws Exception {
        assertThat(PgCopyCsvTracker.supportsPkColumn(Types.OTHER, "uuid")).isTrue();
        assertThat(PgCopyCsvTracker.supportsPkColumn(Types.OTHER, "jsonb")).isFalse();
        String uuid = "550e8400-e29b-41d4-a716-446655440000";
        PgCopyCsvTracker tracker = new PgCopyCsvTracker(
                List.of(Types.OTHER), List.of("uuid"));
        byte[] bytes = (uuid + "\n").getBytes(StandardCharsets.UTF_8);
        tracker.feed(bytes, bytes.length);
        tracker.finish();
        assertThat(tracker.lastPk()).containsExactly(uuid);
    }

    @Test
    void trailingRowWithoutNewlineIsFinalized() throws Exception {
        PgCopyCsvTracker tracker = new PgCopyCsvTracker(
                List.of(Types.BIGINT), List.of("int8"));
        byte[] bytes = "7".getBytes(StandardCharsets.UTF_8);
        tracker.feed(bytes, bytes.length);
        tracker.finish();
        assertThat(tracker.rows()).isEqualTo(1);
        List<Object> values = new ArrayList<>(tracker.lastPk());
        assertThat(values).containsExactly(7L);
    }
}
