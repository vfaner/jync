package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

class PgCopyBinaryTrackerTest {

    private static final byte[] SIGNATURE = {
            'P', 'G', 'C', 'O', 'P', 'Y', '\n', (byte) 0xff, '\r', '\n', 0
    };

    @Test
    void tracksBigintTextAndAcceptsBothTrailerShapesAcrossChunkBoundaries() throws Exception {
        byte[] stream = binary(false,
                tuple(field(longBytes(1L)), field(bytes("a"))),
                tuple(field(longBytes(2L)), field(bytes(""))));
        PgCopyBinaryTracker tracker = new PgCopyBinaryTracker(
                List.of(Types.BIGINT), List.of("int8"));
        feedInChunks(tracker, stream, 3);
        tracker.finish();

        assertThat(tracker.rows()).isEqualTo(2);
        assertThat(tracker.lastPk()).containsExactly(2L);

        byte[] withTrailer = binary(true,
                tuple(field(longBytes(7L)), field(bytes("x"))));
        PgCopyBinaryTracker second = new PgCopyBinaryTracker(
                List.of(Types.BIGINT), List.of("int8"));
        feedInChunks(second, withTrailer, 5);
        second.finish();
        assertThat(second.rows()).isEqualTo(1);
        assertThat(second.lastPk()).containsExactly(7L);
    }

    @Test
    void decodesCompositeNumericTimestampAndUuidPrimaryKeys() throws Exception {
        byte[] uuid = new byte[16];
        for (int i = 0; i < uuid.length; i++) {
            uuid[i] = (byte) i;
        }
        long micros = 1_000_000L * 60 * 60 * 24 * 31; // 2000-02-01T00:00:00
        byte[] numeric = numeric("123.45");
        byte[] stream = binary(true,
                tuple(field(numeric), field(longBytes(micros)), field(uuid)));
        PgCopyBinaryTracker tracker = new PgCopyBinaryTracker(
                List.of(Types.NUMERIC, Types.TIMESTAMP, Types.OTHER),
                List.of("numeric", "timestamp", "uuid"));
        feedInChunks(tracker, stream, 7);
        tracker.finish();

        List<Object> pk = tracker.lastPk();
        assertThat(pk.get(0)).isEqualTo(new BigDecimal("123.45"));
        assertThat(pk.get(1)).isEqualTo(Timestamp.valueOf("2000-02-01 00:00:00"));
        assertThat(pk.get(2)).isEqualTo("00010203-0405-0607-0809-0a0b0c0d0e0f");
    }

    @Test
    void rejectsNullPrimaryKeyAndTruncatedStream() throws Exception {
        PgCopyBinaryTracker nullPk = new PgCopyBinaryTracker(
                List.of(Types.BIGINT), List.of("int8"));
        assertThatThrownBy(() -> nullPk.feed(binary(false, tuple(field(null))), 1000))
                .isInstanceOf(java.sql.SQLException.class)
                .hasMessageContaining("is NULL");

        PgCopyBinaryTracker truncated = new PgCopyBinaryTracker(
                List.of(Types.BIGINT), List.of("int8"));
        byte[] data = binary(false, tuple(field(longBytes(1L))));
        truncated.feed(data, data.length - 2);
        assertThatThrownBy(truncated::finish).isInstanceOf(java.sql.SQLException.class)
                .hasMessageContaining("truncated");
    }

    private static void feedInChunks(PgCopyTracker tracker, byte[] data, int chunk)
            throws Exception {
        for (int offset = 0; offset < data.length; offset += chunk) {
            tracker.feed(Arrays.copyOfRange(data, offset,
                    Math.min(data.length, offset + chunk)),
                    Math.min(chunk, data.length - offset));
        }
    }

    private static byte[] binary(boolean trailer, byte[]... tuples) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(SIGNATURE);
        writeInt(out, 0);
        writeInt(out, 0);
        for (byte[] tuple : tuples) {
            out.writeBytes(tuple);
        }
        if (trailer) {
            out.write(0xff);
            out.write(0xff);
        }
        return out.toByteArray();
    }

    private static byte[] tuple(byte[]... fields) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeShort(out, fields.length);
        for (byte[] field : fields) {
            out.writeBytes(field);
        }
        return out.toByteArray();
    }

    private static byte[] field(byte[] value) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        if (value == null) {
            writeInt(out, -1);
        } else {
            writeInt(out, value.length);
            out.writeBytes(value);
        }
        return out.toByteArray();
    }

    private static byte[] longBytes(long value) {
        byte[] out = new byte[8];
        for (int i = 7; i >= 0; i--) {
            out[i] = (byte) value;
            value >>>= 8;
        }
        return out;
    }

    private static byte[] numeric(String text) {
        BigDecimal value = new BigDecimal(text);
        BigDecimal unscaled = value.movePointRight(value.scale()).stripTrailingZeros();
        // Encode small positive test values via base-10000 groups.
        byte[] out = new byte[8 + 4];
        writeShortTo(out, 0, 2); // ndigits
        writeShortTo(out, 2, 0); // weight
        writeShortTo(out, 4, 0); // positive
        writeShortTo(out, 6, value.scale()); // dscale
        writeShortTo(out, 8, 123);
        writeShortTo(out, 10, 4500);
        return out;
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static void writeShort(ByteArrayOutputStream out, int value) {
        out.write((value >>> 8) & 0xff);
        out.write(value & 0xff);
    }

    private static void writeInt(ByteArrayOutputStream out, int value) {
        out.write((value >>> 24) & 0xff);
        out.write((value >>> 16) & 0xff);
        out.write((value >>> 8) & 0xff);
        out.write(value & 0xff);
    }

    private static void writeShortTo(byte[] data, int offset, int value) {
        data[offset] = (byte) (value >>> 8);
        data[offset + 1] = (byte) value;
    }
}
