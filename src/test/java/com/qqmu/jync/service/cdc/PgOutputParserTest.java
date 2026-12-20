package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

/**
 * The pgoutput binary message format is easy to get subtly wrong (big-endian lengths,
 * cstrings, tuple field kinds). These messages are built byte-for-byte from the protocol
 * definition and decoded through the same parser the consumer uses.
 */
class PgOutputParserTest {

    private static final int REL = 42;

    @Test
    void insertDecodesTypedValues() throws Exception {
        PgOutputParser parser = new PgOutputParser();
        parser.parse(relation());

        PgTestDecodingParser.SlotLine line = parser.parse(insert(
                field('t', 7),
                field('t', "abc"),
                field('t', "12.50"),
                field('t', "t"),
                field('t', "\\x0102")));

        assertThat(line.change.row).isInstanceOf(CompactRow.class);
        assertThat(((CompactRow) line.change.row).schema).isSameAs(
                PgTestDecodingParser.schemaFor(
                        java.util.List.of("id", "name", "amount", "active", "data")));
        assertThat(line.change.op).isEqualTo(PgTestDecodingParser.Op.INSERT);
        assertThat(line.change.qualifiedTable).isEqualTo("public.items");
        assertThat(line.change.row.get("id")).isEqualTo(7);
        assertThat(line.change.row.get("name")).isEqualTo("abc");
        assertThat(line.change.row.get("amount")).isEqualTo(new BigDecimal("12.50"));
        assertThat(line.change.row.get("active")).isEqualTo(Boolean.TRUE);
        assertThat((byte[]) line.change.row.get("data")).containsExactly(1, 2);
    }

    @Test
    void parsesBuffersWithANonZeroArrayOffsetLikePgjdbcStreamSlices() throws Exception {
        PgOutputParser parser = new PgOutputParser();
        // pgjdbc's V3PGReplicationStream hands out slice() views whose backing array starts
        // with the CopyData header (arrayOffset != 0); cstring/text must add arrayOffset.
        parser.parse(slicedAt(25, relation()));

        PgTestDecodingParser.SlotLine line = parser.parse(slicedAt(25, insert(
                field('t', 7), field('t', "abc"), field('t', "12.50"),
                field('t', "t"), field('t', "\\x0102"))));

        assertThat(line.change.qualifiedTable).isEqualTo("public.items");
        assertThat(line.change.row.get("id")).isEqualTo(7);
        assertThat(line.change.row.get("name")).isEqualTo("abc");
        assertThat((byte[]) line.change.row.get("data")).containsExactly(1, 2);
    }

    private static ByteBuffer slicedAt(int offset, byte[] bytes) {
        byte[] padded = new byte[offset + bytes.length + 7];
        System.arraycopy(bytes, 0, padded, offset, bytes.length);
        return ByteBuffer.wrap(padded, offset, bytes.length).slice();
    }

    @Test
    void updateKeepsTheOldKeyImage() throws Exception {
        PgOutputParser parser = new PgOutputParser();
        parser.parse(relation());

        PgTestDecodingParser.SlotLine line = parser.parse(update(
                field('t', 7),
                field('t', 8),
                field('t', "moved"),
                field('t', "1.00"),
                field('t', "f"),
                field('n')));

        assertThat(line.change.op).isEqualTo(PgTestDecodingParser.Op.UPDATE);
        assertThat(line.change.oldImage.get("id")).isEqualTo(7);
        assertThat(line.change.row.get("id")).isEqualTo(8);
        assertThat(line.change.row.get("name")).isEqualTo("moved");
    }

    @Test
    void deleteUsesTheKeyImage() throws Exception {
        PgOutputParser parser = new PgOutputParser();
        parser.parse(relation());

        PgTestDecodingParser.SlotLine line = parser.parse(delete(field('t', 7)));

        assertThat(line.change.op).isEqualTo(PgTestDecodingParser.Op.DELETE);
        assertThat(line.change.row.get("id")).isEqualTo(7);
    }

    @Test
    void anUnchangedToastColumnIsAbsentAndRecorded() throws Exception {
        PgOutputParser parser = new PgOutputParser();
        parser.parse(relation());

        PgTestDecodingParser.SlotLine line = parser.parse(update(
                field('t', 7),
                field('t', 7),
                field('u'),
                field('t', "1.00"),
                field('t', "f"),
                field('n')));

        assertThat(line.change.unchangedColumns).containsExactly("name");
        assertThat(line.change.row).doesNotContainKey("name");
    }

    @Test
    void aBinaryTupleIsADecodeFailureRatherThanASilentSkip() throws Exception {
        PgOutputParser parser = new PgOutputParser();
        parser.parse(relation());

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte('I');
        out.writeInt(REL);
        out.writeByte('N');
        out.writeShort(5);
        out.writeByte('b');
        out.writeInt(4);
        out.write(new byte[]{1, 2, 3, 4});
        for (int i = 1; i < 5; i++) {
            out.writeByte('n');
        }
        PgTestDecodingParser.SlotLine line = parser.parse(bytes.toByteArray());

        assertThat(line.change.isSkipped()).isTrue();
        assertThat(line.change.skip).isEqualTo(PgTestDecodingParser.Skip.DECODE_FAILURE);
    }

    @Test
    void beginAndCommitCarryTheTransactionBoundaries() throws Exception {
        PgOutputParser parser = new PgOutputParser();

        PgTestDecodingParser.SlotLine begin = parser.parse(begin(100L, 5));
        PgTestDecodingParser.SlotLine commit = parser.parse(commit(100L, 200L));

        assertThat(begin.txStart).isTrue();
        assertThat(commit.txEnd).isTrue();
        assertThat(commit.xid).isEqualTo(5L);
        assertThat(commit.commitMillis).isNotNull();
    }

    @Test
    void arrayAndBitColumnsDecodeToBindableValues() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte('R');
        out.writeInt(REL);
        cstring(out, "public");
        cstring(out, "items");
        out.writeByte('d');
        out.writeShort(3);
        column(out, "id", 23, true);            // int4
        column(out, "tags", 1007, false);       // integer[] (built-in array OID)
        column(out, "flags", 1560, false);      // bit(4)
        PgOutputParser parser = new PgOutputParser();
        parser.parse(bytes.toByteArray());

        PgTestDecodingParser.SlotLine line = parser.parse(insert(
                field('t', 7), field('t', "{1,2,3}"), field('t', "1010")));

        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.row.get("tags")).isEqualTo("{1,2,3}");
        assertThat(line.change.row.get("flags"))
                .isEqualTo(new java.math.BigInteger("10"));
    }

    @Test
    void postgisGeometryFromATypeMessageIsDecodedToEwkbBytes() throws Exception {
        ByteArrayOutputStream relBytes = new ByteArrayOutputStream();
        DataOutputStream rel = new DataOutputStream(relBytes);
        rel.writeByte('R');
        rel.writeInt(REL);
        cstring(rel, "public");
        cstring(rel, "shapes");
        rel.writeByte('d');
        rel.writeShort(2);
        column(rel, "id", 23, true);
        column(rel, "geom", 16385, false);
        ByteArrayOutputStream typeBytes = new ByteArrayOutputStream();
        DataOutputStream type = new DataOutputStream(typeBytes);
        type.writeByte('Y');
        type.writeInt(16385);
        cstring(type, "public");
        cstring(type, "geometry");
        PgOutputParser parser = new PgOutputParser();
        parser.parse(relBytes.toByteArray());
        parser.parse(typeBytes.toByteArray());

        PgTestDecodingParser.SlotLine line = parser.parse(insert(
                field('t', 7), field('t', "0101000020E6100000")));

        assertThat(line.change.row.get("geom"))
                .isEqualTo(new byte[]{0x01, 0x01, 0x00, 0x00, 0x20, (byte) 0xE6,
                        0x10, 0x00, 0x00});
    }

    @Test
    void aCustomTypeNamedLikeABuiltinIsNotCoercedAsThatBuiltin() throws Exception {
        // A user-defined enum/domain may be named "Integer" or "int4". Only OIDs in the
        // built-in table may coerce text; a custom type must keep its raw string value.
        ByteArrayOutputStream rel = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(rel);
        out.writeByte('R');
        out.writeInt(REL);
        cstring(out, "public");
        cstring(out, "items");
        out.writeByte('d');
        out.writeShort(2);
        column(out, "id", 23, true);
        column(out, "kind", 99999, false);
        out.writeByte('Y');
        out.writeInt(99999);
        cstring(out, "public");
        cstring(out, "Integer");
        PgOutputParser parser = new PgOutputParser();
        parser.parse(rel.toByteArray());

        PgTestDecodingParser.SlotLine line = parser.parse(insert(
                field('t', 7), field('t', "123")));

        assertThat(line.change.row.get("kind")).isEqualTo("123");
    }

    @Test
    void schemaAndTableNamesWithDotsArePreservedInTheQualifiedName() throws Exception {
        ByteArrayOutputStream rel = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(rel);
        out.writeByte('R');
        out.writeInt(REL);
        cstring(out, "My.Schema");
        cstring(out, "My.Table");
        out.writeByte('d');
        out.writeShort(2);
        column(out, "id", 23, true);
        column(out, "name", 25, false);
        PgOutputParser parser = new PgOutputParser();
        parser.parse(rel.toByteArray());

        PgTestDecodingParser.SlotLine line = parser.parse(
                insert(field('t', 7), field('t', "x")));

        assertThat(PgTestDecodingParser.splitQualifiedTable(line.change.qualifiedTable))
                .containsExactly("My.Schema", "My.Table");
    }

    @Test
    void truncateMessageCarriesTablesAndFlags() throws Exception {
        PgOutputParser parser = new PgOutputParser();
        parser.parse(relation());

        PgTestDecodingParser.SlotLine line = parser.parse(truncate(3, REL));

        assertThat(line.change.op).isEqualTo(PgTestDecodingParser.Op.TRUNCATE);
        assertThat(line.change.truncatedTables).containsExactly("public.items");
        assertThat(line.change.truncateCascade).isTrue();
        assertThat(line.change.truncateRestartIdentity).isTrue();
        assertThat(line.change.isSkipped()).isFalse();
    }

    private static byte[] truncate(int options, int... relationIds) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte('T');
        out.writeInt(relationIds.length);
        out.writeByte(options);
        for (int relationId : relationIds) {
            out.writeInt(relationId);
        }
        return bytes.toByteArray();
    }

    @Test
    void nonUtf8DatabaseEncodingIsHonoured() throws Exception {
        PgOutputParser parser = new PgOutputParser();
        parser.setCharset(java.nio.charset.StandardCharsets.ISO_8859_1);
        parser.parse(relation());

        byte[] latin1 = "caf\u00e9".getBytes(java.nio.charset.StandardCharsets.ISO_8859_1);
        PgTestDecodingParser.SlotLine line = parser.parse(insert(
                field('t', 7),
                field('t', latin1),
                field('t', "1.00"),
                field('t', "t"),
                field('t', "\\x01")));

        assertThat(line.change.row.get("name")).isEqualTo("caf\u00e9");
    }

    // --- message builders -------------------------------------------------------------

    private static byte[] relation() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte('R');
        out.writeInt(REL);
        cstring(out, "public");
        cstring(out, "items");
        out.writeByte('d');                    // replica identity default
        out.writeShort(5);
        column(out, "id", 23, true);           // int4, primary key
        column(out, "name", 25, false);        // text
        column(out, "amount", 1700, false);    // numeric
        column(out, "active", 16, false);      // bool
        column(out, "data", 17, false);        // bytea
        return bytes.toByteArray();
    }

    private static void column(DataOutputStream out, String name, int oid, boolean key)
            throws Exception {
        out.writeByte(key ? 1 : 0);
        cstring(out, name);
        out.writeInt(oid);
        out.writeInt(-1);
    }

    private static byte[] insert(byte[]... fields) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte('I');
        out.writeInt(REL);
        out.writeByte('N');
        writeTuple(out, fields);
        return bytes.toByteArray();
    }

    private static byte[] update(byte[] oldKeyField, byte[]... fields) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte('U');
        out.writeInt(REL);
        out.writeByte('K');
        writeTuple(out, new byte[][]{oldKeyField});
        out.writeByte('N');
        writeTuple(out, fields);
        return bytes.toByteArray();
    }

    private static byte[] delete(byte[]... fields) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte('D');
        out.writeInt(REL);
        out.writeByte('K');
        writeTuple(out, fields);
        return bytes.toByteArray();
    }

    private static byte[] begin(long finalLsn, int xid) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte('B');
        out.writeLong(finalLsn);
        out.writeLong(0L);
        out.writeInt(xid);
        return bytes.toByteArray();
    }

    private static byte[] commit(long commitLsn, long endLsn) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte('C');
        out.writeByte(0);
        out.writeLong(commitLsn);
        out.writeLong(endLsn);
        out.writeLong(0L);
        return bytes.toByteArray();
    }

    private static void writeTuple(DataOutputStream out, byte[]... fields) throws Exception {
        out.writeShort(fields.length);
        for (byte[] field : fields) {
            out.write(field);
        }
    }

    /** One tuple field; kind 'n' null, 'u' unchanged, 't' text with the given value. */
    private static byte[] field(char kind, Object value) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte(kind);
        if (kind == 't') {
            byte[] payload = String.valueOf(value).getBytes(StandardCharsets.UTF_8);
            out.writeInt(payload.length);
            out.write(payload);
        }
        return bytes.toByteArray();
    }

    private static byte[] field(char kind, byte[] payload) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte(kind);
        out.writeInt(payload.length);
        out.write(payload);
        return bytes.toByteArray();
    }

    private static byte[] field(char kind) throws Exception {
        return new byte[]{(byte) kind};
    }

    private static void cstring(DataOutputStream out, String value) throws Exception {
        out.write(value.getBytes(StandardCharsets.UTF_8));
        out.writeByte(0);
    }
}
