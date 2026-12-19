package com.qqmu.jync.service.cdc;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Parser for the binary messages produced by PostgreSQL's {@code pgoutput} and KingbaseES's
 * protocol-compatible {@code syslogical_output} logical decoding plugins when read through
 * {@code pg_logical_slot_peek_binary_changes(...)}.
 *
 * <p>The SQL function returns one protocol message per row (the {@code data} column is a
 * {@code bytea}). This class turns those messages into the same
 * {@link PgTestDecodingParser.SlotLine}/{@link PgTestDecodingParser.ParsedChange} values the
 * text parser produces, so the rest of the consumer — bindings, partial TOAST updates,
 * key-move deletes, position/advance logic — is shared. The slot still uses
 * peek + explicit advance; nothing here changes the at-least-once contract.
 *
 * <p>Supported protocol version: 1. Tuple values must be in text format (pgoutput's
 * default). A binary-format tuple is reported as an unsupported event rather than guessed.
 *
 * <p>Type OIDs are mapped to PostgreSQL type names for the shared
 * {@link PgTestDecodingParser#coerceByType(String, String)}; user-defined types use the
 * name from the {@code Type} message, and unknown OIDs fall back to text (the value is
 * still a textual output, which is the safe landing form for uuid/json/enum).
 */
public final class PgOutputParser {

    /** PostgreSQL's epoch for the protocol's timestamps. */
    private static final Instant PG_EPOCH = Instant.parse("2000-01-01T00:00:00Z");

    private static final Map<Integer, String> BUILTIN_TYPES = Map.ofEntries(
            Map.entry(16, "bool"),
            Map.entry(17, "bytea"),
            Map.entry(18, "text"),      // "char"
            Map.entry(19, "text"),      // name
            Map.entry(20, "int8"),
            Map.entry(21, "int2"),
            Map.entry(23, "int4"),
            Map.entry(25, "text"),
            Map.entry(26, "int4"),      // oid
            Map.entry(114, "text"),     // json
            Map.entry(700, "float4"),
            Map.entry(701, "float8"),
            Map.entry(790, "money"),
            Map.entry(1042, "text"),    // bpchar
            Map.entry(1043, "text"),    // varchar
            Map.entry(1082, "date"),
            Map.entry(1083, "time"),
            Map.entry(1114, "timestamp"),
            Map.entry(1184, "timestamptz"),
            Map.entry(1186, "text"),    // interval
            Map.entry(1266, "timetz"),
            Map.entry(1560, "bit"),
            Map.entry(1562, "varbit"),
            Map.entry(1700, "numeric"),
            Map.entry(2950, "text"),    // uuid
            Map.entry(3802, "text"));   // jsonb

    private record Column(String name, int typeOid, boolean key) {
    }

    private record Relation(String schema, String name, List<Column> columns,
                            CompactRow.RowSchema rowSchema, CompactRow.RowSchema keySchema) {
        Relation(String schema, String name, List<Column> columns) {
            this(schema, name, columns,
                    new CompactRow.RowSchema(columns.stream().map(Column::name).toList()),
                    new CompactRow.RowSchema(columns.stream().filter(Column::key)
                            .map(Column::name).toList()));
        }

        String qualified() {
            return schema == null || schema.isBlank() ? name : schema + "." + name;
        }
    }

    private final Map<Integer, Relation> relations = new HashMap<>();
    private final Map<Integer, String> customTypes = new HashMap<>();
    private Long lastXid;
    /**
     * Encoding of the data fields in the binary protocol. pgoutput transmits the server's
     * database-encoding bytes without conversion (the text path is converted by pgjdbc), so
     * a non-UTF8 database must set this before parsing.
     */
    private java.nio.charset.Charset charset = StandardCharsets.UTF_8;

    public void setCharset(java.nio.charset.Charset value) {
        if (value != null) {
            charset = value;
        }
    }

    /**
     * Decodes one protocol message.
     *
     * @return a line for the consumer's transaction/change handling, or null for messages
     *     that carry no application change (relation/type/origin/logical message)
     */
    public PgTestDecodingParser.SlotLine parse(byte[] data) {
        if (data == null || data.length == 0) {
            return null;
        }
        ByteBuffer buf = ByteBuffer.wrap(data).order(ByteOrder.BIG_ENDIAN);
        char type = (char) (buf.get() & 0xFF);
        try {
            switch (type) {
                case 'B': {
                    buf.getLong();                       // final LSN of the transaction
                    buf.getLong();                       // commit timestamp
                    int xid = buf.getInt();
                    lastXid = (long) xid;
                    return PgTestDecodingParser.SlotLine.start(lastXid);
                }
                case 'C': {
                    buf.get();                           // flags
                    buf.getLong();                       // commit LSN
                    buf.getLong();                       // end LSN
                    long micros = buf.getLong();
                    long millis = PG_EPOCH.plus(micros, ChronoUnit.MICROS).toEpochMilli();
                    return PgTestDecodingParser.SlotLine.commit(lastXid, millis);
                }
                case 'R': {
                    int id = buf.getInt();
                    String namespace = cstring(buf);
                    String name = cstring(buf);
                    buf.get();                           // replica identity
                    int columnCount = buf.getShort() & 0xFFFF;
                    List<Column> columns = new ArrayList<>(columnCount);
                    for (int i = 0; i < columnCount; i++) {
                        int flags = buf.get() & 0xFF;
                        String column = cstring(buf);
                        int typeOid = buf.getInt();
                        buf.getInt();                    // type modifier
                        columns.add(new Column(column, typeOid, (flags & 1) != 0));
                    }
                    relations.put(id, new Relation(namespace, name, columns));
                    return null;
                }
                case 'Y': {
                    int id = buf.getInt();
                    cstring(buf);                        // namespace
                    customTypes.put(id,
                            cstring(buf).toLowerCase(Locale.ROOT));
                    return null;
                }
                case 'O': {
                    buf.getLong();                       // origin LSN
                    cstring(buf);                        // origin name
                    return null;
                }
                case 'M': {
                    buf.get();                           // flags
                    buf.getLong();                       // LSN
                    cstring(buf);                        // prefix
                    int length = buf.getInt();
                    buf.position(Math.min(buf.limit(), buf.position() + length));
                    return null;
                }
                case 'I': {
                    int relationId = buf.getInt();
                    Relation relation = relations.get(relationId);
                    if (relation == null) {
                        return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                                "pgoutput 收到 INSERT，但未知表关系 id=" + relationId));
                    }
                    if (buf.get() != 'N') {
                        return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                                "pgoutput INSERT 消息缺少新行数据"));
                    }
                    Tuple tuple = tuple(buf, relation);
                    if (tuple.problem != null) {
                        return row(tuple.problem);
                    }
                    if (!tuple.unchanged.isEmpty()) {
                        // An INSERT cannot reuse a target row's out-of-line value: the row
                        // is being created. Never apply a row with missing columns.
                        return row(PgTestDecodingParser.ParsedChange.valueUnavailable(
                                relation.qualified(),
                                "pgoutput INSERT carries unchanged TOAST columns"));
                    }
                    return row(PgTestDecodingParser.ParsedChange.ok(
                            PgTestDecodingParser.Op.INSERT, relation.qualified(),
                            tuple.values, null, tuple.unchanged));
                }
                case 'U': {
                    int relationId = buf.getInt();
                    Relation relation = relations.get(relationId);
                    if (relation == null) {
                        return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                                "pgoutput 收到 UPDATE，但未知表关系 id=" + relationId));
                    }
                    char marker = (char) (buf.get() & 0xFF);
                    Map<String, Object> oldImage = null;
                    boolean oldImageFull = false;
                    if (marker == 'K' || marker == 'O') {
                        oldImageFull = marker == 'O';
                        Tuple old = tuple(buf, relation);
                        if (old.problem != null) {
                            return row(old.problem);
                        }
                        oldImage = old.values;
                        marker = (char) (buf.get() & 0xFF);
                    }
                    if (marker != 'N') {
                        return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                                "pgoutput UPDATE 消息缺少新行数据"));
                    }
                    Tuple tuple = tuple(buf, relation);
                    if (tuple.problem != null) {
                        return row(tuple.problem);
                    }
                    PgTestDecodingParser.ParsedChange parsed =
                            PgTestDecodingParser.ParsedChange.ok(
                                    PgTestDecodingParser.Op.UPDATE, relation.qualified(),
                                    tuple.values, oldImage, tuple.unchanged);
                    parsed.oldImageFull = oldImageFull;
                    return row(parsed);
                }
                case 'D': {
                    int relationId = buf.getInt();
                    Relation relation = relations.get(relationId);
                    if (relation == null) {
                        return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                                "pgoutput 收到 DELETE，但未知表关系 id=" + relationId));
                    }
                    char marker = (char) (buf.get() & 0xFF);
                    if (marker != 'K' && marker != 'O') {
                        return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                                "pgoutput DELETE 消息缺少旧行数据"));
                    }
                    Tuple old = tuple(buf, relation);
                    if (old.problem != null) {
                        return row(old.problem);
                    }
                    return row(PgTestDecodingParser.ParsedChange.ok(
                            PgTestDecodingParser.Op.DELETE, relation.qualified(),
                            old.values, null));
                }
                case 'T': {
                    int count = buf.getInt();
                    buf.get();                           // options
                    Set<String> names = new LinkedHashSet<>();
                    for (int i = 0; i < count; i++) {
                        Relation relation = relations.get(buf.getInt());
                        if (relation != null) {
                            names.add(relation.qualified());
                        }
                    }
                    return row(PgTestDecodingParser.ParsedChange.unsupportedEvent(
                            "TRUNCATE " + String.join(", ", names)));
                }
                default:
                    return row(PgTestDecodingParser.ParsedChange.unsupportedEvent(
                            "不支持的 pgoutput 消息 '" + type + "'"));
            }
        } catch (RuntimeException e) {
            return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                    "pgoutput 二进制消息 '" + type + "' 解析失败：" + e.getMessage()));
        }
    }

    private record Tuple(Map<String, Object> values, Set<String> unchanged,
                         PgTestDecodingParser.ParsedChange problem) {
    }

    private Tuple tuple(ByteBuffer buf, Relation relation) {
        int count = buf.getShort() & 0xFFFF;
        // PostgreSQL 16 sends a "key" tuple with ALL relation columns, non-key entries
        // null (observed for DELETE with REPLICA IDENTITY DEFAULT); older/other builds
        // send only the key columns. Accept either shape and reject anything else.
        List<Column> columns;
        CompactRow.RowSchema schema;
        if (count == relation.columns.size()) {
            columns = relation.columns;
            schema = relation.rowSchema;
        } else {
            List<Column> keys = relation.columns.stream().filter(Column::key).toList();
            if (count != keys.size()) {
                return new Tuple(null, Set.of(),
                        PgTestDecodingParser.ParsedChange.decodeFailure(
                                "pgoutput 行列数 " + count + " 与表 "
                                        + relation.qualified() + " 的列数 "
                                        + relation.columns.size() + " 不一致"));
            }
            columns = keys;
            schema = relation.keySchema;
        }
        CompactRow values = schema.newRow();
        Set<String> unchanged = null;
        for (int i = 0; i < count; i++) {
            Column column = columns.get(i);
            char kind = (char) (buf.get() & 0xFF);
            switch (kind) {
                case 'n':
                    values.putDirect(i, null);
                    break;
                case 'u':
                    // Unchanged TOASTed value: absent from the row; the applier's partial
                    // update keeps the target's current value.
                    if (unchanged == null) {
                        unchanged = new LinkedHashSet<>();
                    }
                    unchanged.add(column.name);
                    break;
                case 't': {
                    int length = buf.getInt();
                    String raw = text(buf, length);
                    // Arrays arrive as their text literal ({1,2,3}); a String binds back
                    // through stringtype=unspecified on a PG target and lands as text on
                    // every other target, exactly like the baseline read. Dropping the
                    // row would lose every INSERT/UPDATE of a table with an array column.
                    values.putDirect(i, PgTestDecodingParser.coerceByType(raw,
                            typeName(column.typeOid)));
                    break;
                }
                case 'b': {
                    // pgoutput binary tuples carry the type's send format, not text; the
                    // peek call does not request binary, so this is a configuration/protocol
                    // mismatch — fail the row as a decode error instead of skipping it and
                    // advancing the slot past data we never applied.
                    int length = buf.getInt();
                    buf.position(Math.min(buf.limit(), buf.position() + length));
                    return new Tuple(null, Set.of(),
                            PgTestDecodingParser.ParsedChange.decodeFailure(
                                    "pgoutput 二进制行格式暂不支持：" + relation.qualified()));
                }
                default:
                    return new Tuple(null, Set.of(),
                            PgTestDecodingParser.ParsedChange.decodeFailure(
                                    "pgoutput 行字段类型未知：'" + kind + "'"));
            }
        }
        return new Tuple(values, unchanged == null ? Set.of() : unchanged, null);
    }

    private String typeName(int oid) {
        String builtin = BUILTIN_TYPES.get(oid);
        if (builtin != null) {
            return builtin;
        }
        String custom = customTypes.get(oid);
        return custom == null ? "text" : custom;
    }

    private static PgTestDecodingParser.SlotLine row(
            PgTestDecodingParser.ParsedChange change) {
        return PgTestDecodingParser.SlotLine.row(change);
    }

    private String cstring(ByteBuffer buf) {
        int start = buf.position();
        while (buf.hasRemaining() && buf.get() != 0) {
            // scan
        }
        int end = buf.position() - 1;
        return new String(buf.array(), start, Math.max(0, end - start), charset);
    }

    private String text(ByteBuffer buf, int length) {
        if (length < 0 || length > buf.remaining()) {
            throw new java.nio.BufferUnderflowException();
        }
        int start = buf.position();
        buf.position(start + length);
        return new String(buf.array(), buf.arrayOffset() + start, length, charset);
    }
}
