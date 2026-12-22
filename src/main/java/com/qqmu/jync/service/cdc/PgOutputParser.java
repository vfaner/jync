package com.qqmu.jync.service.cdc;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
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
 * {@link PgTestDecodingParser#coerceByType(String, String)}. Unknown/user-defined OIDs
 * stay raw text (never coerced by a name that may collide with a built-in type); the value
 * is still a textual output, which is the safe landing form for uuid/json/enum/domain.
 */
public final class PgOutputParser {

    /** PostgreSQL's epoch (2000-01-01T00:00:00Z) in epoch milliseconds. */
    private static final long PG_EPOCH_MILLIS = 946_684_800_000L;

    /**
     * Built-in OID → type name used by {@link PgTestDecodingParser#coerceByType}. A switch
     * avoids boxing every column's int OID for a {@code Map<Integer, String>} lookup on the
     * per-cell hot path; unknown OIDs are user-defined types and stay raw text.
     */
    /** Sentinel for a known built-in text-like OID: keep the raw text, no coercion. */
    private static final String RAW_TEXT = "\u0000raw";

    private static String builtinTypeName(int oid) {
        return switch (oid) {
            case 16 -> "bool";
            case 17 -> "bytea";
            // Text-like built-ins need no coercion; distinct from null (unknown user OID,
            // which may be PostGIS geometry and needs the user-type lookup).
            case 18, 19, 25, 114, 1042, 1043, 1186, 2950, 3802 -> RAW_TEXT;
            case 20 -> "int8";
            case 21 -> "int2";
            case 23 -> "int4";
            case 26 -> "oid";
            case 700 -> "float4";
            case 701 -> "float8";
            case 790 -> "money";
            case 1082 -> "date";
            case 1083 -> "time";
            case 1114 -> "timestamp";
            case 1184 -> "timestamptz";
            case 1266 -> "timetz";
            case 1560 -> "bit";
            case 1562 -> "varbit";
            case 1700 -> "numeric";
            default -> null;
        };
    }

    private record Column(String name, int typeOid, boolean key, String builtinType) {
    }

    private record Relation(String schema, String name, List<Column> columns,
                            CompactRow.RowSchema rowSchema, List<Column> keyColumns,
                            CompactRow.RowSchema keySchema, String qualifiedName) {
        Relation(String schema, String name, List<Column> columns) {
            this(schema, name, columns,
                    PgTestDecodingParser.schemaFor(
                            columns.stream().map(Column::name).toList()),
                    columns.stream().filter(Column::key).toList(),
                    PgTestDecodingParser.schemaFor(columns.stream().filter(Column::key)
                            .map(Column::name).toList()),
                    PgTestDecodingParser.formatQualified(schema, name));
        }

        String qualified() {
            // Cached once per Relation message: concatenating schema + table for every row
            // was a per-row String allocation on the hot decode path.
            return qualifiedName;
        }
    }

    private final Map<Integer, Relation> relations = new HashMap<>();
    /** User-defined type OID -> lower-case type name from pgoutput's Type ('Y') message. */
    private final Map<Integer, String> userTypeNames = new HashMap<>();

    /** Registers a user-defined type OID resolved from the catalog (e.g. PostGIS types). */
    void registerUserTypeName(int typeOid, String typeName) {
        if (typeName != null && !typeName.isBlank()) {
            userTypeNames.put(typeOid, typeName.trim().toLowerCase(Locale.ROOT));
        }
    }
    /** One-entry cache for the overwhelmingly common same-table consecutive rows. */
    private int lastRelationId = -1;
    private Relation lastRelation;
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
        return parseBuffer(ByteBuffer.wrap(data).order(ByteOrder.BIG_ENDIAN));
    }

    /**
     * Streaming form that decodes pgjdbc's message ByteBuffer directly, avoiding the
     * per-message byte[] copy {@code parse(byte[])} would require. The caller's position is
     * not modified.
     */
    public PgTestDecodingParser.SlotLine parse(ByteBuffer data) {
        if (data == null || !data.hasRemaining()) {
            return null;
        }
        // Parse in place and restore the caller's view: avoids allocating a slice wrapper
        // for every protocol message on the streaming hot path.
        int savedPosition = data.position();
        ByteOrder savedOrder = data.order();
        boolean orderChanged = savedOrder != ByteOrder.BIG_ENDIAN;
        try {
            if (orderChanged) {
                data.order(ByteOrder.BIG_ENDIAN);
            }
            return parseBuffer(data);
        } finally {
            if (orderChanged) {
                data.order(savedOrder);
            }
            data.position(savedPosition);
        }
    }

    private PgTestDecodingParser.SlotLine parseBuffer(ByteBuffer buf) {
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
                    long millis = PG_EPOCH_MILLIS + Math.floorDiv(micros, 1_000L);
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
                        columns.add(new Column(column, typeOid, (flags & 1) != 0,
                                builtinTypeName(typeOid)));
                    }
                    Relation existing = relations.get(id);
                    if (existing != null
                            && existing.schema().equals(namespace)
                            && existing.name().equals(name)
                            && existing.columns().equals(columns)) {
                        // PostgreSQL/KES resend Relation messages at the start of every
                        // polling peek batch; reuse the cached RowSchema instead of
                        // rebuilding two key lists and hashing the column names each time.
                        lastRelationId = id;
                        lastRelation = existing;
                        return null;
                    }
                    Relation rel = new Relation(namespace, name, columns);
                    relations.put(id, rel);
                    lastRelationId = id;
                    lastRelation = rel;
                    return null;
                }
                case 'Y': {
                    int typeId = buf.getInt();
                    cstring(buf);                        // namespace
                    String typeName = cstring(buf);
                    if (typeName != null && !typeName.isBlank()) {
                        userTypeNames.put(typeId,
                                typeName.trim().toLowerCase(Locale.ROOT));
                    }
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
                    if (length < 0 || length > buf.remaining()) {
                        return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                                "truncated pgoutput logical message: declared "
                                        + length + " byte(s), " + buf.remaining()
                                        + " remaining"));
                    }
                    buf.position(buf.position() + length);
                    return null;
                }
                case 'I': {
                    int relationId = buf.getInt();
                    Relation relation = relation(relationId);
                    if (relation == null) {
                        return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                                "pgoutput INSERT for unknown relation id " + relationId));
                    }
                    if (buf.get() != 'N') {
                        return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                                "pgoutput INSERT is missing the new tuple"));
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
                    Relation relation = relation(relationId);
                    if (relation == null) {
                        return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                                "pgoutput UPDATE for unknown relation id " + relationId));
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
                                "pgoutput UPDATE is missing the new tuple"));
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
                    Relation relation = relation(relationId);
                    if (relation == null) {
                        return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                                "pgoutput DELETE for unknown relation id " + relationId));
                    }
                    char marker = (char) (buf.get() & 0xFF);
                    if (marker != 'K' && marker != 'O') {
                        return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                                "pgoutput DELETE is missing the old tuple"));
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
                    int options = buf.get() & 0xFF;
                    Set<String> names = new LinkedHashSet<>();
                    for (int i = 0; i < count; i++) {
                        int relationId = buf.getInt();
                        Relation relation = relation(relationId);
                        if (relation == null) {
                            // Dropping an unknown relation would silently turn a TRUNCATE
                            // into a no-op (or a partial one) and advance the slot past it.
                            return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                                    "pgoutput TRUNCATE for unknown relation id " + relationId));
                        }
                        names.add(relation.qualified());
                    }
                    // pgoutput Truncate options: bit 0 = CASCADE, bit 1 = RESTART IDENTITY.
                    return row(PgTestDecodingParser.ParsedChange.truncate(
                            List.copyOf(names), (options & 1) != 0, (options & 2) != 0));
                }
                default:
                    return row(PgTestDecodingParser.ParsedChange.unsupportedEvent(
                            "unsupported pgoutput message '" + type + "'"));
            }
        } catch (RuntimeException e) {
            return row(PgTestDecodingParser.ParsedChange.decodeFailure(
                    "failed to parse pgoutput message '" + type + "': " + e.getMessage()));
        }
    }

    private Relation relation(int relationId) {
        if (relationId == lastRelationId && lastRelation != null) {
            return lastRelation;
        }
        Relation relation = relations.get(relationId);
        if (relation != null) {
            lastRelationId = relationId;
            lastRelation = relation;
        }
        return relation;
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
            List<Column> keys = relation.keyColumns;
            if (count != keys.size()) {
                return new Tuple(null, Set.of(),
                        PgTestDecodingParser.ParsedChange.decodeFailure(
                                "pgoutput tuple has " + count + " column(s), table "
                                        + relation.qualified() + " has "
                                        + relation.columns.size() + " column(s)"));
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
                    // Coerce built-ins by OID; a user-defined enum/domain whose name happens
                    // to collide with a built-in name must stay raw text. PostGIS geometry/
                    // geography are extension types with dynamic OIDs, so resolve their
                    // names from the Type ('Y') message and decode them like test_decoding
                    // does (EWKB bytes), instead of storing raw hex text as a string.
                    String typeName = column.builtinType();
                    if (typeName == null && !userTypeNames.isEmpty()) {
                        // Only an unknown user-defined OID reaches here; known text-like
                        // built-ins carry RAW_TEXT so they never box the OID for a map lookup.
                        Integer oid = column.typeOid();
                        String userType = userTypeNames.get(oid);
                        if ("geometry".equals(userType) || "geography".equals(userType)) {
                            typeName = userType;
                        }
                    }
                    values.putDirect(i, typeName == null || typeName == RAW_TEXT ? raw
                            : PgTestDecodingParser.coerceNormalized(raw, typeName));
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
                                    "unsupported pgoutput tuple format: " + relation.qualified()));
                }
                default:
                    return new Tuple(null, Set.of(),
                            PgTestDecodingParser.ParsedChange.decodeFailure(
                                    "unknown pgoutput tuple column kind: '" + kind + "'"));
            }
        }
        return new Tuple(values, unchanged == null ? Set.of() : unchanged, null);
    }

    private static PgTestDecodingParser.SlotLine row(
            PgTestDecodingParser.ParsedChange change) {
        return PgTestDecodingParser.SlotLine.row(change);
    }

    private String cstring(ByteBuffer buf) {
        int start = buf.position();
        boolean terminated = false;
        while (buf.hasRemaining()) {
            if (buf.get() == 0) {
                terminated = true;
                break;
            }
        }
        if (!terminated) {
            throw new java.nio.BufferUnderflowException();
        }
        int end = buf.position() - 1;
        int length = Math.max(0, end - start);
        if (buf.hasArray()) {
            // pgjdbc's stream buffer is a slice with a non-zero arrayOffset; relative
            // positions must be translated before indexing the backing array.
            return new String(buf.array(), buf.arrayOffset() + start, length, charset);
        }
        byte[] bytes = new byte[length];
        ByteBuffer dup = buf.duplicate();
        dup.position(start);
        dup.get(bytes);
        return new String(bytes, charset);
    }

    private String text(ByteBuffer buf, int length) {
        if (length < 0 || length > buf.remaining()) {
            throw new java.nio.BufferUnderflowException();
        }
        int start = buf.position();
        buf.position(start + length);
        if (buf.hasArray()) {
            return new String(buf.array(), buf.arrayOffset() + start, length, charset);
        }
        byte[] bytes = new byte[length];
        ByteBuffer dup = buf.duplicate();
        dup.position(start);
        dup.get(bytes);
        return new String(bytes, charset);
    }
}
