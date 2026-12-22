package com.qqmu.jync.service.cdc;

import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * Parser for the {@code test_decoding} text output emitted by
 * {@code pg_logical_slot_peek_changes(..., 'include-xids', '1')} /
 * {@code pg_logical_slot_peek_changes}.
 *
 * <p>Typical stream (a committed transaction on {@code public.orders}; captured verbatim
 * from a postgres:16 slot):
 * <pre>
 *   BEGIN 12345
 *   table public.og_nulls: INSERT: id[bigint]:1 note[text]:null
 *   table public.og_full: UPDATE: old-key: id[bigint]:1 name[text]:'a' new-tuple: id[bigint]:1 name[text]:'b'
 *   table public.og_pk: UPDATE: old-key: id[bigint]:1 new-tuple: id[bigint]:2 name[text]:'a'
 *   table public.orders: UPDATE: id[integer]:7 status[text]:'paid'
 *   table public.orders: DELETE: id[integer]:1
 *   COMMIT 12345
 * </pre>
 *
 * <p>Format quirks this parser tolerates:
 * <ul>
 *   <li>Values are written as {@code name[jdbctype-ish]:literal}; strings are single-quoted
 *       with {@code ''} escaping; SQL NULL is rendered as bare lower-case {@code null}
 *       (test_decoding.c: {@code appendStringInfoString(s, "null")}) — matched
 *       case-insensitively for older/odd builds;</li>
 *   <li>UPDATE events print {@code old-key:} + the old image + {@code new-tuple:} + the new
 *       image whenever the old tuple is logged (REPLICA IDENTITY FULL, or a key change);
 *       plain updates print only the new image;</li>
 *   <li>A TOASTed value that was not modified prints as {@code unchanged-toast-datum} —
 *       the real value is not in the stream and must never be written to the target;</li>
 *   <li>An array column's type tag carries its element type's brackets
 *       ({@code tags[text[]]:'…'}) and its value is PG's text representation of the array
 *       ({@code '{a,b}'}), which cannot be bound to a target array column;</li>
 *   <li>Column names are preserved case exactly as PG stored them — a quoted identifier
 *       such as {@code "OrderID"} keeps mixed case here, so the parser must NOT lower-case
 *       them; the caller's {@link CdcTableBinding} uses the exact column name.</li>
 * </ul>
 *
 * <p>Everything we cannot decode (unsupported type, malformed line) surfaces as a skipped
 * row with a reason — never a guess, mirroring {@link SqlRedoParser}'s contract.
 */
public final class PgTestDecodingParser {

    /**
     * The placeholder test_decoding prints for a TOASTed value it cannot reproduce
     * (unchanged by the UPDATE, or an insert that reuses another tuple's on-disk value).
     */
    private static final String UNCHANGED_TOAST = "unchanged-toast-datum";

    /**
     * Parsed in place of the sentinel so it is distinguishable from a quoted text column
     * whose real value happens to be the same literal.
     */
    private static final Object UNCHANGED_TOAST_MARKER = new Object();

    /** format_type_be typmod and whitespace folding; the type vocabulary is per-table. */
    private static final Pattern TYPE_MODIFIER = Pattern.compile("\\([^)]*\\)");
    private static final Pattern TYPE_WHITESPACE = Pattern.compile("\\s+");
    private static final Map<String, String> TYPE_NAMES = new ConcurrentHashMap<>();
    /**
     * Shared compact row schemas keyed by ordered column names; bounded like TYPE_NAMES.
     * Sized above realistic multi-hundred-table projects: evicting an in-use schema on
     * every row would rebuild its name index and break identity fast paths downstream.
     */
    private static final int SCHEMA_CACHE_MAX = 1024;
    private static final Map<List<String>, CompactRow.RowSchema> ROW_SCHEMAS =
            new ConcurrentHashMap<>();
    /**
     * One-entry schema cache for the parser instance: consecutive rows of the same table
     * have identical column names, so this avoids hashing the name list and looking up the
     * global cache on every row. A parser instance belongs to one consumer thread.
     */
    private CompactRow.RowSchema lastParsedSchema;
    /** Reused per-row scratch collections (parser instance is single-threaded). */
    private final List<String> scratchNames = new ArrayList<>();
    private Object[] scratchValues = new Object[16];

    /** "new-tuple:" starts the new image of an UPDATE that logged the old tuple. */
    private static final String NEW_TUPLE_MARKER = "new-tuple:";

    /**
     * test_decoding prints this instead of a tuple image when the tuple is not in the
     * stream — most commonly a DELETE on a table without a primary key or with
     * {@code REPLICA IDENTITY NOTHING}. It is a known, understood gap, not a parse defect.
     */
    private static final String NO_TUPLE_DATA = "(no-tuple-data)";

    /** "old-key:" starts the old image — present exactly when NEW_TUPLE_MARKER is. */
    private static final String OLD_KEY_MARKER = "old-key:";

    /** The kind of event one parsed row represents. */
    public enum Op { INSERT, UPDATE, DELETE, TRUNCATE }

    /**
     * Why a line produced no change. The distinction drives the consumer's strike-out:
     * only {@link #DECODE_FAILURE} means "a change we should have applied could not be
     * decoded" and counts toward parking the project. The other two are normal stream
     * content and must never park a healthy consumer:
     *
     * <ul>
     *   <li>{@link #IGNORABLE} — not a change line at all. test_decoding decodes the
     *       WHOLE database, so any client calling {@code pg_logical_emit_message}
     *       (Debezium heartbeats, application messages) or a two-phase COMMIT puts
     *       lines into this slot that jync never applies;</li>
     *   <li>{@link #UNSUPPORTED_EVENT} — a real change whose kind jync does not mirror
     *       (or a non-row line from the server); surfaced and counted, but the stream is
     *       being decoded fine, so it is not a decode failure;</li>
     *   <li>{@link #VALUE_UNAVAILABLE} — a change whose value {@code test_decoding}
     *       cannot reproduce (an unmodified TOASTed column) or prints in a form jync cannot
     *       apply (an array's text representation). The row cannot be applied, but nothing
     *       is wrong with the decoder: the consumer reports it per table with a throttled
     *       warning, the same way LogMiner reports out-of-line LOBs.</li>
     *   <li>{@link #NO_TUPLE_DATA} — test_decoding printed {@code (no-tuple-data)} instead
     *       of a row image (typically DELETE on a table whose REPLICA IDENTITY logs no
     *       tuple). The line is well-formed; the old image is simply absent. Skipping it
     *       with a throttled warning must not park the whole project as a parse failure.</li>
     * </ul>
     */
    public enum Skip { IGNORABLE, UNSUPPORTED_EVENT, VALUE_UNAVAILABLE, NO_TUPLE_DATA, DECODE_FAILURE }

    /** One decoded row event, ready for {@link CdcEventApplier}. */
    public static final class ParsedChange {
        public final Op op;
        /**
         * Bare "{@code schema.table}" (quotes stripped, case preserved) — matches the
         * binding key and the driver's metadata names.
         */
        public final String qualifiedTable;
        /** Column name (case-preserved) → typed Java value. */
        public final Map<String, Object> row;
        /**
         * The UPDATE's old image (the {@code old-key:} segment), or null when the stream
         * carried none. PostgreSQL logs the old tuple exactly when the new one cannot be
         * located from the new image alone — a key change, or REPLICA IDENTITY FULL — so
         * the caller needs it to delete the row whose primary key moved; upserting the
         * new key alone would leave the old row on the target forever.
         */
        public final Map<String, Object> oldImage;
        /**
         * True when the old tuple was sent as a full replica-identity image (pgoutput 'O'),
         * false for a key-only tuple ('K', even when newer PG pads it with null columns).
         * test_decoding leaves the default based on presence; consumers still verify that
         * every binding column is present.
         */
        public boolean oldImageFull;
        /** Null when the line was cleanly decoded; a human reason when we skipped it. */
        public final String unsupportedReason;
        /** Why this line was skipped, or null for a decoded change. */
        public final Skip skip;
        /**
         * TOASTed columns of an UPDATE this statement did not modify, so test_decoding
         * printed {@code unchanged-toast-datum} instead of the value. They are absent from
         * {@link #row}; the consumer applies the change with an update-only statement so
         * the target keeps their current values. Empty for every other change.
         */
        public final Set<String> unchangedColumns;
        /**
         * Tables truncated by this event, in stream order. Non-empty only for
         * {@link Op#TRUNCATE}; one pgoutput message can name several relations while
         * test_decoding prints them comma-separated on one line.
         */
        public final List<String> truncatedTables;
        /** True when the source statement used TRUNCATE ... CASCADE. */
        public final boolean truncateCascade;
        /** True when the source statement used TRUNCATE ... RESTART IDENTITY. */
        public final boolean truncateRestartIdentity;

        private ParsedChange(Op op, String qualifiedTable, Map<String, Object> row,
                             Map<String, Object> oldImage, String unsupportedReason,
                             Skip skip, Set<String> unchangedColumns) {
            this(op, qualifiedTable, row, oldImage, unsupportedReason, skip, unchangedColumns,
                    List.of(), false, false);
        }

        private ParsedChange(Op op, String qualifiedTable, Map<String, Object> row,
                             Map<String, Object> oldImage, String unsupportedReason,
                             Skip skip, Set<String> unchangedColumns,
                             List<String> truncatedTables, boolean truncateCascade,
                             boolean truncateRestartIdentity) {
            this.op = op;
            this.qualifiedTable = qualifiedTable;
            this.row = row;
            this.oldImage = oldImage;
            this.oldImageFull = oldImage != null;
            this.unsupportedReason = unsupportedReason;
            this.skip = skip;
            this.unchangedColumns = unchangedColumns;
            this.truncatedTables = truncatedTables;
            this.truncateCascade = truncateCascade;
            this.truncateRestartIdentity = truncateRestartIdentity;
        }

        static ParsedChange truncate(List<String> tables, boolean cascade,
                                     boolean restartIdentity) {
            return new ParsedChange(Op.TRUNCATE, null, null, null, null, null, Set.of(),
                    tables == null ? List.of() : List.copyOf(tables), cascade,
                    restartIdentity);
        }

        static ParsedChange ok(Op op, String qt, Map<String, Object> row,
                               Map<String, Object> oldImage) {
            return new ParsedChange(op, qt, row, oldImage, null, null, Set.of());
        }

        static ParsedChange ok(Op op, String qt, Map<String, Object> row,
                               Map<String, Object> oldImage, Set<String> unchangedColumns) {
            return new ParsedChange(op, qt, row, oldImage, null, null,
                    unchangedColumns == null ? Set.of() : Set.copyOf(unchangedColumns));
        }

        static ParsedChange ignorable(String reason) {
            return new ParsedChange(null, null, null, null, reason, Skip.IGNORABLE, Set.of());
        }

        static ParsedChange unsupportedEvent(String reason) {
            return new ParsedChange(null, null, null, null, reason, Skip.UNSUPPORTED_EVENT, Set.of());
        }

        /**
         * The stream decoded fine, but a value it carries cannot be reproduced by
         * {@code test_decoding} — an unmodified TOASTed column prints as
         * {@code unchanged-toast-datum}. The row is skipped either way; this kind lets the
         * consumer count it per table (missing-LOB panel) and throttle the warning instead
         * of treating it as a decode defect.
         */
        static ParsedChange valueUnavailable(String qualifiedTable, String reason) {
            return new ParsedChange(null, qualifiedTable, null, null, reason,
                    Skip.VALUE_UNAVAILABLE, Set.of());
        }

        static ParsedChange noTupleData(Op op, String qualifiedTable, String reason) {
            return new ParsedChange(op, qualifiedTable, null, null, reason,
                    Skip.NO_TUPLE_DATA, Set.of());
        }

        static ParsedChange decodeFailure(String reason) {
            return decodeFailure(null, reason);
        }

        static ParsedChange decodeFailure(String qualifiedTable, String reason) {
            return new ParsedChange(null, qualifiedTable, null, null, reason,
                    Skip.DECODE_FAILURE, Set.of());
        }

        public boolean isSkipped() { return unsupportedReason != null; }
    }

    /**
     * One decoded line from the slot. Rows with {@code txStart} / {@code txEnd} are
     * transaction boundaries — the consumer flushes its buffer on {@code txEnd} and starts
     * a fresh batch.
     */
    public static final class SlotLine {
        public final boolean txStart;
        public final boolean txEnd;
        public final Long xid;
        public final ParsedChange change; // null when txStart/txEnd
        /** Commit wall-clock time from the {@code (at ...)} suffix, or null when absent. */
        public final Long commitMillis;

        private SlotLine(boolean start, boolean end, Long xid, ParsedChange change,
                         Long commitMillis) {
            this.txStart = start;
            this.txEnd = end;
            this.xid = xid;
            this.change = change;
            this.commitMillis = commitMillis;
        }

        static SlotLine start(Long xid) { return new SlotLine(true, false, xid, null, null); }
        static SlotLine commit(Long xid, Long commitMillis) {
            return new SlotLine(false, true, xid, null, commitMillis);
        }
        static SlotLine row(ParsedChange change) {
            return new SlotLine(false, false, null, change, null);
        }
    }

    /**
     * Extracts just the qualified table from a {@code table ...: ...} line without decoding
     * its column payload. Lets the caller drop rows of unselected tables before the
     * expensive value parser runs on test_decoding streams that decode the whole database.
     */
    static String quickQualifiedTable(String line) {
        if (line == null) {
            return null;
        }
        String trimmed = line.trim();
        if (!trimmed.startsWith("table ")) {
            return null;
        }
        int colonIdx = indexOfOutsideDoubleQuotes(trimmed, ':');
        if (colonIdx < 0) {
            return null;
        }
        String tablePart = trimmed.substring(6, colonIdx).trim();
        // TRUNCATE can name several relations on one line ("table a, b: TRUNCATE: ...").
        // The quick pre-filter only answers for a single table; a multi-table line falls
        // through to the full parser, which matches each table individually.
        if (tablePart.indexOf(',') >= 0 && hasTopLevelComma(tablePart)) {
            return null;
        }
        return unquoteQualified(tablePart);
    }

    private static boolean hasTopLevelComma(String text) {
        boolean inQuote = false;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '"') {
                inQuote = !inQuote;
            } else if (c == ',' && !inQuote) {
                return true;
            }
        }
        return false;
    }

    /** Splits a comma-separated list of qualified names, honouring quoted identifiers. */
    private static List<String> splitQualifiedTableList(String list) {
        if (list == null || list.isBlank()) {
            return List.of();
        }
        List<String> tables = new ArrayList<>(2);
        boolean inQuote = false;
        int start = 0;
        for (int i = 0; i <= list.length(); i++) {
            char c = i < list.length() ? list.charAt(i) : ',';
            if (c == '"') {
                inQuote = !inQuote;
            } else if (c == ',' && !inQuote) {
                String item = list.substring(start, i).trim();
                start = i + 1;
                if (!item.isEmpty()) {
                    tables.add(unquoteQualified(item));
                }
            }
        }
        return tables;
    }

    /**
     * Parse one raw {@code data} string from the slot. Never throws — a malformed line
     * returns a {@link SlotLine} carrying a {@link ParsedChange#unsupportedReason} so the
     * consumer counts it as an unsupported row and moves on.
     */
    public SlotLine parse(String line) {
        return parse(line, null);
    }

    /**
     * As {@link #parse(String)}, with the already-unquoted qualified table name from
     * {@link #quickQualifiedTable(String)}. The consumer pre-filters unselected tables with
     * the quick scan; passing the result through avoids unquoting the table name a second
     * time for every selected row on the text transport's hot path.
     */
    public SlotLine parse(String line, String precomputedQualifiedTable) {
        if (line == null || line.isBlank()) {
            return SlotLine.row(ParsedChange.ignorable("blank line"));
        }
        String trimmed = line.trim();
        if (trimmed.startsWith("BEGIN ")) {
            return SlotLine.start(parseXid(trimmed.substring(6)));
        }
        if (trimmed.startsWith("COMMIT ")) {
            String rest = trimmed.substring(7);
            return SlotLine.commit(parseXid(rest), parseCommitTime(rest));
        }
        if (!trimmed.startsWith("table ")) {
            return SlotLine.row(ParsedChange.ignorable("not a row event: " + trimmed));
        }
        // Format: "table <schema>.<table>: <OP>: <payload>". A quoted identifier may
        // itself contain ':' (PG allows any character inside quotes and
        // quote_qualified_identifier prints it verbatim), so the separator is the first
        // colon OUTSIDE double quotes — a plain indexOf(':') split public."audit:2026"
        // in the middle of the name and the whole row was dropped as an unknown op.
        int colonIdx = indexOfOutsideDoubleQuotes(trimmed, ':');
        if (colonIdx < 0) {
            // Sequence/system-object output from some PG-family servers/versions starts with
            // "table " but carries no row operation. It is not a decodable row and nothing is
            // lost by skipping it (Jync mirrors table rows, not sequence values): classify as
            // ignorable so normal nextval() activity neither parks a project nor floods the
            // WARN log once per minute per sequence.
            return SlotLine.row(ParsedChange.ignorable(
                    "sequence/system object is not a data row (missing table separator): " + trimmed));
        }
        String qualified = precomputedQualifiedTable == null
                ? trimmed.substring(6, colonIdx).trim() : null;
        int opIdx = trimmed.indexOf(':', colonIdx + 1);
        if (opIdx < 0) {
            // Observed on KingbaseES test_decoding: nextval() emits
            // "table public.<name>_id_seq:" with no operation or payload.
            return SlotLine.row(ParsedChange.ignorable(
                    "sequence/system object is not a data row (missing operation): " + trimmed));
        }
        String opToken = trimmed.substring(colonIdx + 1, opIdx).trim().toUpperCase(Locale.ROOT);
        String payload = trimmed.substring(opIdx + 1).trim();
        if ("TRUNCATE".equals(opToken)) {
            List<String> tables = precomputedQualifiedTable != null
                    ? List.of(precomputedQualifiedTable)
                    : splitQualifiedTableList(qualified);
            if (tables.isEmpty()) {
                return SlotLine.row(ParsedChange.decodeFailure(
                        "test_decoding TRUNCATE carries no table name: " + trimmed));
            }
            // test_decoding prints "(no-flags)" or space-separated tokens such as
            // "restart_seqs cascade". Treat any restart token as RESTART IDENTITY.
            String flags = payload.toLowerCase(Locale.ROOT);
            boolean restart = flags.contains("restart");
            boolean cascade = flags.contains("cascade");
            return SlotLine.row(ParsedChange.truncate(tables, cascade, restart));
        }
        Op op;
        switch (opToken) {
            case "INSERT": op = Op.INSERT; break;
            case "UPDATE": op = Op.UPDATE; break;
            case "DELETE": op = Op.DELETE; break;
            default: return SlotLine.row(ParsedChange.unsupportedEvent(
                    "unsupported operation " + opToken + " (a sequence/system object or an operation Jync does not mirror): " + trimmed));
        }
        String qualifiedTable = precomputedQualifiedTable != null
                ? precomputedQualifiedTable : unquoteQualified(qualified);
        if (NO_TUPLE_DATA.equalsIgnoreCase(payload)) {
            // Known gap: test_decoding has no row image to print (most often DELETE on a
            // table without a primary key / with REPLICA IDENTITY NOTHING). It is not a
            // malformed column payload and must not count toward PARSE_STRIKE_OUT.
            return SlotLine.row(ParsedChange.noTupleData(op, qualifiedTable,
                    noTupleDataReason(op)));
        }
        // For UPDATE, the old image is a separate value part, not noise: when the key moved
        // the caller must delete the OLD key (the new image alone cannot locate it). For
        // DELETE, every column pair is the key image — parse as-is.
        Map<String, Object> row;
        Map<String, Object> oldImage = null;
        // Plain UPDATEs (no old-key/new-tuple split from REPLICA IDENTITY) carry no
        // marker; checking that first skips a full quote/array-aware scan per row.
        int newIdx = op == Op.UPDATE && payload.indexOf(NEW_TUPLE_MARKER) >= 0
                ? findNewImageStart(payload) : -1;
        if (newIdx >= 0) {
            String oldPart = payload.substring(0, newIdx - NEW_TUPLE_MARKER.length()).trim();
            if (oldPart.startsWith(OLD_KEY_MARKER)) {
                oldPart = oldPart.substring(OLD_KEY_MARKER.length());
            }
            boolean oldNoTuple = NO_TUPLE_DATA.equalsIgnoreCase(oldPart);
            oldImage = oldNoTuple ? null : parseColumns(oldPart);
            String newPart = payload.substring(newIdx).trim();
            if (NO_TUPLE_DATA.equalsIgnoreCase(newPart)) {
                return SlotLine.row(ParsedChange.noTupleData(op,
                        qualifiedTable, noTupleDataReason(op)));
            }
            row = parseColumns(newPart);
            if ((!oldNoTuple && oldImage == null) || row == null) {
                return SlotLine.row(ParsedChange.decodeFailure(qualifiedTable,
                        "test_decoding UPDATE has malformed old/new tuple: " + payload));
            }
        } else if (payload.startsWith(OLD_KEY_MARKER)) {
            // Old image without a new image: the segment we would parse as the new one
            // carries stale values.
            row = null;
        } else {
            row = parseColumns(payload);
        }
        if (row == null) {
            return SlotLine.row(ParsedChange.decodeFailure(qualifiedTable,
                    "test_decoding column data is malformed: " + payload));
        }
        // The old image needs no branch of its own: test_decoding prints the marker for a
        // column it did not modify, so a marker in the old image means the same column is a
        // marker in the new one too — this check catches both. Classifying it as a decode
        // defect instead would let a perfectly healthy project with REPLICA IDENTITY FULL
        // strike out and park over a value the stream simply does not carry.
        // The old image can carry a placeholder even when the new image does not (FULL
        // identity UPDATE whose TOASTed column became inline): clean it independently so
        // the sentinel never reaches key comparison or delete binding.
        if (op == Op.UPDATE && oldImage != null
                && oldImage.containsValue(UNCHANGED_TOAST_MARKER)) {
            oldImage.values().removeIf(value -> value == UNCHANGED_TOAST_MARKER);
        }
        Set<String> unchangedColumns = Set.of();
        if (row.containsValue(UNCHANGED_TOAST_MARKER)) {
            if (op == Op.DELETE) {
                // Under REPLICA IDENTITY FULL a DELETE carries the whole old row, but the
                // applier binds only the key columns — drop what cannot be reproduced.
                row.values().removeIf(value -> value == UNCHANGED_TOAST_MARKER);
            } else if (op == Op.UPDATE) {
                // An unmodified TOASTed column: its value was not changed, so the target's
                // current value is already correct. Drop the placeholder and remember the
                // column; the consumer applies an update-only statement for the rest of the
                // row instead of skipping the whole change.
                Set<String> unchanged = new LinkedHashSet<>();
                row.entrySet().removeIf(entry -> {
                    if (entry.getValue() == UNCHANGED_TOAST_MARKER) {
                        unchanged.add(entry.getKey());
                        return true;
                    }
                    return false;
                });
                unchangedColumns = unchanged;
            } else {
                // INSERT: a new row cannot be written without the value. Writing the literal
                // would silently corrupt the target, so the row is skipped — never guessed.
                // The kind keeps it apart from a decode defect: this is test_decoding's known
                // ceiling on unmodified TOASTed columns, so the consumer counts it per table
                // and throttles the warning the same way LogMiner reports out-of-line LOBs.
                return SlotLine.row(ParsedChange.valueUnavailable(qualifiedTable,
                        "unchanged-toast-datum: test_decoding cannot reproduce a TOASTed value"
                                + " on " + op + " for " + qualifiedTable));
            }
        }
        return SlotLine.row(ParsedChange.ok(op, qualifiedTable, row, oldImage,
                unchangedColumns));
    }

    /**
     * test_decoding prints identifiers through {@code quote_qualified_identifier} /
     * {@code quote_identifier}: a mixed-case or reserved-word name arrives wrapped in double
     * quotes with {@code ""} escaping ({@code table public."Orders": ... "OrderID"[integer]:1}).
     * The driver metadata reports the bare name, so the parser has to strip the quotes and
     * keep the case — otherwise the qualified name never matches the project's table
     * selection (every row silently ignored) and every quoted column key misses the bind
     * list (the column is written as NULL). Unquoted identifiers arrive already folded
     * lower-case by PostgreSQL, so they pass through unchanged.
     */
    static String unquoteQualified(String qualified) {
        // Unquoted identifiers arrive already folded and unambiguous (a dot inside an
        // identifier is only possible when quoted), so the common row pays no split/format.
        if (qualified.indexOf('"') < 0) {
            return qualified;
        }
        String[] parts = splitQualifiedTable(qualified);
        return formatQualified(parts[0], parts[1]);
    }

    /**
     * Splits a qualified table name into {@code {schema, table}} (schema null when
     * unqualified), respecting double-quoted identifiers. Normally the storage form is
     * unquoted ({@code public.Orders}); a component that itself contains a dot or quote is
     * re-quoted by {@link #formatQualified(String, String)} so splitting the display string
     * again cannot mistake an identifier-internal dot for the schema separator.
     */
    static String[] splitQualifiedTable(String qualified) {
        boolean inQuote = false;
        for (int i = 0; i < qualified.length(); i++) {
            char c = qualified.charAt(i);
            if (inQuote) {
                if (c == '"') {
                    if (i + 1 < qualified.length() && qualified.charAt(i + 1) == '"') {
                        i++; // "" escape — still inside the quoted identifier
                    } else {
                        inQuote = false;
                    }
                }
            } else if (i == 0 && c == '"') {
                inQuote = true;
            } else if (c == '.') {
                return new String[]{
                        unquoteIdentifier(qualified.substring(0, i)),
                        unquoteIdentifier(qualified.substring(i + 1))};
            }
        }
        return new String[]{null, unquoteIdentifier(qualified)};
    }

    /** Builds the canonical qualified display name from unquoted schema/table names. */
    static String formatQualified(String schema, String table) {
        if (schema == null || schema.isEmpty()) {
            return displayIdentifier(table);
        }
        return displayIdentifier(schema) + "." + displayIdentifier(table);
    }

    private static String displayIdentifier(String name) {
        if (name == null) {
            return "";
        }
        // Quote only when a dot would make the display ambiguous (or a leading quote would
        // look like an opening delimiter). Other mixed-case/quoted content keeps the
        // historical unquoted display form.
        if (name.indexOf('.') < 0 && !name.startsWith("\"")) {
            return name;
        }
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }

    /**
     * Index of the first {@code target} outside double quotes, or -1. A doubled quote
     * ({@code ""}) toggles twice and stays inside the identifier — the same scan
     * {@link #unquoteQualified} runs.
     */
    private static int indexOfOutsideDoubleQuotes(String text, char target) {
        boolean inQuote = false;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '"') {
                inQuote = !inQuote;
            } else if (c == target && !inQuote) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Index just past the closing quote of the identifier opening at {@code open}
     * ({@code ""} counts as an escaped quote), or the string length when it never closes.
     */
    private static int endOfQuotedIdentifier(String body, int open) {
        int i = open + 1;
        while (i < body.length()) {
            if (body.charAt(i) == '"') {
                if (i + 1 < body.length() && body.charAt(i + 1) == '"') {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            i++;
        }
        return body.length();
    }

    /**
     * Index of the ']' closing the type tag that starts at {@code from}, or -1 when there
     * is none. A tag may hold ']' of its own ({@code integer[]}, {@code numeric(10,2)[]}),
     * so the terminator is identified by what follows it: the ':' separating type from
     * value (the caller skips whitespace after the tag before expecting that colon).
     */
    private static int endOfTypeTag(String body, int from) {
        for (int i = from; i < body.length(); i++) {
            if (body.charAt(i) != ']') {
                continue;
            }
            int j = i + 1;
            while (j < body.length() && Character.isWhitespace(body.charAt(j))) {
                j++;
            }
            if (j < body.length() && body.charAt(j) == ':') {
                return i;
            }
        }
        return -1;
    }

    /** Whether a test_decoding type tag names an array ({@code integer[]}, {@code text[]}…). */
    private static boolean isArrayType(String type) {
        return type != null && type.trim().endsWith("[]");
    }

    /** A single quoted identifier with its {@code ""} escapes resolved, or the input as-is. */
    static String unquoteIdentifier(String identifier) {
        String name = identifier.trim();
        if (name.length() < 2 || name.charAt(0) != '"' || name.charAt(name.length() - 1) != '"') {
            return name;
        }
        return name.substring(1, name.length() - 1).replace("\"\"", "\"");
    }

    /**
     * Reads the xid from the rest of a BEGIN/COMMIT line. Only the leading token is the
     * xid — vanilla PostgreSQL appends {@code " (at <timestamp>)"} and openGauss appends
     * {@code " (at <timestamp>) CSN <n>"}, so parsing the whole remainder returned null
     * on both (measured on postgres:16 and openGauss 5.0.0).
     */
    private static Long parseXid(String s) {
        if (s == null) {
            return null;
        }
        String trimmed = s.trim();
        int space = trimmed.indexOf(' ');
        String token = space < 0 ? trimmed : trimmed.substring(0, space);
        try {
            return Long.parseLong(token);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * Reads the {@code (at <timestamp>)} suffix that {@code include-timestamp '1'} (vanilla
     * PostgreSQL) and openGauss always emit on COMMIT. This is the only real commit time the
     * slot gives us — the arrival clock is not latency — so a missing or unparseable suffix
     * must yield null rather than a guessed value.
     */
    private static Long parseCommitTime(String rest) {
        if (rest == null) {
            return null;
        }
        int at = rest.indexOf("(at ");
        int end = at < 0 ? -1 : rest.indexOf(')', at);
        if (end < 0) {
            return null;
        }
        String raw = rest.substring(at + 4, end).trim();
        int sep = raw.indexOf(' ');
        if (sep > 0) {
            raw = raw.substring(0, sep) + 'T' + raw.substring(sep + 1).replace(" ", "");
        }
        // openGauss/BISQL print "+0530"; ISO_OFFSET_DATE_TIME wants "+05:30". Only touch a
        // trailing 5-character offset — dashes inside the date must be left alone.
        int sign = Math.max(raw.lastIndexOf('+'), raw.lastIndexOf('-'));
        if (sign > 0 && raw.length() - sign == 5 && raw.charAt(sign + 3) != ':') {
            raw = raw.substring(0, sign + 3) + ":" + raw.substring(sign + 3);
        }
        try {
            return OffsetDateTime.parse(raw, DateTimeFormatter.ISO_OFFSET_DATE_TIME)
                    .toInstant().toEpochMilli();
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * Shared schema for one ordered column-name signature; bounded cache. Package-private
     * so CdcTableBinding and PgOutputParser resolve the same instance: parsers and bindings
     * then compare schemas by identity on every row instead of Arrays.equals over all
     * column names.
     */
    static CompactRow.RowSchema schemaFor(List<String> names) {
        CompactRow.RowSchema schema = ROW_SCHEMAS.get(names);
        if (schema != null) {
            return schema;
        }
        List<String> key = List.copyOf(names);
        if (ROW_SCHEMAS.size() >= SCHEMA_CACHE_MAX) {
            // Evict one arbitrary entry instead of clearing the whole map: a full clear
            // makes every other table rebuild its schema on the next row.
            java.util.Iterator<List<String>> it = ROW_SCHEMAS.keySet().iterator();
            if (it.hasNext()) {
                it.next();
                it.remove();
            }
        }
        return ROW_SCHEMAS.computeIfAbsent(key, CompactRow.RowSchema::new);
    }

    private static String noTupleDataReason(Op op) {
        if (op == Op.DELETE) {
            return "no-tuple-data: DELETE has no old tuple (the source table may lack a primary key or use REPLICA IDENTITY NOTHING)";
        }
        return "no-tuple-data: test_decoding produced no tuple for this " + op;
    }

    /**
     * Parse "col[type]:val col2[type]:'quoted val with '' inside' ...". The caller hands
     * in one image — the whole payload for INSERT/DELETE, and the already-split
     * {@code old-key:} / {@code new-tuple:} segments for an UPDATE.
     */
    private CompactRow.RowSchema parsedSchema(List<String> names) {
        CompactRow.RowSchema last = lastParsedSchema;
        if (last != null && last.names.length == names.size()) {
            boolean same = true;
            for (int i = 0; i < last.names.length; i++) {
                if (!java.util.Objects.equals(names.get(i), last.names[i])) {
                    same = false;
                    break;
                }
            }
            if (same) {
                return last;
            }
        }
        CompactRow.RowSchema schema = schemaFor(names);
        lastParsedSchema = schema;
        return schema;
    }

    private Map<String, Object> parseColumns(String payload) {
        String body = payload;
        List<String> names = scratchNames;
        names.clear();
        // Dense reusable value array: no per-row ArrayList/array allocation on the
        // text-decoding fallback hot path.
        Object[] values = scratchValues;
        int valueCount = 0;
        int i = 0;
        int n = body.length();
        while (i < n) {
            // skip whitespace
            while (i < n && Character.isWhitespace(body.charAt(i))) i++;
            if (i >= n) break;
            // read column name up to '['; a quoted identifier is skipped as one unit
            // because the name itself may contain '[' (PG allows it inside quotes) and a
            // plain indexOf('[') truncated such a name mid-way, leaving the type tag
            // garbled and the column unmatched at bind time.
            int nameEnd = body.charAt(i) == '"'
                    ? body.indexOf('[', endOfQuotedIdentifier(body, i))
                    : body.indexOf('[', i);
            if (nameEnd < 0) return null;
            String name = unquoteIdentifier(body.substring(i, nameEnd).trim());
            // Read the type tag up to the ']' that closes it. Not the FIRST ']': an array
            // tag prints its element type's brackets too ({@code integer[]}), so a plain
            // indexOf(']') stopped inside the tag, left "integer[" as the type and the
            // cursor on the stray ']' — every row of a table with an array column then
            // failed as a malformed payload, and six consecutive ones parked the project
            // as PARSE_STRIKE_OUT.
            int typeEnd = endOfTypeTag(body, nameEnd + 1);
            if (typeEnd < 0) return null;
            String type = body.substring(nameEnd + 1, typeEnd);
            i = typeEnd + 1;
            // skip whitespace before ':'
            while (i < n && Character.isWhitespace(body.charAt(i))) i++;
            if (i >= n || body.charAt(i) != ':') return null;
            i++; // consume ':'
            // read value: either null (bare word up to whitespace), or a quoted string, or
            // an unquoted token up to whitespace.
            Object value;
            // test_decoding prints SQL NULL as lower-case "null"; old builds/fixtures may
            // carry "NULL" — match case-insensitively, but never a longer word such as
            // "nullable" (hence the trailing-boundary check).
            if (i + 4 <= n && body.regionMatches(true, i, "null", 0, 4)
                    && (i + 4 == n || Character.isWhitespace(body.charAt(i + 4)))) {
                value = null;
                i += 4;
            } else if (i < n && (body.charAt(i) == 'E' || body.charAt(i) == 'e')
                    && i + 1 < n && body.charAt(i + 1) == '\'') {
                // test_decoding quotes through quote_literal_cstr: a value containing a
                // backslash is emitted as an escape string, E'...' with backslashes (and
                // quotes) doubled. Treating the E as an unquoted token corrupted such values
                // (Windows paths, JSON unicode escapes, bytea hex output) or dropped the whole
                // row when a space split the token.
                EString parsed = readEscapeString(body, i + 2);
                if (parsed == null) {
                    return null;
                }
                value = parsed.value();
                i = parsed.next();
            } else if (i < n && body.charAt(i) == '\'') {
                // Fast path: scan for the closing quote once; only values carrying a
                // doubled-quote escape need the StringBuilder rewrite. Most text values
                // have no escapes, so this avoids a char-by-char copy on every cell.
                int quoteStart = i;
                int scan = i + 1;
                boolean escaped = false;
                while (scan < n) {
                    char c = body.charAt(scan);
                    if (c == '\'') {
                        if (scan + 1 < n && body.charAt(scan + 1) == '\'') {
                            escaped = true;
                            scan += 2;
                            continue;
                        }
                        break;
                    }
                    scan++;
                }
                if (scan >= n) {
                    return null; // unterminated string literal: malformed payload
                }
                if (!escaped) {
                    value = body.substring(quoteStart + 1, scan);
                } else {
                    StringBuilder sb = new StringBuilder(scan - quoteStart);
                    int k = quoteStart + 1;
                    while (k < scan) {
                        char c = body.charAt(k);
                        if (c == '\'') {
                            sb.append('\'');
                            k += 2; // doubled quote escape
                        } else {
                            sb.append(c);
                            k++;
                        }
                    }
                    value = sb.toString();
                }
                i = scan + 1;
            } else if (isArrayType(type) && arrayBraceIndex(body, i) >= 0) {
                // test_decoding prints an array unquoted but its text form can contain
                // spaces inside quoted elements ({a b,c}); stopping at whitespace would
                // truncate it. Scan to the matching brace, honouring quoted elements and
                // their backslash escapes, and keep the literal verbatim: the target
                // driver binds it as text (stringtype=unspecified on PG targets lets the
                // server parse it back into the array column; other targets store text).
                int start = i;
                int depth = 0;
                boolean quoted = false;
                while (i < n) {
                    char c = body.charAt(i);
                    if (quoted) {
                        if (c == '\\' && i + 1 < n) {
                            i += 2;
                            continue;
                        }
                        if (c == '"') {
                            quoted = false;
                        }
                        i++;
                        continue;
                    }
                    if (c == '"') {
                        quoted = true;
                    } else if (c == '{') {
                        depth++;
                    } else if (c == '}') {
                        depth--;
                        if (depth <= 0) {
                            i++;
                            break;
                        }
                    }
                    i++;
                }
                value = body.substring(start, i);
            } else {
                int start = i;
                while (i < n && !Character.isWhitespace(body.charAt(i))) i++;
                String token = body.substring(start, i);
                // Unquoted by construction: a text column is always printed quoted, so this
                // exact token can only be test_decoding's TOAST placeholder, never data.
                value = UNCHANGED_TOAST.equals(token) ? UNCHANGED_TOAST_MARKER : token;
            }
            // Coerce scalar values by their declared jdbc type, including quoted ones:
            // test_decoding prints temporal/numeric/bytea literals quoted too, and target
            // drivers reject String → bigint/numeric/timestamp assignments on PostgreSQL
            // ("column is of type bigint but expression is of type character varying").
            // Types not recognised by coerceByType keep the raw text unchanged.
            if (value instanceof String s) {
                value = coerceByType(s, type);
            }
            names.add(name);
            if (valueCount == values.length) {
                values = java.util.Arrays.copyOf(values, values.length * 2);
                scratchValues = values;
            }
            values[valueCount++] = value;
        }
        CompactRow row = parsedSchema(names).newDenseRow();
        for (int j = 0; j < valueCount; j++) {
            row.putDirect(j, values[j]);
            values[j] = null;   // do not retain row payloads in the long-lived scratch array
        }
        return row;
    }

    /** One decoded {@code E'...'} literal and the index just past its closing quote. */
    private record EString(String value, int next) {
    }

    /**
     * PostgreSQL escape-string rules for the escapes {@code quote_literal_cstr} can emit
     * ({@code \\}, {@code ''}) plus the standard C escapes; an unknown escape yields the
     * escaped character itself, exactly like the server.
     */
    private static EString readEscapeString(String body, int start) {
        int n = body.length();
        int i = start;
        StringBuilder sb = new StringBuilder();
        boolean closed = false;
        while (i < n) {
            char c = body.charAt(i);
            if (c == '\'') {
                if (i + 1 < n && body.charAt(i + 1) == '\'') {
                    sb.append('\'');
                    i += 2;
                    continue;
                }
                i++; // closing quote
                closed = true;
                break;
            }
            if (c != '\\' || i + 1 >= n) {
                sb.append(c);
                i++;
                continue;
            }
            char e = body.charAt(i + 1);
            switch (e) {
                case '\\' -> { sb.append('\\'); i += 2; }
                case '\'' -> { sb.append('\''); i += 2; }
                case 'n' -> { sb.append('\n'); i += 2; }
                case 't' -> { sb.append('\t'); i += 2; }
                case 'r' -> { sb.append('\r'); i += 2; }
                case 'b' -> { sb.append('\b'); i += 2; }
                case 'f' -> { sb.append('\f'); i += 2; }
                case 'v' -> { sb.append('\u000B'); i += 2; }
                case 'x', 'X' -> {
                    int[] hex = readHex(body, i + 2, 2);
                    if (hex[0] >= 0) {
                        sb.append((char) hex[0]);
                        i = hex[1];
                    } else {
                        sb.append('x');
                        i += 2;
                    }
                }
                case 'u', 'U' -> {
                    int digits = e == 'u' ? 4 : 8;
                    int[] hex = readHex(body, i + 2, digits);
                    if (hex[0] >= 0 && hex[1] == i + 2 + digits) {
                        sb.appendCodePoint(hex[0]);
                        i = hex[1];
                    } else {
                        sb.append(e);
                        i += 2;
                    }
                }
                default -> {
                    if (e >= '0' && e <= '7') {
                        int value = 0;
                        int end = i + 1;
                        while (end < n && end < i + 4 && body.charAt(end) >= '0'
                                && body.charAt(end) <= '7') {
                            value = value * 8 + (body.charAt(end) - '0');
                            end++;
                        }
                        sb.append((char) (value & 0xFF));
                        i = end;
                    } else {
                        // Unknown escape: PostgreSQL keeps the escaped character.
                        sb.append(e);
                        i += 2;
                    }
                }
            }
        }
        return closed ? new EString(sb.toString(), i) : null;
    }

    /**
     * Reads up to {@code maxDigits} hex digits. Returns {@code {value, nextIndex}}; value is
     * -1 when no digit was consumed.
     */
    private static int[] readHex(String body, int from, int maxDigits) {
        int value = 0;
        int i = from;
        int n = body.length();
        int consumed = 0;
        while (i < n && consumed < maxDigits) {
            int digit = Character.digit(body.charAt(i), 16);
            if (digit < 0) {
                break;
            }
            value = value * 16 + digit;
            i++;
            consumed++;
        }
        return consumed == 0 ? new int[] {-1, from} : new int[] {value, i};
    }

    /**
     * P2-2: locate the start of an UPDATE's new image. test_decoding prints
     * {@code old-key: <old image> new-tuple: <new image>}
     * (test_decoding.c, {@code pg_decode_change}), so the separator is the literal word
     * {@code new-tuple:} standing at a whitespace boundary. Scanning quote-aware keeps a
     * quoted old-image value ('see new-tuple: x') from matching; the boundary check keeps
     * a quoted identifier ({@code "new-tuple"}) or a type tag from matching too.
     *
     * @return index just past the marker, or -1 when absent
     */
    static int findNewImageStart(String body) {
        boolean inQuote = false;
        boolean escapeString = false;
        boolean inIdentifier = false;
        for (int i = 0; i < body.length(); i++) {
            char c = body.charAt(i);
            if (inQuote) {
                if (escapeString && c == '\\') {
                    i++; // E'...' backslash escape: the next character is literal data
                    continue;
                }
                if (c == '\'') {
                    if (i + 1 < body.length() && body.charAt(i + 1) == '\'') {
                        i++; // '' escape — still inside the string
                    } else {
                        inQuote = false;
                        escapeString = false;
                    }
                }
                continue;
            }
            // Quoted identifiers are skipped as a unit too: test_decoding prints a name
            // that needs quoting inside double quotes, and a name containing an apostrophe
            // ("it's") would otherwise open a pseudo-literal that swallows the real marker
            // — the UPDATE is then refused as "old image without a new image" and, after
            // the strike-out cap, the project parks over a perfectly decodable change.
            if (inIdentifier) {
                if (c == '"') {
                    if (i + 1 < body.length() && body.charAt(i + 1) == '"') {
                        i++; // "" escape — still inside the identifier
                    } else {
                        inIdentifier = false;
                    }
                }
                continue;
            }
            if (c == '\'') {
                inQuote = true;
                escapeString = isEscapeStringPrefix(body, i);
            } else if (c == '"') {
                inIdentifier = true;
            } else if (c == '{' || (c == '[' && arrayBraceIndex(body, i) >= 0)) {
                // test_decoding prints array values unquoted; an apostrophe or marker text
                // inside {it's} / {" new-tuple: "} is data, not SQL syntax. Arrays with
                // non-default lower bounds carry a "[lo:hi]=" prefix before the brace.
                int brace = arrayBraceIndex(body, i);
                i = skipArrayLiteral(body, brace >= 0 ? brace : i);
            } else if (isMarkerAt(body, i, NEW_TUPLE_MARKER)) {
                return i + NEW_TUPLE_MARKER.length();
            }
        }
        return -1;
    }

    /**
     * Index of the opening brace of an unquoted PostgreSQL array at {@code start}, or -1.
     * Accepts both plain {@code {..}} and the dimension-prefixed form
     * {@code [lo:hi]={..}} (and multiple {@code [lo:hi]} prefixes).
     */
    private static int arrayBraceIndex(String body, int start) {
        int n = body.length();
        if (start < 0 || start >= n) {
            return -1;
        }
        if (body.charAt(start) == '{') {
            return start;
        }
        if (body.charAt(start) != '[') {
            return -1;
        }
        int j = start;
        while (j < n && body.charAt(j) == '[') {
            int close = body.indexOf(']', j + 1);
            if (close < 0 || close == j + 1) {
                return -1;
            }
            for (int k = j + 1; k < close; k++) {
                char c = body.charAt(k);
                if (!((c >= '0' && c <= '9') || c == ':' || c == '-')) {
                    return -1;
                }
            }
            j = close + 1;
        }
        return j + 1 < n && body.charAt(j) == '=' && body.charAt(j + 1) == '{'
                ? j + 1 : -1;
    }

    /**
     * Returns the index of the {@code }} closing the array literal starting at {@code open}
     * (or the last index when unterminated). Double-quoted elements and backslash escapes
     * are respected; single quotes are literal array content and never open SQL strings.
     */
    private static int skipArrayLiteral(String body, int open) {
        int depth = 0;
        boolean inDouble = false;
        for (int j = open; j < body.length(); j++) {
            char c = body.charAt(j);
            if (inDouble) {
                if (c == '\\' && j + 1 < body.length()) {
                    j++;
                } else if (c == '"') {
                    inDouble = false;
                }
                continue;
            }
            if (c == '"') {
                inDouble = true;
            } else if (c == '{') {
                depth++;
            } else if (c == '}') {
                depth--;
                if (depth <= 0) {
                    return j;
                }
            }
        }
        return body.length() - 1;
    }

    /** True when the quote at {@code quoteIndex} opens a PostgreSQL {@code E'...'} literal. */
    private static boolean isEscapeStringPrefix(String body, int quoteIndex) {
        if (quoteIndex == 0) {
            return false;
        }
        char prefix = body.charAt(quoteIndex - 1);
        if (prefix != 'E' && prefix != 'e') {
            return false;
        }
        if (quoteIndex >= 2) {
            char before = body.charAt(quoteIndex - 2);
            if (Character.isLetterOrDigit(before) || before == '_') {
                return false;
            }
        }
        return true;
    }

    /** {@code marker} starts at {@code i}, preceded by whitespace (or the payload start)
     * and followed by whitespace or the end — i.e. a standalone token. */
    private static boolean isMarkerAt(String body, int i, String marker) {
        if (!body.startsWith(marker, i)) {
            return false;
        }
        if (i > 0 && !Character.isWhitespace(body.charAt(i - 1))) {
            return false;
        }
        int end = i + marker.length();
        return end == body.length() || Character.isWhitespace(body.charAt(end));
    }

    /**
     * Lower-cased type tag with the typmod stripped ({@code numeric(10,2)} → {@code numeric}),
     * memoized per raw spelling: this runs for every unquoted value and the distinct tags of
     * a table are a handful. {@link String#replaceAll} compiles a pattern on every call.
     */
    private static String normalizedType(String type) {
        String cached = TYPE_NAMES.get(type);
        if (cached != null) {
            return cached;
        }
        String t = TYPE_WHITESPACE.matcher(
                TYPE_MODIFIER.matcher(type.toLowerCase(Locale.ROOT)).replaceAll(""))
                .replaceAll(" ").trim();
        if (TYPE_NAMES.size() > 512) {
            TYPE_NAMES.clear();
        }
        TYPE_NAMES.put(type, t);
        return t;
    }

    /**
     * Convert an unquoted scalar literal to the Java type matching the JDBC type tag
     * emitted by test_decoding (e.g. {@code int4}, {@code int8}, {@code numeric}, {@code float8}).
     * Strings that fail to parse fall back to their raw text — never throw, because a
     * malformed value must surface as a skipped row one level up, not crash the consumer.
     */
    static Object coerceByType(String raw, String type) {
        if (type == null || raw.isEmpty()) {
            return raw;
        }
        // format_type_be 带 typmod：numeric(10,2)、timestamp(3) without time zone、timestamptz(3)。
        // 剥括号修饰并折叠空白，否则全词 switch 落空退化为 String：带偏移的 timestamptz(p)
        // 在 Oracle/TDengine 目标上以 VARCHAR2 绑触发 ORA-01843/01861 停车。
        return coerceNormalized(raw, normalizedType(type));
    }

    /**
     * Coercion for a type name already produced by {@link #normalizedType(String)} or by
     * PgOutputParser's built-in OID switch (always lower-case, typmod-free). Skips the
     * TYPE_NAMES ConcurrentHashMap lookup on the keyed binary decode path's per-cell hot
     * path.
     */
    static Object coerceNormalized(String raw, String t) {
        if (t == null || raw.isEmpty()) {
            return raw;
        }
        try {
            switch (t) {
                case "int2":
                case "smallint":
                case "int4":
                case "integer":
                    return Integer.valueOf(raw);
                case "oid":
                    // OID is unsigned 32-bit (0..4294967295); Integer.valueOf used to throw
                    // above 2^31-1 and silently fall back to raw String on every row.
                    return Long.valueOf(raw);
                case "int8":
                case "bigint":
                    return Long.valueOf(raw);
                case "float4":
                case "real":
                case "float8":
                case "double precision":
                    return Double.valueOf(raw);
                case "numeric":
                case "decimal":
                    // P1-4: numeric keeps up to 38 digits — a Double would silently
                    // round it to ~16 and the target row no longer matches the source.
                    return new java.math.BigDecimal(raw);
                case "money":
                    return parseMoney(raw);
                case "bool":
                case "boolean":
                    // test_decoding prints bool as 't'/'f' or 'true'/'false' — P2-1:
                    // case-insensitive; the old equals("t") silently turned 'T' into false.
                    return raw.equalsIgnoreCase("t") || raw.equalsIgnoreCase("true");
                case "bytea":
                    // P2-1: default bytea_output=hex prints \x48656c6c6f — decode to a
                    // real byte[] so target drivers can bind it; the raw "\x..." string
                    // fails against bytea/blob columns on every target.
                    return parseBytea(raw);
                case "bit":
                    // PostgreSQL prints bit strings as 0/1 text. The target column is
                    // the integer the structure sync built for BIT(n>1) (BIT(1) may be
                    // boolean), and binding the string directly lets the server parse
                    // "1010" as decimal 1010 — silent corruption. Parse the bits.
                    // test_decoding wraps the output as B'1010' (or X'...' for hex).
                    //
                    // varbit maps to a varbit/text target (pgjdbc reports it as OTHER),
                    // so it keeps the bare bit literal rather than becoming a number —
                    // still with the B'...' wrapper stripped.
                    return parseBitString(unwrapBitLiteral(raw));
                case "varbit":
                case "bit varying":
                    return unwrapBitLiteral(raw);
                case "geometry":
                case "geography":
                    // PostGIS renders the value as hex EWKB (no \x prefix). The target
                    // column is bytea/BLOB, where the hex text fails to parse; decode it
                    // so baseline and CDC land the same bytes.
                    return parseEwkb(raw);
                case "timestamp":
                case "timestamp without time zone":
                case "abstime":
                    // Format: 'YYYY-MM-DD HH:MM:SS.fffffffff' (microsecond precision).
                    // The PG JDBC driver does not coerce String → timestamp on setObject,
                    // so we hand it a real java.sql.Timestamp.
                    return java.sql.Timestamp.valueOf(raw);
                case "timestamptz":
                case "timestamp with time zone":
                    return parseTimestamptz(raw);
                case "date":
                    return java.sql.Date.valueOf(raw);
                case "time":
                case "time without time zone":
                    return java.sql.Time.valueOf(raw);
                case "timetz":
                case "time with time zone":
                    return parseTimetz(raw);
                default:
                    // text, varchar, uuid, json, jsonb, unknown — keep as String.
                    return raw;
            }
        } catch (Exception e) {
            // NumberFormatException / IllegalArgumentException on timestamp parse — fall back
            // to the raw string rather than crashing the consumer.
            return raw;
        }
    }

    // —— P1-4 coercion helpers ——

    /**
     * P2-1: bytea hex output ({@code \x48656c6c6f}, emitted by default
     * {@code bytea_output=hex}) decodes to byte[]. Anything else — escape-format output,
     * odd digit count, non-hex characters — returns the raw string (the old behavior):
     * guessing at binary content is worse than an honest fallback.
     */
    private static Object parseBytea(String raw) {
        // Do NOT trim: under bytea_output=escape leading/trailing 0x20 bytes are emitted
        // as literal spaces and belong to the value. Hex output never carries padding.
        String body = raw;
        if (body.startsWith("\\x") || body.startsWith("\\X")) {
            String hex = body.substring(2);
            if (hex.length() % 2 != 0) {
                return raw;
            }
            byte[] out = new byte[hex.length() / 2];
            for (int i = 0; i < out.length; i++) {
                int hi = Character.digit(hex.charAt(i * 2), 16);
                int lo = Character.digit(hex.charAt(i * 2 + 1), 16);
                if (hi < 0 || lo < 0) {
                    return raw;
                }
                out[i] = (byte) ((hi << 4) | lo);
            }
            return out;
        }
        // bytea_output=escape: printable ASCII as-is, backslash as \\, other bytes as
        // three octal digits. Anything that does not parse cleanly keeps the old text.
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream(body.length());
        for (int i = 0; i < body.length(); ) {
            char c = body.charAt(i);
            if (c == '\\') {
                if (i + 1 < body.length() && body.charAt(i + 1) == '\\') {
                    out.write(0x5C);
                    i += 2;
                    continue;
                }
                if (i + 3 < body.length()) {
                    int value = 0;
                    boolean octal = true;
                    for (int j = 1; j <= 3; j++) {
                        int digit = body.charAt(i + j) - '0';
                        if (digit < 0 || digit > 7) {
                            octal = false;
                            break;
                        }
                        value = value * 8 + digit;
                    }
                    if (octal && value <= 0xFF) {
                        out.write(value);
                        i += 4;
                        continue;
                    }
                }
                return raw;
            }
            if (c > 0x7F) {
                return raw;
            }
            out.write(c);
            i++;
        }
        return out.toByteArray();
    }

    /**
     * Strips PostgreSQL's bit-string literal wrapper emitted by test_decoding
     * ({@code B'1010'}; {@code X'...'} is accepted defensively and expanded to bits).
     * Returns the input unchanged when it does not carry a valid literal wrapper.
     */
    static String unwrapBitLiteral(String raw) {
        if (raw == null) {
            return null;
        }
        String s = raw.trim();
        if (s.length() < 3 || s.charAt(1) != '\''
                || s.charAt(s.length() - 1) != '\'') {
            return raw;
        }
        char prefix = s.charAt(0);
        String body = s.substring(2, s.length() - 1);
        if (prefix == 'B' || prefix == 'b') {
            for (int i = 0; i < body.length(); i++) {
                char c = body.charAt(i);
                if (c != '0' && c != '1') {
                    return raw;
                }
            }
            return body;
        }
        if (prefix == 'X' || prefix == 'x') {
            StringBuilder bits = new StringBuilder(body.length() * 4);
            for (int i = 0; i < body.length(); i++) {
                int digit = Character.digit(body.charAt(i), 16);
                if (digit < 0) {
                    return raw;
                }
                for (int shift = 3; shift >= 0; shift--) {
                    bits.append((digit >> shift) & 1);
                }
            }
            return bits.toString();
        }
        return raw;
    }

    /** A fixed/variable bit string ({@code 1010}) as its unsigned integer value. */
    static Object parseBitString(String raw) {
        String body = raw.trim();
        if (body.isEmpty()) {
            return raw;
        }
        for (int i = 0; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c != '0' && c != '1') {
                return raw;
            }
        }
        return new java.math.BigInteger(body, 2);
    }

    /**
     * PostGIS {@code geometry}/{@code geography} text is hex EWKB without a {@code \x}
     * prefix. Decode when the whole value is hex with an even digit count; anything else
     * keeps the raw string rather than guessing at binary content.
     */
    static Object parseEwkb(String raw) {
        String body = raw.trim();
        if (body.isEmpty() || body.length() % 2 != 0) {
            return raw;
        }
        byte[] out = new byte[body.length() / 2];
        for (int i = 0; i < out.length; i++) {
            int hi = Character.digit(body.charAt(i * 2), 16);
            int lo = Character.digit(body.charAt(i * 2 + 1), 16);
            if (hi < 0 || lo < 0) {
                return raw;
            }
            out[i] = (byte) ((hi << 4) | lo);
        }
        return out;
    }

    /**
     * money is printed with the locale's decorations: {@code $9.99}, {@code -$1,234.56},
     * {@code 1.234,56 €} (European style, where '.' groups thousands and ',' is the decimal
     * point) or {@code ($0.50)} for negatives under some lc_monetary settings.
     *
     * <p>The decimal point is the LAST '.' or ',' in the value; every earlier separator is
     * thousands grouping. That one rule resolves both conventions — {@code $1,234.56} ends
     * on '.', {@code 1.234,56} ends on ',' — without consulting the locale. money always
     * carries its fraction digits (two in the usual locales), so a trailing separator is
     * not a thousands marker. Unparseable text propagates to {@link #coerceByType}'s
     * catch → raw fallback.
     */
    private static Object parseMoney(String raw) {
        return com.qqmu.jync.util.MoneyText.parse(raw);
    }

    /**
     * test_decoding emits timestamptz with a trailing UTC offset
     * ({@code 2026-10-13 10:00:00.123456+08}, {@code +05:30}, {@code +0530}) which
     * {@link java.sql.Timestamp#valueOf(String)} rejects — the old code fell back to the
     * raw string and the target bind failed. Parse instant-correct (same semantics as the
     * baseline path's rs.getTimestamp); when no offset is present, fall back to the
     * wall-time parse.
     */
    private static Object parseTimestamptz(String raw) {
        String body = raw.trim();
        java.util.regex.Matcher m = TZ_OFFSET_SUFFIX.matcher(body);
        if (m.find()) {
            try {
                java.time.LocalDateTime ldt = java.time.LocalDateTime.parse(
                        body.substring(0, m.start()).trim().replace(' ', 'T'));
                java.time.ZoneOffset offset = java.time.ZoneOffset.of(m.group());
                // Keep the OffsetDateTime, exactly like the baseline reader: a Timestamp
                // loses the zone, so Kafka/Redis rendered the value in the JVM zone and the
                // snapshot and the CDC upsert disagreed for the same row.
                return java.time.OffsetDateTime.of(ldt, offset);
            } catch (RuntimeException e) {
                // malformed offset or body — fall through to the wall-time parse
            }
        }
        return java.sql.Timestamp.valueOf(body);
    }

    /**
     * timetz keeps its UTC offset as text. A TIMETZ target is PostgreSQL, whose
     * {@code stringtype=unspecified} connection lets the server parse the literal back with
     * its offset; stripping it into {@code java.sql.Time} made the target attach its own
     * session offset instead (10:00+05:30 became 10:00+00:00). Non-PG targets have no
     * zone-bearing time type, and the binder drops the offset for their plain TIME column.
     */
    private static Object parseTimetz(String raw) {
        return raw.trim();
    }

    /** Trailing UTC offset: {@code +HH}, {@code +HHMM} or {@code +HH:MM}. */
    private static final java.util.regex.Pattern TZ_OFFSET_SUFFIX =
            java.util.regex.Pattern.compile("[+-]\\d{2}(:?\\d{2})?$");
}
