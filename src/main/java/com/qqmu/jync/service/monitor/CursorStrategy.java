package com.qqmu.jync.service.monitor;

import java.sql.Types;
import java.util.List;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;

import lombok.Getter;

/**
 * How incremental changes are detected for one table.
 *
 * <p>The strategy determines what "changes since last time" means, and therefore what
 * guarantees the sync can offer:
 *
 * <ul>
 *   <li>{@link Kind#TIMESTAMP} — a last-modified column. Detects inserts <em>and</em>
 *       updates. This is the only strategy that gives genuine incremental replication.
 *   <li>{@link Kind#ROW_SCN} — Oracle's {@code ORA_ROWSCN} pseudo-column on a table created
 *       {@code WITH ROWDEPENDENCIES}. Detects inserts <em>and</em> updates without needing a
 *       schema column, so it ranks just below a real last-modified timestamp. Like every
 *       polling strategy it cannot see deletes.
 *   <li>{@link Kind#IDENTITY} — a monotonically increasing key. Detects inserts only;
 *       updates to existing rows are invisible. Chosen only when no timestamp exists.
 *   <li>{@link Kind#FULL_COMPARE} — re-reads the whole table each cycle and upserts every
 *       row. Correct but expensive, so it is gated on a row-count ceiling.
 *   <li>{@link Kind#NONE} — no safe strategy; the table is loaded once and then skipped,
 *       with the reason reported to the user rather than silently ignored.
 * </ul>
 */
@Getter
public class CursorStrategy {

    public enum Kind {
        TIMESTAMP,
        ROW_SCN,
        IDENTITY,
        FULL_COMPARE,
        NONE
    }

    /** Name of the Oracle pseudo-column a {@link Kind#ROW_SCN} strategy polls on. */
    public static final String ORA_ROWSCN = "ORA_ROWSCN";

    /**
     * Prefix used when storing a full-compare "fingerprint" in the progress table's
     * {@code last_sync_value} column. The real cursor column has nothing to compare against
     * for a full-compare table, so we persist a {@code fc:<rowcount>} token instead. This
     * keeps the "did anything change?" question answerable without adding a dedicated column,
     * and prevents every poll from logging a spurious "initial load" entry.
     */
    public static final String FULL_COMPARE_ROWCOUNT_PREFIX = "fc:";

    private final Kind kind;
    private final String column;
    private final int jdbcType;
    /** Explains the choice, surfaced in the UI so the user can override it. */
    private final String rationale;
    /** True when updates to existing rows can be missed by this strategy. */
    private final boolean missesUpdates;

    private CursorStrategy(Kind kind, String column, int jdbcType, String rationale,
                           boolean missesUpdates) {
        this.kind = kind;
        this.column = column;
        this.jdbcType = jdbcType;
        this.rationale = rationale;
        this.missesUpdates = missesUpdates;
    }

    public static CursorStrategy timestamp(String column, int jdbcType, String rationale) {
        return new CursorStrategy(Kind.TIMESTAMP, column, jdbcType, rationale, false);
    }

    public static CursorStrategy identity(String column, int jdbcType, String rationale) {
        return new CursorStrategy(Kind.IDENTITY, column, jdbcType, rationale, true);
    }

    /**
     * Oracle row-level {@code ORA_ROWSCN}. Only offered for tables probed as created
     * {@code WITH ROWDEPENDENCIES}; the SCN is a NUMBER, hence the {@code NUMERIC} jdbc type.
     */
    public static CursorStrategy rowScn(String rationale) {
        return new CursorStrategy(Kind.ROW_SCN, ORA_ROWSCN, Types.NUMERIC, rationale, false);
    }

    public static CursorStrategy fullCompare(String rationale) {
        return new CursorStrategy(Kind.FULL_COMPARE, null, Types.NULL, rationale, false);
    }

    public static CursorStrategy none(String rationale) {
        return new CursorStrategy(Kind.NONE, null, Types.NULL, rationale, true);
    }

    /** Same strategy bound to a differently-spelled column (e.g. the target-side name). */
    public CursorStrategy withColumn(String newColumn) {
        return new CursorStrategy(kind, newColumn, jdbcType, rationale, missesUpdates);
    }

    public boolean isIncremental() {
        return kind == Kind.TIMESTAMP || kind == Kind.IDENTITY || kind == Kind.ROW_SCN;
    }

    /**
     * True when the "column" is really a source-side pseudo-column ({@code ORA_ROWSCN}):
     * it must be emitted unquoted in SQL, is never NULL, and does not exist on the target —
     * so NULL-margin handling and the bounded row-count audit do not apply to it.
     */
    public boolean isPseudoColumn() {
        return kind == Kind.ROW_SCN;
    }

    /** Column-name fragments that conventionally mark a last-modified timestamp. */
    static final List<String> TIMESTAMP_HINTS = List.of(
            "UPDATE_TIME", "UPDATED_AT", "UPDATETIME", "UPDATED_TIME",
            // Common abbreviated spellings seen in domestic/legacy schemas.
            "UPDT_TM", "UPDT_TIME", "UPDATE_TM", "UPD_TIME", "LAST_UPD_TIME",
            "LAST_MODIFIED", "LASTMODIFIED", "LAST_UPDATE", "LAST_UPDATED",
            "MODIFY_TIME", "MODIFIED_AT", "MODIFIED_TIME", "MOD_TM", "MODIFY_TM",
            "GMT_MODIFIED", "ROW_VERSION", "ROWVERSION", "SYS_UPDATE_TIME",
            "DATA_CHANGE_TIME");

    /** Weaker hints: creation timestamps catch inserts but never updates. */
    static final List<String> CREATE_TIME_HINTS = List.of(
            "CREATE_TIME", "CREATED_AT", "CREATETIME", "CREATED_TIME",
            "CREATE_TM", "CREATED_TM", "CRT_TM", "CRT_TIME",
            "GMT_CREATE", "INSERT_TIME", "ADD_TIME");

    /** True when the type can be compared with {@code >} and aggregated with {@code MAX()}. */
    public static boolean isTemporalType(int jdbcType) {
        return jdbcType == Types.TIMESTAMP
                || jdbcType == Types.TIMESTAMP_WITH_TIMEZONE
                || jdbcType == Types.DATE
                || jdbcType == Types.TIME
                || jdbcType == Types.TIME_WITH_TIMEZONE;
    }

    public static boolean isIntegralType(int jdbcType) {
        return jdbcType == Types.INTEGER
                || jdbcType == Types.BIGINT
                || jdbcType == Types.SMALLINT
                || jdbcType == Types.TINYINT
                || jdbcType == Types.NUMERIC
                || jdbcType == Types.DECIMAL;
    }

    /**
     * SQL Server {@code timestamp} / {@code rowversion} column. The name is misleading:
     * it is not a datetime, it is an 8-byte binary counter that SQL Server bumps on every
     * UPDATE (and sets once on INSERT). That is exactly the semantics a last-modified
     * cursor needs, so it should rank alongside {@link Kind#TIMESTAMP}.
     *
     * <p>The mssql-jdbc driver reports it as {@link Types#BINARY} (or sometimes
     * {@link Types#VARBINARY}) with {@code TYPE_NAME = "timestamp"}, so the plain
     * {@code jdbcType}-only predicates above miss it. Watermark values are round-tripped
     * as hex strings by {@code JdbcRowMapper}.
     */
    public static boolean isSqlServerRowversion(ColumnMeta column) {
        if (column == null) {
            return false;
        }
        int t = column.getJdbcType();
        boolean binaryType = t == Types.BINARY || t == Types.VARBINARY || t == Types.LONGVARBINARY;
        String typeName = column.getTypeName() == null ? "" : column.getTypeName().trim();
        return binaryType && "timestamp".equalsIgnoreCase(typeName);
    }

    /**
     * Union of {@link #isTemporalType(int)}, {@link #isIntegralType(int)} and
     * {@link #isSqlServerRowversion(ColumnMeta)} — the predicates that decide whether a
     * column may be offered as a cursor candidate or auto-resolved as an incremental
     * cursor. Call sites that already have the full {@link ColumnMeta} should use this
     * overload so driver quirk cases (SQL Server rowversion) are not silently dropped.
     */
    public static boolean isCursorCandidate(ColumnMeta column) {
        if (column == null) {
            return false;
        }
        return isTemporalType(column.getJdbcType())
                || isIntegralType(column.getJdbcType())
                || isSqlServerRowversion(column);
    }

    /** True when the column is a single-column integral primary key, i.e. usable as a cursor. */
    static boolean isSingleIntegralPk(TableMeta table, ColumnMeta column) {
        return table.getPrimaryKeys().size() == 1
                && table.getPrimaryKeys().get(0).equalsIgnoreCase(column.getName())
                && isIntegralType(column.getJdbcType());
    }

    @Override
    public String toString() {
        return kind + (column != null ? "(" + column + ")" : "");
    }
}
