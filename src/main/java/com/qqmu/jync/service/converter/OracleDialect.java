package com.qqmu.jync.service.converter;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.TargetIdentifierCase;

/**
 * Oracle-family dialect (Oracle, 达梦 DM in Oracle-compatibility mode, 崖山 YashanDB).
 *
 * <p>The Spring-managed instance assumes a modern server; per-connection instances configured
 * with the target's major version come from {@link #withServerMajorVersion(Integer)}.
 */
@Component
public class OracleDialect extends AbstractSqlDialect {

    /** Null = unknown, in which case modern syntax (IDENTITY, 12c+) is assumed. */
    private final Integer majorVersion;

    /**
     * Whether an empty string bound into a CLOB target becomes an empty non-null CLOB.
     * Defaults to true; {@code sync.lob.oracle-empty-string-as-empty-clob=false} restores
     * Oracle's native ''→NULL semantics for installations that relied on them.
     */
    private final boolean emptyStringAsLob;

    /**
     * Whether this instance serves Oracle itself rather than another product that speaks its
     * grammar (达梦, 崖山). Those share the dialect — and the version number the factory pins
     * them to for the identity branch — but not Oracle's 30-byte identifier cap. Defaults to
     * true: the class models Oracle, and only the factory knows the configured product.
     */
    private final boolean oracleProduct;

    /** Keep the source spelling (quoted) instead of Oracle's bare-identifier upper folding. */
    private final boolean preserveIdentifierCase;

    /**
     * Whether this instance serves 达梦 DM. DM8 has its own {@code AUTO_INCREMENT} column
     * attribute, which — unlike Oracle's {@code IDENTITY} — accepts explicitly supplied values
     * without {@code SET IDENTITY_INSERT}, so a synced source id is written as-is. It is used
     * instead of the sequence+trigger emulation where DM allows it (see
     * {@link #dmNativeAutoIncrement}).
     */
    private final boolean dmProduct;

    public OracleDialect() {
        this(null);
    }

    public OracleDialect(Integer majorVersion) {
        this(majorVersion, true, true, false, false);
    }

    private OracleDialect(Integer majorVersion, boolean emptyStringAsLob, boolean oracleProduct,
                          boolean preserveIdentifierCase) {
        this(majorVersion, emptyStringAsLob, oracleProduct, preserveIdentifierCase, false);
    }

    /** Protected so the product subclasses ({@link DmDialect}, {@link YashanDialect}) can
     *  fix the product flags; ordinary callers go through the public constructors. */
    protected OracleDialect(Integer majorVersion, boolean emptyStringAsLob,
                            boolean oracleProduct, boolean preserveIdentifierCase,
                            boolean dmProduct) {
        this.majorVersion = majorVersion;
        this.emptyStringAsLob = emptyStringAsLob;
        this.oracleProduct = oracleProduct;
        this.preserveIdentifierCase = preserveIdentifierCase;
        this.dmProduct = dmProduct;
    }

    protected final Integer majorVersion() {
        return majorVersion;
    }

    protected final boolean emptyStringAsLob() {
        return emptyStringAsLob;
    }

    @Override
    public SqlDialect withServerMajorVersion(Integer majorVersion) {
        OracleDialect copy = new OracleDialect(majorVersion, emptyStringAsLob, oracleProduct,
                preserveIdentifierCase, dmProduct);
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    @Override
    public SqlDialect withEmptyStringAsLob(boolean enabled) {
        OracleDialect copy = new OracleDialect(majorVersion, enabled, oracleProduct,
                preserveIdentifierCase, dmProduct);
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    @Override
    public SqlDialect withPreserveIdentifierCase(boolean preserve) {
        OracleDialect copy = new OracleDialect(majorVersion, emptyStringAsLob, oracleProduct,
                preserve, dmProduct);
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    @Override
    public SqlDialect withTargetIdentifierCase(TargetIdentifierCase identifierCase) {
        TargetIdentifierCase mode = identifierCase == null
                ? TargetIdentifierCase.AUTO : identifierCase;
        // Explicit case control must bypass Oracle's bare-name upper folding.
        boolean preserve = preserveIdentifierCase || mode != TargetIdentifierCase.AUTO;
        OracleDialect copy = new OracleDialect(majorVersion, emptyStringAsLob, oracleProduct,
                preserve, dmProduct);
        copy.targetIdentifierCase = mode;
        return copy;
    }

    @Override
    public boolean preservesIdentifierCase() {
        return preserveIdentifierCase;
    }

    @Override
    public boolean hasNativeAutoIncrement(ColumnMeta column) {
        return dmNativeAutoIncrement(column);
    }

    @Override
    public SqlDialect forProduct(DatabaseType type) {
        if (type == DatabaseType.DM) {
            // DM speaks the Oracle grammar but has its own native type names; the dedicated
            // subclass renders DDL in the spellings a DM DBA expects (see DmDialect).
            DmDialect copy = new DmDialect(majorVersion, emptyStringAsLob,
                    preserveIdentifierCase);
            copy.targetIdentifierCase = targetIdentifierCase;
            return copy;
        }
        if (type == DatabaseType.YASHANDB) {
            // Same reasoning as DM: YashanDB accepts NUMBER/VARCHAR2 but also has native
            // integer/VARCHAR spellings its dictionary and tooling prefer (see YashanDialect).
            YashanDialect copy = new YashanDialect(majorVersion, emptyStringAsLob,
                    preserveIdentifierCase);
            copy.targetIdentifierCase = targetIdentifierCase;
            return copy;
        }
        OracleDialect copy = new OracleDialect(majorVersion, emptyStringAsLob,
                type == DatabaseType.ORACLE, preserveIdentifierCase, false);
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    /**
     * Oracle's pre-12.2 identifier cap is 30 <em>bytes</em>, so the byte budget is what keeps a
     * generated sequence or trigger name legal: {@code SEQ_客户订单明细_客户编号} is 15
     * characters — under the character cap — but 35 bytes, and every CREATE for it failed with
     * ORA-00972 after the table itself had been created.
     *
     * <p>Only the real product gets the byte budget. DM and YashanDB accept far longer names,
     * and shortening theirs would rename the sequences of tables that work today; the 12c+
     * limit (128) never binds under the 30-character cap, so modern Oracle is unchanged too.
     */
    @Override
    protected String truncateIdentifier(String name) {
        return oracleProduct
                ? truncateIdentifier(name, maxIdentifierLength(), maxIdentifierBytes())
                : super.truncateIdentifier(name);
    }

    /**
     * 11g caps identifiers at 30 bytes; 12.2 raised the cap to 128. Major 12 spans both
     * releases, and this dialect already treats 12+ as modern, so 12+ gets the later limit.
     * An unknown version applies no limit: refusing a name that may well be legal is worse
     * than the late failure the preflight is meant to improve.
     */
    @Override
    public int maxIdentifierBytes() {
        if (majorVersion == null) {
            return 0;
        }
        return majorVersion >= 12 ? 128 : 30;
    }

    @Override
    public DatabaseType.DialectFamily family() {
        return DatabaseType.DialectFamily.ORACLE;
    }

    @Override
    protected char quoteChar() {
        return '"';
    }

    @Override
    public SqlDialect isolatedCopy() {
        OracleDialect copy = new OracleDialect(majorVersion, emptyStringAsLob, oracleProduct,
                preserveIdentifierCase, dmProduct);
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    @Override
    protected String normalizeBareIdentifier(String name) {
        // Oracle folds unquoted identifiers to upper case. A quoted UPPER name is the same
        // object as an unquoted one, so quoting the folded name is safe even for reserved
        // words, and it keeps a lowercase MySQL/PostgreSQL source name from creating a
        // quoted-lowercase twin next to a conventionally pre-created ORDERS table.
        //
        // A name genuinely containing a quote char is an explicitly quoted, possibly
        // mixed-case object — folding it would point the DDL at a different object, so such
        // names pass through with only the quote-doubling escape applied upstream.
        if (isExactTargetIdentifier(name)) {
            return name;
        }
        return preserveIdentifierCase || name.indexOf('"') >= 0
                ? name : name.toUpperCase(Locale.ROOT);
    }

    /**
     * 12c introduced {@code AS IDENTITY}. An unknown version does NOT get it: the
     * sequence+trigger emulation is legal on every release (12c+ included), so it is the
     * safe choice when identity support could not actually be verified.
     */
    private boolean supportsIdentity() {
        return majorVersion != null && majorVersion >= 12;
    }

    /**
     * DM8's {@code AUTO_INCREMENT}, usable where DM accepts it: the column must be a numeric
     * integer type and part of the primary key. (DM rejects the clause elsewhere with
     * "AUTO_INCREMENT列必须为主键约束的一部分" / "无效的数据类型".) Unlike IDENTITY it accepts
     * explicit values, and its counter follows the largest explicit value, so the sync can
     * keep writing source ids and needs no reseed.
     *
     * <p>DM's integer spellings matter: Oracle's {@code NUMBER(n)} is rejected for this
     * attribute, so the mapped type is replaced with INT / BIGINT here.
     */
    private boolean dmNativeAutoIncrement(ColumnMeta col) {
        return dmProduct && col.isPrimaryKey() && dmAutoIncrementIntegerType(col) != null;
    }

    /** The integer type DM accepts for AUTO_INCREMENT, or null when the source is not one. */
    private static String dmAutoIncrementIntegerType(ColumnMeta col) {
        return switch (col.getJdbcType()) {
            // A signed 32-bit INT holds TINYINT/SMALLINT/INT, and Connector/J reports
            // MySQL's INT UNSIGNED as BIGINT, so nothing narrow is lost.
            case java.sql.Types.TINYINT, java.sql.Types.SMALLINT, java.sql.Types.INTEGER -> "INT";
            case java.sql.Types.BIGINT -> "BIGINT";
            default -> null;
        };
    }

    @Override
    public String mapType(ColumnMeta column, DatabaseType sourceType) {
        // Oracle-to-Oracle must not re-type the source's own dictionary entries: DECIMAL is a
        // synonym for NUMBER, TIMESTAMP is not a DATE, and NVARCHAR2 is not VARCHAR2. The
        // generic mapping exists for cross-family portability; inside the same product the
        // native declaration is both valid and the only one that keeps structure sync from
        // "fixing" a column that was never wrong.
        //
        // DM keeps the subset verified against DM8: NUMBER/NCHAR/NVARCHAR2/FLOAT and the
        // TIMESTAMP variants are accepted and bind the same values. Oracle DATE still lands
        // as TIMESTAMP because DM's DATE stores only the calendar day (probe: a
        // 12:34:56 value came back as 00:00:00). YashanDB keeps the portable mapping: it
        // shares the grammar, not every type name, and was not probed here.
        if (sourceType != null
                && sourceType.getFamily() == DatabaseType.DialectFamily.ORACLE
                && column.getTypeName() != null) {
            String preserved = preservedProductType(column, sourceType);
            if (preserved != null) {
                return preserved;
            }
        }
        return super.mapType(column, sourceType);
    }

    /**
     * Same-family preservation for Oracle-family source types; each product decides which
     * of its Oracle-compatible declarations it can truly bind (probed against the real
     * database). Returning null falls back to the portable mapping.
     */
    protected String preservedProductType(ColumnMeta column, DatabaseType sourceType) {
        if (oracleProduct) {
            return preservedOracleType(column, true);
        }
        if (dmProduct) {
            return preservedDmType(column, sourceType);
        }
        return null;
    }

    /**
     * DM8's share of the native types. Oracle DATE is excluded unless the source itself is
     * DM: Oracle's DATE carries a time of day, DM's does not, so only TIMESTAMP preserves the
     * source value across an Oracle→DM sync. ROWID and INTERVAL stay portable for the reasons
     * on {@link #preservedOracleType}; XMLTYPE is preserved because the reader now hands it
     * over as text, which both Oracle and DM accept on the write path.
     */
    private String preservedDmType(ColumnMeta column, DatabaseType sourceType) {
        String type = column.getTypeName().trim().toUpperCase(Locale.ROOT);
        // DM's dictionary and tooling spell VARCHAR2 as VARCHAR. Keeping the native name
        // (and the column's own length semantics) avoids the portable mapping's "1000
        // characters or CLOB" rewrite, which widened byte-semantics columns and turned long
        // ones into CLOBs the structure compare then reported as drift (and a CLOB cannot
        // carry a primary or unique key).
        String key = type.replaceAll("\\(\\d+\\)", "").trim();
        int size = column.getSize() == null ? 0 : column.getSize();
        if ("VARCHAR".equals(key)) {
            // A non-DM Oracle-family source (YashanDB native VARCHAR) may carry character
            // semantics; DM's bare VARCHAR counts bytes, so widen to CHAR semantics. A DM
            // source keeps its own declared semantics (detected via CHAR_OCTET_LENGTH).
            if (sourceType != DatabaseType.DM) {
                return "VARCHAR(" + (size > 0 ? size : 4000) + " CHAR)";
            }
            return preservedNativeVarchar(column);
        }
        if ("CHAR".equals(key)) {
            // DM CHAR(n) always counts bytes and ignores the CHAR qualifier. Only a DM
            // source's own byte semantics can be copied safely as CHAR; character-semantics
            // sources must land as VARCHAR(n CHAR) or CJK values are truncated.
            if (sourceType != DatabaseType.DM
                    || "CHAR".equalsIgnoreCase(column.getLengthSemantics())) {
                return varcharType(Math.max(size, 1));
            }
            return "CHAR(" + Math.max(size, 1) + ")";
        }
        if ("NCHAR".equals(key)) {
            // Same byte-counting quirk for NCHAR; NVARCHAR is DM's character-semantics
            // national text type (probed: NVARCHAR(10) accepts ten CJK characters).
            if (sourceType != DatabaseType.DM) {
                return "NVARCHAR(" + Math.max(size, 1) + ")";
            }
            return "NCHAR(" + Math.max(size, 1) + ")";
        }
        if ("NVARCHAR".equals(key)) {
            return "NVARCHAR(" + (size > 0 ? size : 2000) + ")";
        }
        if ("TIME".equals(key)) {
            // DM has a native TIME type (probed on DM8); the portable landing turned it
            // into TIMESTAMP, changing the target column type on DM→DM structure sync.
            return "TIME";
        }
        if ("BIT".equals(key)) {
            // DM's BIT is its boolean type (BOOLEAN itself is not a valid column type on
            // DM8). Keep it instead of degrading to NUMBER(1) on DM→DM sync.
            return "BIT";
        }
        if ("DATE".equals(type) && sourceType != DatabaseType.DM) {
            // Oracle DATE carries a time of day, DM DATE only the calendar day: widen so the
            // value survives instead of being truncated to midnight.
            return "TIMESTAMP";
        }
        if ("BINARY_FLOAT".equals(type)) {
            // Preserved for Oracle targets only; DM8's acceptance of the IEEE names was not
            // probed. mapByJdbcType cannot be used here: the Oracle dialect's own floatType()
            // returns BINARY_FLOAT, which is the name being avoided.
            return "FLOAT";
        }
        if ("BINARY_DOUBLE".equals(type)) {
            return "DOUBLE PRECISION";
        }
        return preservedOracleType(column, false);
    }

    /**
     * The native VARCHAR declaration for products whose dictionary spells VARCHAR2 that
     * way (DM, and Yashan when it reports the name): the source length and its CHAR/BYTE
     * qualifier are kept instead of falling into the portable 1000-character/CLOB rule.
     */
    protected static String preservedNativeVarchar(ColumnMeta column) {
        int size = column.getSize() == null ? 0 : column.getSize();
        return "VARCHAR(" + (size > 0 ? size : 4000) + charSemantics(column) + ")";
    }

    /** The native type for the Oracle-family types whose value binding is unchanged. */
    protected static String preservedOracleType(ColumnMeta column, boolean keepFloatPrecision) {
        String type = column.getTypeName().trim().toUpperCase(Locale.ROOT);
        // The driver spells zoned/precise types with the precision inline
        // ("TIMESTAMP(6) WITH TIME ZONE"); the declaration is rebuilt from the column's
        // own digits, so strip the parenthesised part before matching the dictionary key.
        String key = type.replaceAll("\\(\\d+\\)", "").replaceAll("\\s+", " ").trim();
        int size = column.getSize() == null ? 0 : column.getSize();
        switch (key) {
            case "NUMBER":
            case "NUMERIC":
            case "DECIMAL": {
                if (size <= 0) {
                    // Unconstrained NUMBER (drivers report scale -127 or nothing).
                    return "NUMBER";
                }
                int scale = column.getDecimalDigits() == null ? 0 : column.getDecimalDigits();
                if (scale < 0) {
                    return "NUMBER";
                }
                return scale == 0 ? "NUMBER(" + size + ")" : "NUMBER(" + size + "," + scale + ")";
            }
            case "DATE":
                return "DATE";
            case "VARCHAR2":
                return "VARCHAR2(" + (size > 0 ? size : 4000)
                        + charSemantics(column) + ")";
            case "CHAR":
                return "CHAR(" + Math.max(size, 1) + charSemantics(column) + ")";
            case "NCHAR":
                return "NCHAR(" + Math.max(size, 1) + ")";
            case "NVARCHAR2":
                return "NVARCHAR2(" + (size > 0 ? size : 2000) + ")";
            case "CLOB":
            case "NCLOB":
            case "BLOB":
                // Same-family landing keeps the LOB type; values bind as text/bytes.
                return key;
            case "RAW":
                return size > 0 ? "RAW(" + size + ")" : null;
            case "FLOAT":
                // FLOAT(p) is binary precision (1–126), not bytes or decimal digits.
                // Dropping it widens the column to the default 126-bit range, so a target
                // created from this DDL accepts values the source would reject. Only the
                // Oracle→Oracle path keeps it: DM8 verified the bare FLOAT, and whether its
                // FLOAT(p) counts bits or decimal digits was not probed here.
                return keepFloatPrecision && size > 0 && size <= 126
                        ? "FLOAT(" + size + ")" : "FLOAT";
            case "TIMESTAMP":
                return "TIMESTAMP" + timestampPrecision(column);
            case "TIMESTAMP WITH TIME ZONE":
                return "TIMESTAMP" + timestampPrecision(column) + " WITH TIME ZONE";
            case "TIMESTAMP WITH LOCAL TIME ZONE":
                return "TIMESTAMP" + timestampPrecision(column) + " WITH LOCAL TIME ZONE";
            case "BINARY_FLOAT":
            case "BINARY_DOUBLE":
                // Same-family only (this list never runs for DM): the IEEE types bind as
                // Float/Double images, so the native declaration is both valid and faithful.
                return type;
            case "XMLTYPE":
                // The reader hands XMLTYPE over as text (getSQLXML), and both Oracle and DM
                // accept a string on the XMLTYPE write path; the column keeps its XML
                // semantics instead of degrading to CLOB.
                return "XMLTYPE";
            case "INTERVAL DAY TO SECOND":
            case "INTERVAL YEAR TO MONTH":
            case "LONG":
            case "LONG RAW":
                // Reader produces text (LONG/INTERVAL) or bytes (LONG RAW); Oracle accepts
                // both on the native column (verified: setString on INTERVAL DAY TO SECOND
                // and YEAR TO MONTH converts implicitly). Only the native Oracle target keeps
                // these: DM/Yashan were not probed for the same conversion and keep the
                // portable text landing.
                return keepFloatPrecision ? type : null;
            default:
                // ROWID, LONG and INTERVAL keep their portable landing: their physical
                // meaning or bind form cannot be carried safely.
                return null;
        }
    }

    /** {@code " CHAR"} when the source declared character semantics, else empty. */
    private static String charSemantics(ColumnMeta column) {
        return column.getLengthSemantics() != null
                && "CHAR".equalsIgnoreCase(column.getLengthSemantics())
                ? " CHAR" : "";
    }

    /** Oracle's fractional-seconds precision (0–9); empty means the default (6). */
    private static String timestampPrecision(ColumnMeta column) {
        Integer scale = column.getDecimalDigits();
        if (scale == null || scale < 0 || scale > 9) {
            return "";
        }
        return "(" + scale + ")";
    }

    @Override
    protected String booleanType() {
        // Oracle had no BOOLEAN column type before 23c.
        return "NUMBER(1)";
    }

    @Override
    protected String tinyIntType() {
        return "NUMBER(3)";
    }

    @Override
    protected String smallIntType() {
        return "NUMBER(5)";
    }

    @Override
    protected String intType() {
        return "NUMBER(10)";
    }

    @Override
    protected String bigIntType() {
        return "NUMBER(19)";
    }

    @Override
    protected String floatType() {
        return "BINARY_FLOAT";
    }

    @Override
    protected String doubleType() {
        return "BINARY_DOUBLE";
    }

    @Override
    protected String dateType() {
        return "DATE";
    }

    @Override
    protected String timeType() {
        // Oracle has no TIME type; INTERVAL is the closest portable equivalent, but a
        // timestamp keeps the value readable and comparable.
        return "TIMESTAMP";
    }

    @Override
    protected String timestampType() {
        return "TIMESTAMP";
    }

    @Override
    protected String timestampTzType() {
        return "TIMESTAMP WITH TIME ZONE";
    }

    @Override
    protected String blobType() {
        return "BLOB";
    }

    @Override
    protected String clobType() {
        return "CLOB";
    }

    @Override
    protected String charType(int size) {
        // CHAR likewise defaults to BYTE semantics; declare CHAR semantics so CJK data fits.
        // 500 chars stays within the 2000-byte CHAR ceiling even with 4-byte characters.
        // A wider source cannot be a CHAR here: keep the width as VARCHAR2/CLOB instead of
        // clamping, which would make the column reject its own data (ORA-12899).
        if (size > 500) {
            return varcharType(size);
        }
        return "CHAR(" + Math.max(size, 1) + " CHAR)";
    }

    @Override
    protected long maxPrimaryKeyBytes() {
        // Oracle's 8K-block B-tree key ceiling is about 6398 bytes; stay at the inline
        // VARCHAR2(4000-byte) bound so a key column can also be bound and compared without
        // the driver switching to a LONG parameter.
        return 4000L;
    }

    @Override
    protected int keyTextBytesPerChar(ColumnMeta col, DatabaseType sourceType,
                                      String effectiveType) {
        return 4;
    }

    @Override
    protected String varcharType(int size) {
        // VARCHAR2 defaults to BYTE semantics: VARCHAR2(100) holds 100 bytes, so a CJK value
        // of 34 characters overflows it. CHAR semantics measure in characters instead, but
        // still consume up to 4 bytes/char against the 4000-byte ceiling — only sizes that
        // stay within that bound are safe on a non-EXTENDED database; anything larger (and
        // unknown/zero sizes) becomes a CLOB, which holds the content regardless.
        if (size > 0 && size <= 1000) {
            return "VARCHAR2(" + size + " CHAR)";
        }
        return clobType();
    }

    @Override
    protected String binaryType(int size) {
        if (size <= 0 || size > 2000) {
            return blobType();
        }
        return "RAW(" + size + ")";
    }

    /**
     * The largest value Oracle still accepts as an inline VARCHAR2 bind. Past 4000 bytes the
     * driver switches the parameter to a LONG, and a
     * {@code MERGE ... USING (SELECT ? AS c FROM DUAL)} projection has no column type to
     * go on, so the bind stays a LONG — which a CLOB column refuses with ORA-01461 even
     * though the value fits it perfectly. No driver convenience (setStringForClob,
     * setCharacterStream, setObject with Types.CLOB) avoids it; only a temporary CLOB does.
     * The binder measures UTF-8 bytes, which over-estimates AL16UTF16/GBK sized text and so
     * sends a borderline value through the safe path.
     *
     * <p>32767 — the LONG column's own cap — is NOT the bound to use: everything between
     * 4001 and 32767 bytes then stays on the failing inline path. That gap was the
     * MySQL LONGTEXT → Oracle 12c CLOB ORA-01461 regression.
     */
    @Override
    public int maxInlineBindBytes() {
        return 4000;
    }

    /**
     * RAW's own cap, and the same trap as text: past 2000 bytes the driver binds a LONG RAW,
     * a {@code MERGE ... USING (SELECT ?)} projection keeps it, and a BLOB column rejects it
     * with ORA-01461. {@link #binaryType(int)} already turns anything wider than RAW(2000)
     * into a BLOB, so every value above this line belongs on the temporary-BLOB path.
     */
    @Override
    public int maxInlineBinaryBindBytes() {
        return 2000;
    }

    @Override
    public boolean bindsEmptyStringAsLob() {
        return emptyStringAsLob;
    }

    @Override
    public boolean bindsEmptyBinaryAsLob() {
        // An empty RAW is NULL in Oracle. The BLOB rescue is independent of the text
        // rescue's documentation-oriented toggle: losing a non-null empty binary is a
        // data change, not a formatting preference.
        return true;
    }

    @Override
    public boolean requiresServerSideLob() {
        return true;
    }

    @Override
    public int bindJdbcType(ColumnMeta column, DatabaseType sourceType, int effectiveType) {
        switch (effectiveType) {
            case java.sql.Types.LONGVARCHAR:
            case java.sql.Types.LONGNVARCHAR:
            case java.sql.Types.CLOB:
            case java.sql.Types.NCLOB:
                return java.sql.Types.CLOB;
            case java.sql.Types.LONGVARBINARY:
            case java.sql.Types.BLOB:
                return java.sql.Types.BLOB;
            default:
                break;
        }
        // A source column need not already be a LOB for its TARGET column to be one:
        // varcharType turns anything wider than VARCHAR2(1000 CHAR) — or with no reported
        // width at all — into a CLOB, and binaryType anything over RAW(2000) into a BLOB.
        // The MERGE placeholder type comes from this method, so such a column would keep
        // binding its ordinary String/byte[]: past 4000 bytes it hits ORA-01461 anyway,
        // and an empty string misses the ''→empty-CLOB rescue. Follow the type the column
        // was actually created with (mapByJdbcType is the same input CREATE TABLE uses;
        // it never logs, so the per-row CDC path stays quiet).
        if (column != null && isWidthPromotable(effectiveType)) {
            String mapped = mapByJdbcType(column, sourceType);
            if (clobType().equals(mapped)) {
                return java.sql.Types.CLOB;
            }
            if (blobType().equals(mapped)) {
                return java.sql.Types.BLOB;
            }
        }
        // The shared rule keeps a MySQL-protocol TINYINT(1) numeric (SMALLINT bind); here
        // its target column is NUMBER(5), whose range holds 0..127 unlike NUMBER(1).
        return super.bindJdbcType(column, sourceType, effectiveType);
    }

    /** The declared-width categories whose target type depends on the width. */
    private static boolean isWidthPromotable(int jdbcType) {
        switch (jdbcType) {
            case java.sql.Types.CHAR:
            case java.sql.Types.NCHAR:
            case java.sql.Types.VARCHAR:
            case java.sql.Types.NVARCHAR:
            case java.sql.Types.BINARY:
            case java.sql.Types.VARBINARY:
                return true;
            default:
                return false;
        }
    }

    @Override
    protected int maxIdentifierLength() {
        // 30 before 12.2; 128 after. 30 is the safe choice across versions.
        return 30;
    }

    @Override
    protected boolean indexNamesAreGlobal() {
        return true;
    }

    /**
     * Oracle's column grammar is {@code column_name data_type [DEFAULT expr]
     * [inline_constraint ...]}, so a {@code DEFAULT} written after {@code NOT NULL} — the MySQL
     * order — is parsed as a stray token. Pre-23 servers report it as the bare
     * ORA-00907 "missing right parenthesis"; 23ai names it: ORA-03076 "unexpected item DEFAULT
     * in column definition or internal constraint condition".
     */
    @Override
    protected boolean defaultBeforeNotNull() {
        return true;
    }

    /**
     * Oracle converts a VARCHAR2 bind into DATE/TIMESTAMP through the session's
     * NLS_DATE_FORMAT/NLS_TIMESTAMP_FORMAT — the default {@code DD-MON-RR} — so the MySQL
     * wall-clock literal the reader produces ("2026-10-13 12:34:56.789012") fails with
     * ORA-01843 "not a valid month". There is no portable in-SQL cast for the binder to
     * lean on the way the PostgreSQL family leans on {@code ?::timestamp}: wrapping the
     * placeholder in {@code TO_TIMESTAMP(?)} would send already-typed
     * {@code Timestamp} binds back through a text round-trip. So the literal is parsed
     * into a {@code java.sql.Timestamp} before binding instead.
     */
    @Override
    public boolean requiresTypedTemporalBind() {
        return true;
    }

    /**
     * Oracle's driver converts a zone-less {@code LocalDateTime} through the JVM default
     * zone, moving pre-1949 Asia/Shanghai DST-gap wall clocks forward an hour on write
     * (the bundled ojdbc8 21.5 does this for {@code DATE} and {@code TIMESTAMP} alike).
     */
    @Override
    public boolean bindsZoneLessTemporalThroughUtcCalendar() {
        return true;
    }

    @Override
    protected String currentTimestampFunction() {
        return "SYSTIMESTAMP";
    }

    /**
     * Oracle 12c+ identity column. Pre-12 targets get the plain type here and the matching
     * sequence + BEFORE INSERT trigger from {@link #getPostCreateTableDdl}.
     */
    @Override
    protected String autoIncrementColumnType(ColumnMeta col, DatabaseType sourceType) {
        if (dmNativeAutoIncrement(col)) {
            return dmAutoIncrementIntegerType(col) + " AUTO_INCREMENT";
        }
        String type = mapType(col, sourceType);
        return supportsIdentity()
                ? type + " GENERATED BY DEFAULT ON NULL AS IDENTITY"
                : type;
    }

    @Override
    public List<String> getPostCreateTableDdl(TableMeta table, String schema, String tableName,
                                              DatabaseType sourceType) {
        List<String> stmts = new ArrayList<>();
        if (!supportsIdentity()) {
            for (ColumnMeta col : table.getColumns()) {
                // A native DM AUTO_INCREMENT column already increments itself; a companion
                // sequence+trigger would draw from a second, independent generator.
                if (col.isAutoIncrement() && !dmNativeAutoIncrement(col)) {
                    stmts.addAll(legacyIdentityDdl(schema, tableName, col));
                }
            }
        }
        return stmts;
    }

    @Override
    protected String commentOnTableSql(String schema, String table, String comment) {
        return "COMMENT ON TABLE " + qualify(schema, table) + " IS "
                + oracleCommentLiteral(comment);
    }

    @Override
    protected String commentOnColumnSql(String schema, String table, String column,
                                        String comment) {
        return "COMMENT ON COLUMN " + qualify(schema, table) + "."
                + quoteIdentifier(column) + " IS " + oracleCommentLiteral(comment);
    }

    /** Oracle clears a comment with an empty string; {@code IS NULL} is not valid grammar. */
    private static String oracleCommentLiteral(String comment) {
        return comment == null || comment.isBlank()
                ? "''"
                : "'" + comment.replace("'", "''") + "'";
    }

    @Override
    public List<String> getCreatedTableCommentDdl(TableMeta table, String schema,
                                                  String tableName, DatabaseType sourceType) {
        return standardCommentDdl(table, schema, tableName);
    }

    @Override
    public List<String> getPostColumnChangeDdl(String schema, String table, ColumnMeta column,
                                               DatabaseType sourceType) {
        List<String> stmts = new ArrayList<>();
        if (!supportsIdentity() && column.isAutoIncrement()) {
            stmts.addAll(legacyIdentityDdl(schema, table, column));
        }
        return stmts;
    }

    @Override
    public List<String> getColumnCommentDdl(String schema, String table, ColumnMeta column,
                                            DatabaseType sourceType) {
        // Always emit, including a blank value: a source comment removed from the column
        // must clear the target's old COMMENT instead of leaving it behind.
        return List.of(commentOnColumnSql(schema, table, column.getName(), column.getRemarks()));
    }

    @Override
    public String getAlterTableCommentSql(String schema, String table, String comment) {
        return commentOnTableSql(schema, table, comment);
    }

    /**
     * Sequence + BEFORE-INSERT trigger emulating {@code BY DEFAULT ON NULL} identity on
     * pre-12c Oracle: an explicitly supplied value is kept, an omitted/null one is drawn
     * from the sequence. Names are deterministic (so re-runs converge) and capped at the
     * 30-byte identifier limit by {@link #truncateIdentifier}.
     */
    private List<String> legacyIdentityDdl(String schema, String table, ColumnMeta col) {
        String sequence = truncateIdentifier("SEQ_" + table + "_" + col.getName());
        String trigger = truncateIdentifier("TRG_" + table + "_" + col.getName());
        String column = quoteIdentifier(col.getName());
        // Both are schema objects of the CONNECTION USER when unqualified, while the table is
        // in the project's schema. Two projects on one login user would then share one sequence
        // name, and a reseed of one would rewind the other's counter.
        List<String> stmts = new ArrayList<>(2);
        stmts.add("CREATE SEQUENCE " + qualify(schema, sequence)
                + " START WITH 1 INCREMENT BY 1 NOCACHE");
        stmts.add("CREATE OR REPLACE TRIGGER " + qualify(schema, trigger)
                + " BEFORE INSERT ON " + qualify(schema, table)
                + " FOR EACH ROW BEGIN"
                + " IF :NEW." + column + " IS NULL THEN"
                + " SELECT " + qualify(schema, sequence) + ".NEXTVAL"
                + " INTO :NEW." + column + " FROM DUAL;"
                + " END IF; END;");
        return stmts;
    }

    @Override
    public List<String> getIdentityReseedDdl(String schema, String table, ColumnMeta column,
                                             long nextValue) {
        if (supportsIdentity()) {
            // Re-declares the identity options with a fresh start value; legal on a column
            // that is already an identity column (the tables the sync creates always are).
            return List.of("ALTER TABLE " + qualify(schema, table) + " MODIFY ("
                    + quoteIdentifier(column.getName())
                    + " GENERATED BY DEFAULT ON NULL AS IDENTITY (START WITH " + nextValue
                    + "))");
        }
        // Pre-12: the sequence is ours, so drop-and-recreate at the new start. The DROP is
        // best-effort (it may not exist yet on a partial replay); callers run each statement
        // independently. The dependent trigger is recompiled by the CREATE OR REPLACE.
        String sequence = truncateIdentifier("SEQ_" + table + "_" + column.getName());
        List<String> stmts = new ArrayList<>(3);
        stmts.add("DROP SEQUENCE " + qualify(schema, sequence));
        stmts.add("CREATE SEQUENCE " + qualify(schema, sequence)
                + " START WITH " + nextValue + " INCREMENT BY 1 NOCACHE");
        stmts.add(legacyIdentityDdl(schema, table, column).get(1));
        return stmts;
    }

    @Override
    public String getModifyColumnSql(String schema, String table, ColumnMeta column,
                                     DatabaseType sourceType) {
        StringBuilder sb = new StringBuilder("ALTER TABLE ")
                .append(qualify(schema, table))
                .append(" MODIFY (")
                .append(quoteIdentifier(column.getName())).append(' ')
                .append(mapType(column, sourceType));
        // MODIFY previously carried no identity clause, so an ALTER detected against an
        // identity column silently demoted it to a plain column. On 12c+ keep the property;
        // pre-12 gets the sequence/trigger pair from getPostColumnChangeDdl.
        if (column.isAutoIncrement() && supportsIdentity()) {
            sb.append(" GENERATED BY DEFAULT ON NULL AS IDENTITY");
        }
        // State no nullability at all. MODIFY ... NOT NULL fails on an already NOT NULL
        // column (ORA-01442), and MODIFY ... NULL fails on an already nullable column
        // (ORA-01451) — and a type widening of an unchanged column is the common case here,
        // since the change event carries no "previous nullability" to compare against.
        // Omitting the clause preserves whatever the column currently has. (A genuine
        // nullable↔NOT NULL transition is therefore not applied by this statement — the
        // known limitation shared with the PG/DB2 dialects, tracked separately from the
        // ORA-01442/ORA-01451 crashes this avoids.)
        return sb.append(')').toString();
    }

    @Override
    public String getAddColumnSql(String schema, String table, ColumnMeta column,
                                  DatabaseType sourceType) {
        // Oracle's ADD takes no COLUMN keyword. On DM an added column cannot carry
        // AUTO_INCREMENT: DM requires that attribute to be part of the table's existing
        // primary key. Add the plain type and let getPostColumnChangeDdl install the
        // sequence+trigger emulation instead.
        String definition = dmProduct && column.isAutoIncrement()
                ? columnDefinition(column, sourceType, mapType(column, sourceType), false)
                : columnDefinition(column, sourceType);
        return "ALTER TABLE " + qualify(schema, table) + " ADD (" + definition + ")";
    }

    @Override
    public List<String> getCreateViewSql(ViewMeta view, String schema, DatabaseType sourceType) {
        return List.of("CREATE OR REPLACE VIEW " + qualify(schema, view.getName())
                + " AS " + stripTrailingSemicolon(view.getDefinition()));
    }

    @Override
    public List<String> getCreateProcedureSql(ProcedureMeta procedure, String schema,
                                              DatabaseType sourceType) {
        String body = procedure.getDefinition();
        if (body == null || body.isBlank()) {
            return List.of();
        }
        String trimmed = stripTrailingSlash(body.trim());
        List<String> stmts = new ArrayList<>();
        String upper = trimmed.toUpperCase(Locale.ROOT);
        if (upper.startsWith("CREATE OR REPLACE")) {
            stmts.add(rewriteRoutineHeader(trimmed, schema, procedure));
        } else if (upper.startsWith("CREATE")) {
            // Make it re-runnable: ALL_SOURCE stores "PROCEDURE x" without CREATE.
            stmts.add(rewriteRoutineHeader(
                    trimmed.replaceFirst("(?i)^CREATE\\s+", "CREATE OR REPLACE "),
                    schema, procedure));
        } else if (upper.startsWith("PROCEDURE") || upper.startsWith("FUNCTION")) {
            stmts.add(rewriteRoutineHeader("CREATE OR REPLACE " + trimmed, schema,
                    procedure));
        } else {
            stmts.add("CREATE OR REPLACE " + (procedure.isFunction() ? "FUNCTION " : "PROCEDURE ")
                    + qualify(schema, procedure.getName()) + " AS\n" + trimmed);
        }
        return stmts;
    }

    private String stripTrailingSemicolon(String sql) {
        // Oracle rejects a trailing semicolon on a plain DDL statement submitted via JDBC.
        return com.qqmu.jync.util.JdbcUtil.stripTrailingSemicolon(sql);
    }

    /**
     * Removes the SQL*Plus terminator, which JDBC does not accept.
     *
     * <p>A terminator is a {@code /} alone on the last line, and only that. Stripping a bare
     * trailing slash instead also ate the closing delimiter of a body that ends in a block
     * comment, submitting an unterminated comment that Oracle rejects — the routine then never
     * gets created.
     */
    private String stripTrailingSlash(String sql) {
        return com.qqmu.jync.util.JdbcUtil.stripTrailingSlash(sql);
    }

    /**
     * {@code MERGE} is Oracle's idempotent upsert. Values are bound twice — once for the
     * USING row source and once for the INSERT list — which is what
     * {@link #upsertBindOrder} encodes.
     */
    @Override
    public String getUpsertSql(String schema, String table, List<String> columns,
                               List<String> pkColumns) {
        return getUpsertSql(schema, table, columns, pkColumns, null, false);
    }

    @Override
    public String getUpsertSql(String schema, String table, List<String> columns,
                               List<String> pkColumns, java.util.Map<String, Integer> types) {
        return getUpsertSql(schema, table, columns, pkColumns, types, false);
    }

    /**
     * APPEND_VALUES is the array-insert form of Oracle's direct-path load: rows land above
     * the high-water mark straight into new blocks, bypassing the buffer cache — 2-5x on
     * million-row baselines. Advisory like every hint: a shape Oracle cannot load directly
     * (an IOT, a same-transaction read) silently degrades to the conventional insert.
     *
     * <p>Only ever applied to the first-pass INSERT shortcut (empty target, commit per
     * batch): the exclusive table lock a direct-path load holds until COMMIT and the
     * trigger bypass (direct-path skips INSERT triggers by design) are both acceptable
     * exactly there and nowhere else. DM inherits this dialect but not the gate — its
     * APPEND semantics differ, so 达梦 keeps batched inserts.
     */
    @Override
    public String directPathInsertSql(String insertSql) {
        return insertSql != null && insertSql.startsWith("INSERT INTO ")
                ? "INSERT /*+ APPEND_VALUES */" + insertSql.substring("INSERT".length())
                : insertSql;
    }

    @Override
    public String getUpsertSql(String schema, String table, List<String> columns,
                               List<String> pkColumns, java.util.Map<String, Integer> types,
                               boolean guardUnchangedRows) {
        if (pkColumns == null || pkColumns.isEmpty()) {
            return "INSERT INTO " + qualify(schema, table) + " (" + quotedList(columns)
                    + ") VALUES (" + placeholders(columns.size()) + ")";
        }
        String using = columns.stream()
                .map(c -> "? AS " + quoteIdentifier(c))
                .collect(Collectors.joining(", "));
        String onClause = pkColumns.stream()
                .map(c -> "t." + quoteIdentifier(c) + " = s." + quoteIdentifier(c))
                .collect(Collectors.joining(" AND "));
        List<String> updatable = nonKeyColumns(columns, pkColumns);

        StringBuilder sb = new StringBuilder();
        sb.append("MERGE INTO ").append(qualify(schema, table)).append(" t USING (SELECT ")
                .append(using).append(" FROM DUAL) s ON (").append(onClause).append(')');
        if (!updatable.isEmpty()) {
            String updates = updatable.stream()
                    .map(c -> "t." + quoteIdentifier(c) + " = s." + quoteIdentifier(c))
                    .collect(Collectors.joining(", "));
            sb.append(" WHEN MATCHED THEN UPDATE SET ").append(updates);
            String guard = guardUnchangedRows
                    ? UpsertChangeGuard.condition(updatable,
                            c -> "t." + quoteIdentifier(c), c -> "s." + quoteIdentifier(c))
                    : null;
            if (guard != null) {
                // 值没变就不写：MERGE 对无变化的重放也报 1 影响行（实测），于是一轮安全余量
                // 重放就是一条假的 updated 日志。加了条件后无变化报 0，与 MySQL 目标一致。
                sb.append(" WHERE ").append(guard);
            }
        }
        String insertCols = quotedList(columns);
        String insertVals = columns.stream()
                .map(c -> "s." + quoteIdentifier(c))
                .collect(Collectors.joining(", "));
        sb.append(" WHEN NOT MATCHED THEN INSERT (").append(insertCols)
                .append(") VALUES (").append(insertVals).append(')');
        return sb.toString();
    }

    @Override
    public List<String> upsertBindOrder(List<String> columns, List<String> pkColumns) {
        // The MERGE names each value once, in the USING clause.
        return new ArrayList<>(columns);
    }

    @Override
    public boolean supportsInsertFirstInitialLoad() {
        return true;
    }

    @Override
    public String emptyTargetProbeSql(String schema, String table) {
        // Oracle has no LIMIT; ROWNUM stops the scan after the first row.
        return "SELECT 1 FROM " + qualify(schema, table) + " WHERE ROWNUM = 1";
    }

    @Override
    public String getPaginationSql(String baseSql, long offset, int limit) {
        // OFFSET/FETCH requires 12c; ROWNUM nesting works on every supported release.
        // offset 0 (the keyset page-cap case) must not use the rnum_ helper: the wrapper
        // would project it into the outer SELECT *, and the data copy builds its INSERT
        // column list from the result metadata — a leaked RNUM_ column lands in the target
        // statement and every chunk fails with "column not found".
        if (offset <= 0) {
            return "SELECT * FROM (" + baseSql + ") WHERE ROWNUM <= " + limit;
        }
        return "SELECT * FROM (SELECT a.*, ROWNUM rnum_ FROM (" + baseSql + ") a "
                + "WHERE ROWNUM <= " + (offset + limit) + ") WHERE rnum_ > " + offset;
    }

    @Override
    public String getProjectedPaginationSql(String baseSql, List<String> columnRefs,
                                            long offset, int limit) {
        // The offset wrapper needs the rnum_ helper column; an outer SELECT * would project it
        // into the result metadata as well (see getPaginationSql). Naming the columns here keeps
        // the copied row shape exactly the table's own.
        if (offset <= 0) {
            return getPaginationSql(baseSql, offset, limit);
        }
        return "SELECT " + String.join(", ", columnRefs)
                + " FROM (SELECT a.*, ROWNUM rnum_ FROM (" + baseSql + ") a "
                + "WHERE ROWNUM <= " + (offset + limit) + ") WHERE rnum_ > " + offset;
    }

    @Override
    public String getTruncateSql(String schema, String table) {
        return "TRUNCATE TABLE " + qualify(schema, table);
    }
}
