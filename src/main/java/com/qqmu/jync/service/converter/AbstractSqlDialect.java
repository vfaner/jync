package com.qqmu.jync.service.converter;

import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.TargetIdentifierCase;

import lombok.extern.slf4j.Slf4j;

/**
 * Shared dialect behaviour: identifier quoting, CREATE TABLE assembly, index DDL and
 * JDBC-type-driven type mapping.
 *
 * <p>Type mapping keys off {@link ColumnMeta#getJdbcType()} rather than the product type
 * name wherever possible. The driver has already classified the column into a portable
 * category, which is more reliable than matching a long tail of product-specific spellings.
 * Subclasses only need to name their own types for each category.
 */
@Slf4j
public abstract class AbstractSqlDialect implements SqlDialect {

    /** Target table/column/index identifier case policy; AUTO leaves dialect defaults. */
    protected TargetIdentifierCase targetIdentifierCase = TargetIdentifierCase.AUTO;

    /** Physical target spellings that must bypass bare-name folding, e.g. adopted case variants. */
    private final java.util.Set<String> exactTargetIdentifiers =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /**
     * A whole default of the form {@code nextval(...)} (optionally with a trailing cast).
     * Anchored on purpose: a literal default such as {@code 'nextval(foo)'} merely contains
     * the word and must survive.
     */
    private static final java.util.regex.Pattern SEQ_DEFAULT =
            java.util.regex.Pattern.compile(
                    "(?s)^\\s*NEXTVAL\\s*\\(.*\\)(\\s*::\\s*[A-Z_][A-Z0-9_ ]*)?\\s*$");

    @Override
    public String quoteIdentifier(String name) {
        return quoteIdentifierWithCase(name, true);
    }

    /**
     * Schema qualifiers are not part of the table/column case policy. They keep the
     * configured/resolved spelling while tables and columns may be converted.
     */
    @Override
    public String quoteSchemaIdentifier(String schema) {
        return quoteIdentifierWithCase(schema, false);
    }

    protected String quoteIdentifierWithCase(String name, boolean applyCasePolicy) {
        if (name == null) {
            return null;
        }
        char q = quoteChar();
        // A name that arrives already wrapped keeps its exact form: re-wrapping a wrapped
        // name would corrupt it. The shortcut is only safe when the interior cannot close
        // the identifier on its own — see isSafelyWrapped.
        if (isSafelyWrapped(name, q)) {
            return name;
        }
        String base = applyCasePolicy && !isExactTargetIdentifier(name)
                ? targetIdentifierCase.apply(name) : name;
        // Any other embedded quote char is doubled, which is how every symmetric-quote
        // product escapes it inside a quoted identifier. Stripping it instead would
        // silently rename the object: a column really named a"b would become ab.
        String escaped = normalizeBareIdentifier(base).replace(String.valueOf(q), "" + q + q);
        return q + escaped + q;
    }

    @Override
    public SqlDialect withTargetIdentifierCase(TargetIdentifierCase identifierCase) {
        TargetIdentifierCase mode = identifierCase == null
                ? TargetIdentifierCase.AUTO : identifierCase;
        if (mode == targetIdentifierCase) {
            return this;
        }
        try {
            AbstractSqlDialect copy = getClass().getDeclaredConstructor().newInstance();
            copy.targetIdentifierCase = mode;
            return copy;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Dialect " + getClass().getSimpleName()
                    + " cannot carry a target identifier-case policy", e);
        }
    }

    /**
     * Whether {@code name} is a complete quoted identifier that can be passed through as is.
     *
     * <p>Names come from the source dictionary, not from this application: backticks, brackets
     * and quotes are ordinary characters inside an identifier, so an object can literally be
     * named {@code `a`; DROP TABLE victim; -- `}. The first and last characters alone therefore
     * prove nothing — every quote inside the body must be doubled (its own escape), or the
     * name would end its quoting early and append a second statement to the DDL/DML Jync
     * sends to the target.
     */
    static boolean isSafelyWrapped(String name, char open, char close) {
        int last = name.length() - 2;
        if (last < 0 || name.charAt(0) != open || name.charAt(last + 1) != close) {
            return false;
        }
        for (int i = 1; i <= last; i++) {
            if (name.charAt(i) == close) {
                if (i + 1 > last || name.charAt(i + 1) != close) {
                    return false;
                }
                i++;
            }
        }
        return true;
    }

    static boolean isSafelyWrapped(String name, char q) {
        return isSafelyWrapped(name, q, q);
    }

    /**
     * Normalizes an unquoted identifier before it is wrapped. The default keeps the name as
     * reported by the source; dialects whose dictionary folds unquoted names (Oracle folds to
     * upper case) override it so generated DDL/DML lands on the conventional object instead
     * of a quoted, case-sensitive twin.
     */
    protected String normalizeBareIdentifier(String name) {
        return name;
    }

    /**
     * Rewrites the routine name in a CREATE/PROCEDURE/FUNCTION header to the target schema
     * and case-policy-quoted name, leaving parameters and body untouched.
     */
    protected String rewriteRoutineHeader(String sql, String schema, ProcedureMeta procedure) {
        if (sql == null || procedure == null || procedure.getName() == null
                || procedure.getName().isBlank()) {
            return sql;
        }
        return DdlHeader.replaceObjectName(sql, qualify(schema, procedure.getName()));
    }

    @Override
    public String resolveTargetIdentifier(String name) {
        if (name == null) {
            return null;
        }
        if (isExactTargetIdentifier(name)) {
            return name;
        }
        return normalizeBareIdentifier(targetIdentifierCase.apply(name));
    }

    @Override
    public SqlDialect isolatedCopy() {
        try {
            AbstractSqlDialect copy = getClass().getDeclaredConstructor().newInstance();
            copy.targetIdentifierCase = targetIdentifierCase;
            return copy;
        } catch (ReflectiveOperationException e) {
            return this;
        }
    }

    @Override
    public void preserveExactTargetIdentifier(String name) {
        if (name != null && !name.isBlank()) {
            exactTargetIdentifiers.add(name);
        }
    }

    @Override
    public boolean isExactTargetIdentifier(String name) {
        return name != null && exactTargetIdentifiers.contains(name);
    }

    protected abstract char quoteChar();

    @Override
    public String qualify(String schema, String name) {
        if (schema == null || schema.isBlank()) {
            return quoteIdentifier(name);
        }
        return quoteSchemaIdentifier(schema) + "." + quoteIdentifier(name);
    }

    @Override
    public String mapType(ColumnMeta column, DatabaseType sourceType) {
        String mapped = mapByJdbcType(column, sourceType);
        if (mapped != null) {
            return mapped;
        }
        // PostgreSQL reports uuid/json/jsonb/xml/enums as Types.OTHER and arrays as
        // Types.ARRAY with an internal name like "_int4"; no target can create a column
        // named "_int4", so map both onto portable types instead of passing the raw name.
        if (sourceType != null
                && sourceType.getFamily() == DatabaseType.DialectFamily.POSTGRES
                && (column.getJdbcType() == java.sql.Types.OTHER
                    || column.getJdbcType() == java.sql.Types.ARRAY
                    // pgjdbc reports a composite as STRUCT with its own type name, which a
                    // PG target does not have either; route it through the text mapping.
                    || column.getJdbcType() == java.sql.Types.STRUCT)) {
            return postgresOtherType(column);
        }
        // Unclassified type. Passing the source spelling through is only safe inside the
        // same product family, where the target's own dictionary knows it. A cross-family
        // pass-through (Oracle BINARY_FLOAT → MySQL, say) is invalid DDL, so those fall back
        // to the portable shape that can hold any value of the unknown type.
        String name = column.getTypeName();
        boolean sameFamily = sourceType != null && sourceType.getFamily() == family();
        if (sameFamily && name != null && !name.isBlank()) {
            log.warn("No type mapping for column {} (type {} / JDBC {}); passing through inside"
                    + " the same product family", column.getName(), name, column.getJdbcType());
            return name;
        }
        String fallback = looksBinary(name) ? blobType() : clobType();
        log.error("No portable mapping for column {} (type {} / JDBC {}); using {} so the"
                + " target DDL stays valid", column.getName(), name, column.getJdbcType(),
                fallback);
        return fallback;
    }

    private static boolean looksBinary(String typeName) {
        if (typeName == null) {
            return false;
        }
        String n = typeName.trim().toLowerCase(java.util.Locale.ROOT);
        return n.contains("binary") || n.contains("blob") || n.contains("image")
                || n.contains("geometry") || n.contains("geography") || n.contains("bytea");
    }

    /**
     * Whether a source column that arrives as BIT/BOOLEAN is really a MySQL-protocol
     * {@code TINYINT(1)} that has to be created and bound numerically. A MySQL-protocol
     * target is excluded: its boolean spelling already is {@code TINYINT(1)}.
     *
     * <p>Shared by the DDL mapping and {@link #bindJdbcType}: ETL types its placeholders
     * from the source column, so the two drifting apart would create a SMALLINT column and
     * then hand it a boolean parameter.
     */
    protected final boolean keepsTinyIntOneNumeric(DatabaseType sourceType) {
        return sourceType != null && sourceType.tinyIntOneIsNumeric()
                && family() != DatabaseType.DialectFamily.MYSQL;
    }

    /**
     * The bind type for a column the target DDL created through {@link #mapType}. Dialects
     * whose placeholders carry no extra typing keep the caller's effective type, except for
     * the MySQL-protocol {@code TINYINT(1)} source, whose column is numeric even though its
     * source metadata says BIT/BOOLEAN.
     */
    @Override
    public int bindJdbcType(ColumnMeta column, DatabaseType sourceType, int effectiveType) {
        if ((effectiveType == Types.BIT || effectiveType == Types.BOOLEAN)
                && column != null && column.getSize() != null && column.getSize() <= 1
                && keepsTinyIntOneNumeric(sourceType)) {
            return Types.SMALLINT;
        }
        return effectiveType;
    }

    /** Maps by {@link Types} category; returns null when the category is unknown. */
    protected String mapByJdbcType(ColumnMeta c, DatabaseType sourceType) {
        // A vendor type name or code canonicalizes first: the switch below only knows the
        // portable {@link Types} categories.
        VendorTypeMap.Canonical canonical = VendorTypeMap.canonical(sourceType, c);
        int jdbcType = canonical.jdbcType();
        int size = canonical.size() != null ? canonical.size()
                : (c.getSize() == null ? 0 : c.getSize());

        // JSON keeps its native type on targets that have one (MySQL, PostgreSQL) and
        // degrades to text elsewhere.
        if (VendorTypeMap.isJsonTypeName(c.getTypeName())) {
            return jsonType(c.getTypeName());
        }

        // MySQL's unsigned integers arrive with their signed JDBC width (TINYINT UNSIGNED
        // is Types.TINYINT, SMALLINT UNSIGNED is Types.SMALLINT, INT UNSIGNED is
        // Types.INTEGER), so the switch below would emit a column with half the source's
        // range and every value above the signed maximum would fail at insert. One band up
        // covers the full range; a MySQL-family target keeps the native unsigned spelling
        // instead. BIGINT UNSIGNED keeps its own decimal widening below.
        String unsignedInteger = mysqlUnsignedIntegerSpelling(c, sourceType);
        if (unsignedInteger != null) {
            if (family() == DatabaseType.DialectFamily.MYSQL) {
                return unsignedInteger;
            }
            return switch (unsignedInteger) {
                case "TINYINT UNSIGNED" -> smallIntType();
                case "SMALLINT UNSIGNED" -> intType();
                default -> bigIntType();
            };
        }

        switch (jdbcType) {
            case Types.BIT: {
                // BIT(1) is a boolean; MySQL's BIT(n>1) is an n-bit UNSIGNED integer the
                // driver returns as a byte array, so it needs an integer target (mapping
                // it to BOOLEAN parked baselines in the v1.7.1 docker matrix). Width
                // bands follow the representable range; BIT(64) needs an exact decimal
                // because 2^64-1 overflows signed BIGINT.
                Integer bitWidth = c.getSize();
                if (bitWidth != null && bitWidth > 1) {
                    if (bitWidth <= 8) {
                        return smallIntType();
                    }
                    if (bitWidth <= 16) {
                        return intType();
                    }
                    if (bitWidth <= 63) {
                        return bigIntType();
                    }
                    return decimalType(c, sourceType);
                }
                // MySQL-protocol TINYINT(1) arrives here as BIT(1) but is a 1-byte integer
                // (see DatabaseType#tinyIntOneIsNumeric). A genuine BOOLEAN — or Oracle's
                // NUMBER(1), whose range is -9..9 — would discard 2..127 and land a status
                // of 5 as true/1 (2.4.3 现场反馈). Keep the number on targets that are not
                // MySQL-protocol; there booleanType() already IS TINYINT(1).
                if (keepsTinyIntOneNumeric(sourceType)) {
                    return smallIntType();
                }
                return booleanType();
            }
            case Types.BOOLEAN:
                // MariaDB Connector/J reports TINYINT(1) as jdbc BOOLEAN rather than BIT.
                if (keepsTinyIntOneNumeric(sourceType)) {
                    return smallIntType();
                }
                return booleanType();
            case Types.TINYINT:
                return tinyIntType();
            case Types.SMALLINT:
                return smallIntType();
            case Types.INTEGER:
                return intType();
            case Types.BIGINT:
                // Connector/J reports BIGINT UNSIGNED as Types.BIGINT, TYPE_NAME
                // "BIGINT UNSIGNED", size 20: its top value 2^64-1 overflows every signed
                // BIGINT target, so non-MySQL targets widen to an exact 20-digit decimal;
                // MySQL-family targets keep the native unsigned type.
                if (isMysqlFamilyUnsigned(c, sourceType)) {
                    return unsignedBigIntType();
                }
                return bigIntType();
            case Types.REAL:
                return floatType();
            case Types.FLOAT:
            case Types.DOUBLE:
                return doubleType();
            case Types.NUMERIC:
            case Types.DECIMAL:
                // Raw metadata is passed through: distinguishing "scale 0" from "scale not
                // reported" is what keeps an unconstrained NUMBER from losing its fraction,
                // and clamping here would erase that distinction.
                return decimalType(c, sourceType);
            case Types.CHAR:
            case Types.NCHAR:
                return charType(Math.max(size, 1));
            case Types.VARCHAR:
            case Types.NVARCHAR:
            case Types.LONGVARCHAR:
            case Types.LONGNVARCHAR:
                return varcharType(size);
            case Types.DATE:
                if (isMysqlFamilyYear(c, sourceType)) {
                    // Connector/J reports YEAR as JDBC DATE, but row values are integer
                    // years and a DATE target cannot receive them. MySQL-family targets
                    // keep native YEAR; everyone else stores the year in a smallint.
                    return family() == DatabaseType.DialectFamily.MYSQL
                            ? "YEAR" : smallIntType();
                }
                return dateTypeFor(sourceType);
            case Types.TIME:
                return timeType();
            case Types.TIME_WITH_TIMEZONE:
                return timeTzType();
            case Types.TIMESTAMP:
                return timestampType();
            case Types.TIMESTAMP_WITH_TIMEZONE:
                return timestampTzType();
            case Types.BINARY:
            case Types.VARBINARY:
                return binaryType(size);
            case Types.LONGVARBINARY:
            case Types.BLOB:
                return blobType();
            case Types.CLOB:
            case Types.NCLOB:
                return clobType();
            default:
                return null;
        }
    }

    /** Target JSON column type; dialects without native JSON keep JSON as a character large
     *  object, which preserves the text. */
    protected String jsonType() {
        return clobType();
    }

    /**
     * As {@link #jsonType()}, with the source spelling. PostgreSQL distinguishes
     * {@code json} (text-preserving) from {@code jsonb} (normalized); a target that knows
     * both keeps the source's choice instead of flattening it.
     */
    protected String jsonType(String sourceTypeName) {
        return jsonType();
    }

    /** Maps a PostgreSQL Types.OTHER column onto types the target can create. */
    protected String postgresOtherType(ColumnMeta column) {
        String name = column.getTypeName();
        if (name == null) {
            return clobType();
        }
        switch (name.trim().toLowerCase(java.util.Locale.ROOT)) {
            case "uuid":
                return varcharType(36);
            default:
                // xml, enums and PG arrays (type names like "_int4") move as text.
                return clobType();
        }
    }

    protected int maxNumericPrecision() {
        return 38;
    }

    /**
     * Largest fractional digits the target's DECIMAL accepts. Defaults to the precision,
     * which is the SQL-standard rule; MySQL caps scale at 30 even though precision is 65.
     */
    protected int maxDecimalScale() {
        return maxNumericPrecision();
    }

    protected int defaultNumericPrecision() {
        return 38;
    }

    /**
     * Fractional digits reserved when the source reports no precision <em>and</em> no usable
     * scale. Zero would be wrong: an unconstrained numeric can hold a fraction, and a
     * DECIMAL(p,0) target truncates it on every insert without raising an error.
     */
    protected int unconstrainedNumericScale() {
        return Math.min(10, defaultNumericPrecision() / 2);
    }

    /**
     * MySQL-family YEAR columns reach us mislabelled as JDBC DATE (Connector/J metadata
     * quirk), even though the type name stays "YEAR" and the row values are integers.
     */
    private static boolean isMysqlFamilyYear(ColumnMeta c, DatabaseType sourceType) {
        return sourceType != null
                && sourceType.getFamily() == DatabaseType.DialectFamily.MYSQL
                && c.getTypeName() != null
                && "YEAR".equalsIgnoreCase(c.getTypeName().trim());
    }

    /**
     * Maps a source DATE column.
     *
     * <p>In the Oracle family (Oracle itself, 达梦 DM, 崖山 YashanDB) DATE is not a date: it
     * carries hours, minutes and seconds. Sending it to a date-only target type therefore
     * drops the time silently on every row. Whether the problem is reachable at all depends
     * on the driver — ojdbc may report such a column as either {@link Types#DATE} or
     * {@link Types#TIMESTAMP} — so this widens defensively and is a no-op when the driver
     * already reports TIMESTAMP.
     *
     * <p>The widening is skipped when the target is itself in the Oracle family, because
     * there DATE already means the same thing and rewriting it to TIMESTAMP would change
     * date-arithmetic semantics for no benefit. That leaves Oracle → 达梦 (DM) unwidened;
     * DM's DATE precision is not verified here, so confirm it before relying on that path.
     */
    protected String dateTypeFor(DatabaseType sourceType) {
        if (sourceType != null
                && sourceType.getFamily() == DatabaseType.DialectFamily.ORACLE
                && family() != DatabaseType.DialectFamily.ORACLE) {
            return timestampType();
        }
        return dateType();
    }

    // --- Type names each dialect must supply -------------------------------------------

    protected abstract String booleanType();

    protected abstract String tinyIntType();

    protected abstract String smallIntType();

    protected abstract String intType();

    protected abstract String bigIntType();

    /** Target type for MySQL-family {@code BIGINT UNSIGNED} (holds up to 2^64-1). Most
     *  products express that exact range as DECIMAL(20,0); MySQL-family targets override. */
    protected String unsignedBigIntType() {
        return "DECIMAL(20,0)";
    }

    /** Connector/J (and MariaDB driver) flag unsigned bigint only through the type name:
     *  JDBC type stays BIGINT and size becomes 20. The name must name BIGINT explicitly —
     *  INT UNSIGNED also arrives as Types.BIGINT, but a signed BIGINT holds its full range. */
    protected static boolean isMysqlFamilyUnsigned(ColumnMeta c, DatabaseType sourceType) {
        if (sourceType == null
                || sourceType.getFamily() != DatabaseType.DialectFamily.MYSQL
                || c.getJdbcType() != Types.BIGINT
                || c.getTypeName() == null) {
            return false;
        }
        String name = c.getTypeName().trim().toUpperCase(Locale.ROOT);
        return name.startsWith("BIGINT") && name.contains("UNSIGNED");
    }

    /**
     * The declared unsigned spelling of a MySQL-family integer column, or null when the
     * column is signed, comes from another family, or is an unsigned BIGINT (which needs the
     * decimal widening handled separately because 2^64-1 exceeds even a signed BIGINT).
     *
     * <p>The driver-reported JDBC type must match the declared width: an older Connector/J
     * reports INT UNSIGNED as {@link Types#BIGINT}, and that column's range already fits a
     * signed BIGINT, so re-widening it would be a needless type change.
     */
    private static String mysqlUnsignedIntegerSpelling(ColumnMeta c, DatabaseType sourceType) {
        if (sourceType == null
                || sourceType.getFamily() != DatabaseType.DialectFamily.MYSQL
                || c.getTypeName() == null) {
            return null;
        }
        String name = c.getTypeName().trim().toUpperCase(Locale.ROOT).replaceAll("\\s+", " ");
        if (!name.contains("UNSIGNED")) {
            return null;
        }
        int jdbcType = c.getJdbcType();
        if (jdbcType == Types.TINYINT && name.startsWith("TINYINT")) {
            return "TINYINT UNSIGNED";
        }
        if (jdbcType == Types.SMALLINT && name.startsWith("SMALLINT")) {
            return "SMALLINT UNSIGNED";
        }
        if (jdbcType == Types.INTEGER
                && (name.startsWith("INT") || name.startsWith("INTEGER")
                    || name.startsWith("MEDIUMINT"))) {
            return name.startsWith("MEDIUMINT") ? "MEDIUMINT UNSIGNED" : "INT UNSIGNED";
        }
        return null;
    }

    protected abstract String floatType();

    protected abstract String doubleType();

    protected abstract String dateType();

    protected abstract String timeType();

    /** Target type for TIME WITH TIME ZONE. Dialects without a zone-bearing time type
     *  (MySQL, SQL Server, DB2) fall back to the plain time type and lose the offset. */
    protected String timeTzType() {
        return timeType();
    }

    protected abstract String timestampType();

    protected String timestampTzType() {
        return timestampType();
    }

    protected abstract String blobType();

    protected abstract String clobType();

    protected String charType(int size) {
        if (size > maxCharLength()) {
            // A fixed-width source wider than this product's CHAR ceiling cannot keep its
            // declared width. Narrowing it silently produces a column that rejects the very
            // rows it was created for, so promote to the width-preserving VARCHAR/LOB form
            // instead — the padding semantics are lost either way once the ceiling is hit.
            return varcharType(size);
        }
        return "CHAR(" + size + ")";
    }

    /**
     * A VARCHAR of the given length, promoted to a LOB type when the source length exceeds
     * what this dialect allows inline.
     */
    protected String varcharType(int size) {
        if (size <= 0 || size > maxVarcharLength()) {
            return clobType();
        }
        return "VARCHAR(" + size + ")";
    }

    protected String binaryType(int size) {
        if (size <= 0 || size > maxVarcharLength()) {
            return blobType();
        }
        return "VARBINARY(" + size + ")";
    }

    /**
     * Maps a NUMERIC/DECIMAL column, treating "not reported" and "zero" as different answers.
     *
     * <p>A previous form of this method clamped the precision before deciding, which made its
     * own {@code precision <= 0} branch unreachable and left every unconstrained numeric as
     * {@code DECIMAL(38,0)} — silently truncating fractions. The distinction now survives:
     *
     * <ul>
     *   <li>precision and scale both usable → copied through</li>
     *   <li>precision missing, scale usable → widest precision, source scale</li>
     *   <li>both missing → widest precision with {@link #unconstrainedNumericScale()}
     *       fractional digits, so a fraction is preserved rather than rounded away</li>
     * </ul>
     */
    protected String decimalType(ColumnMeta c, DatabaseType sourceType) {
        Integer rawPrecision = c.getSize();
        Integer rawScale = c.getDecimalDigits();

        // "Declared" and "representable" are different questions, and conflating them loses
        // data: a NUMBER(38,4) going to DB2 has a precision the source stated plainly, it is
        // just wider than DB2's 31-digit ceiling. That needs clamping, not the unconstrained
        // treatment below -- which would discard the declared scale of 4.
        //
        // pgjdbc encodes an unconstrained PostgreSQL numeric as precision 131089 / scale 0
        // (the widest possible numeric's digit count). Taken literally, that is "a declared
        // integer wider than every target": DECIMAL(38,0), which silently rounds away every
        // fraction. No real declaration reaches five digits (PostgreSQL's own numeric caps
        // at 1000, MySQL at 65), so the sentinel is recognised and handled as unconstrained.
        boolean reportedUnconstrained = rawPrecision != null && rawPrecision > 10_000;
        boolean precisionDeclared = rawPrecision != null && rawPrecision > 0
                && !reportedUnconstrained;
        // Oracle marks an unconstrained NUMBER with scale -127, and some drivers report null
        // instead. Either way the value may have a fraction.
        boolean scaleKnown = rawScale != null && rawScale >= 0 && !reportedUnconstrained;

        if (scaleKnown && isUnconstrainedOracleNumber(c, sourceType, precisionDeclared)) {
            // Drivers also report this case as a plain 0, which is indistinguishable from a
            // genuine integer NUMBER(p,0) except by the absent precision.
            scaleKnown = false;
        }

        if (!precisionDeclared && !scaleKnown) {
            String mapped = "DECIMAL(" + defaultNumericPrecision() + ","
                    + unconstrainedNumericScale() + ")";
            log.warn("Column {} has an unconstrained {} (precision {}, scale {}); mapping to "
                            + "{} so a fractional value is not truncated. Constrain the source "
                            + "type, or set a DDL override, if a different precision is wanted.",
                    c.getName(), c.getTypeName(), rawPrecision, rawScale, mapped);
            return mapped;
        }

        int p = precisionDeclared ? Math.min(rawPrecision, maxNumericPrecision()) : defaultNumericPrecision();
        int s = scaleKnown ? Math.max(Math.min(rawScale, maxDecimalScale()), 0) : 0;
        if (s > p) {
            // Oracle NUMBER(4,6) and PostgreSQL 15+ numeric(2,3) allow scale > precision:
            // the value is a fraction with more digits than the declared precision. Clamping
            // scale to p silently rounded it; widen precision to keep every fraction digit.
            p = Math.min(maxNumericPrecision(), s);
        }
        return "DECIMAL(" + p + "," + s + ")";
    }

    /**
     * True for an Oracle-family NUMBER (Oracle, 达梦 DM, 崖山 YashanDB) declared with neither
     * precision nor scale, which behaves as a floating-point decimal rather than an integer.
     */
    private boolean isUnconstrainedOracleNumber(ColumnMeta c, DatabaseType sourceType,
                                                boolean precisionDeclared) {
        return !precisionDeclared
                && sourceType != null
                && sourceType.getFamily() == DatabaseType.DialectFamily.ORACLE
                && c.getTypeName() != null
                && c.getTypeName().toUpperCase().startsWith("NUMBER");
    }

    protected int maxVarcharLength() {
        return 65535;
    }

    protected int maxCharLength() {
        return 255;
    }

    // --- DDL assembly -------------------------------------------------------------------

    @Override
    public String getCreateTableSql(TableMeta table, String targetSchema, String targetTable,
                                    DatabaseType sourceType) {
        return buildCreateTableSql(table, targetSchema, targetTable, sourceType,
                createTableSuffix(table), true);
    }

    @Override
    public String getCreateTableSqlWithoutCharset(TableMeta table, String targetSchema,
                                                  String targetTable, DatabaseType sourceType) {
        return buildCreateTableSql(table, targetSchema, targetTable, sourceType,
                createTableSuffixWithoutCharset(table), false);
    }

    /**
     * A table clause that cannot fail on an older target: same as {@link #createTableSuffix}
     * for dialects that do not inherit charset/collation, so only MySQL overrides it.
     */
    protected String createTableSuffixWithoutCharset(TableMeta table) {
        return createTableSuffix(table);
    }

    private String buildCreateTableSql(TableMeta table, String targetSchema, String targetTable,
                                       DatabaseType sourceType, String suffix,
                                       boolean includeColumnCharset) {
        StringBuilder sb = new StringBuilder();
        sb.append("CREATE TABLE ").append(qualify(targetSchema, targetTable)).append(" (\n");

        List<String> defs = new ArrayList<>();
        Map<String, String> typeOverrides = new LinkedHashMap<>(
                createColumnTypeOverrides(table, sourceType));
        if (appliesKeyWidthSeparately()) {
            applyKeyWidthOverrides(table, sourceType, typeOverrides);
        }
        for (ColumnMeta col : table.getColumns()) {
            defs.add("  " + columnDefinition(col, sourceType, typeOverrides.get(keyOf(col)),
                    true, includeColumnCharset));
        }
        if (table.hasPrimaryKey()) {
            String pkCols = table.getPrimaryKeys().stream()
                    .map(this::quoteIdentifier)
                    .collect(Collectors.joining(", "));
            defs.add("  PRIMARY KEY (" + pkCols + ")");
        }
        String extraConstraint = additionalTableConstraint(table, targetTable);
        if (extraConstraint != null && !extraConstraint.isBlank()) {
            defs.add("  " + extraConstraint);
        }
        sb.append(String.join(",\n", defs));
        sb.append("\n)");
        sb.append(suffix);
        return sb.toString();
    }

    /**
     * Optional CHARACTER SET / COLLATE suffix for a column definition. Only MySQL-family
     * targets override it, and only for character columns from a MySQL-family source.
     */
    protected String columnCharsetClause(ColumnMeta col, DatabaseType sourceType) {
        return null;
    }

    /**
     * Charset/collation clause for the old-target fallback DDL. A dialect may keep the
     * subset of the source override that its older target is known to understand; the
     * default drops the clause entirely.
     */
    protected String columnCharsetClauseWithoutCharset(ColumnMeta col, DatabaseType sourceType) {
        return null;
    }

    /** One column's definition inside CREATE TABLE. */
    protected String columnDefinition(ColumnMeta col, DatabaseType sourceType) {
        return columnDefinition(col, sourceType, null);
    }

    /**
     * One column's definition, with an optional target type chosen for the whole table rather
     * than from the column alone (MySQL's row-size budget is the one user).
     */
    protected String columnDefinition(ColumnMeta col, DatabaseType sourceType,
                                      String typeOverride) {
        return columnDefinition(col, sourceType, typeOverride, true);
    }

    /**
     * @param allowAutoIncrement false for an ALTER ADD whose dialect cannot put the
     *     auto-increment attribute on a column at this point (DM requires it to be part of
     *     the primary key, which an added column is not); the plain mapped type is used
     */
    protected String columnDefinition(ColumnMeta col, DatabaseType sourceType,
                                      String typeOverride, boolean allowAutoIncrement) {
        return columnDefinition(col, sourceType, typeOverride, allowAutoIncrement, true);
    }

    /**
     * Full-form column definition; {@code includeColumnCharset} is false only on the
     * old-target CREATE TABLE/ALTER fallback, which may keep only a target-safe subset of
     * the source charset/collation clause.
     */
    protected String columnDefinition(ColumnMeta col, DatabaseType sourceType,
                                      String typeOverride, boolean allowAutoIncrement,
                                      boolean includeColumnCharset) {
        StringBuilder sb = new StringBuilder();
        sb.append(quoteIdentifier(col.getName())).append(' ');

        String type;
        if (allowAutoIncrement && col.isAutoIncrement()
                && autoIncrementColumnType(col, sourceType) != null) {
            type = autoIncrementColumnType(col, sourceType);
        } else if (typeOverride != null) {
            type = typeOverride;
        } else {
            type = mapType(col, sourceType);
        }
        sb.append(type);
        String charsetClause = includeColumnCharset
                ? columnCharsetClause(col, sourceType)
                : columnCharsetClauseWithoutCharset(col, sourceType);
        if (charsetClause != null && !charsetClause.isEmpty()) {
            sb.append(charsetClause);
        }

        // The auto-increment clause must follow the type IMMEDIATELY. T-SQL rejected the
        // old "type NOT NULL IDENTITY(1,1)" order — IDENTITY has to precede NOT NULL;
        // MySQL accepts AUTO_INCREMENT in this position too.
        if (allowAutoIncrement && col.isAutoIncrement()) {
            String clause = autoIncrementClause();
            if (clause != null && !clause.isEmpty()) {
                sb.append(' ').append(clause);
            }
        }

        // A primary key column is implicitly NOT NULL; stating it is harmless and clearer.
        // DB2 is the exception: its grammar puts NOT NULL BEFORE the identity clause, and an
        // identity column is implicitly NOT NULL anyway, so it simply omits the tail.
        String nullClause = null;
        if (!col.isNullable() && (!col.isAutoIncrement() || notNullAfterIdentityClause())) {
            nullClause = " NOT NULL";
        }

        ResolvedDefault resolved = resolveDefault(col, sourceType, type);
        if (resolved.omissionReason() != null) {
            // Losing a default is recoverable; a CREATE TABLE the target rejects is not.
            log.debug("Skipping the default of column {} ({}): {}",
                    col.getName(), type, resolved.omissionReason());
        }
        String def = resolved.rendered();
        String defaultClause = def == null ? null : " DEFAULT " + def;

        // Oracle's column grammar is name type [DEFAULT expr] [inline constraint ...]: a
        // DEFAULT after NOT NULL is a syntax error (ORA-00907). MySQL, PostgreSQL, T-SQL and
        // DB2 all accept DEFAULT in either position, so their order is left unchanged.
        if (defaultBeforeNotNull()) {
            if (defaultClause != null) {
                sb.append(defaultClause);
            }
            if (nullClause != null) {
                sb.append(nullClause);
            }
        } else {
            if (nullClause != null) {
                sb.append(nullClause);
            }
            if (defaultClause != null) {
                sb.append(defaultClause);
            }
        }
        sb.append(columnCommentClause(col));
        return sb.toString();
    }

    /** Result of resolving one source default for a concrete target type. */
    protected record ResolvedDefault(String rendered, String omissionReason) {
        static ResolvedDefault ok(String rendered) {
            return new ResolvedDefault(rendered, null);
        }
    }

    /**
     * Single place that decides whether a source column default can be emitted for the
     * mapped target type. Used both by {@link #columnDefinition} and by
     * {@link #omittedDefaultNotices} so precheck/change-log notes cannot disagree with DDL.
     */
    private ResolvedDefault resolveDefault(ColumnMeta col, DatabaseType sourceType,
                                           String targetType) {
        String def = renderDefaultValue(col);
        if (def == null) {
            if (col.getDefaultValue() != null && !col.getDefaultValue().isBlank()
                    && !col.isAutoIncrement()) {
                return new ResolvedDefault(null, "default expression '"
                        + shortenDefault(col.getDefaultValue()) + "' is not portable to "
                        + family().name().toLowerCase(Locale.ROOT));
            }
            return ResolvedDefault.ok(null);
        }
        if (!defaultClauseAllowed(targetType)) {
            return new ResolvedDefault(null, "target type " + targetType
                    + " does not accept a default value");
        }
        def = adjustDefaultForType(def, targetType);
        if (def == null) {
            return new ResolvedDefault(null, "default '" + shortenDefault(col.getDefaultValue())
                    + "' is incompatible with target type " + targetType);
        }
        if (!isTemporalTypeDeclaration(targetType) && isCurrentTimeDefaultExpression(def)) {
            // A current-time function is only a valid, portable default on a temporal target
            // column. MySQL-family products reject it on VARCHAR/numeric columns outright
            // (Invalid default value), while other targets may coerce it into a
            // product-specific string format that differs from the source. Same-family copies
            // keep the source spelling; cross-family copies drop the default.
            String original = col.getDefaultValue();
            if (sourceType != null && sourceType.getFamily() == family()
                    && original != null && !original.isBlank()
                    && isCurrentTimestampDefault(original.trim().toUpperCase(Locale.ROOT))) {
                return ResolvedDefault.ok(original.trim());
            }
            return new ResolvedDefault(null, "current-time default '"
                    + shortenDefault(original) + "' is incompatible with target type "
                    + targetType);
        }
        return ResolvedDefault.ok(def);
    }

    private static String shortenDefault(String value) {
        if (value == null) {
            return "";
        }
        String s = value.trim();
        return s.length() <= 80 ? s : s.substring(0, 77) + "...";
    }

    /**
     * Notes for every source default that will be omitted on this target. The type plan is
     * the same one {@link #buildCreateTableSql} uses (including MySQL's row-size narrowing),
     * so the note matches what DDL generation will actually do.
     */
    @Override
    public List<String> omittedDefaultNotices(TableMeta table, DatabaseType sourceType,
                                              java.util.Collection<String> columnNames) {
        if (table == null || table.getColumns() == null || table.getColumns().isEmpty()) {
            return List.of();
        }
        Set<String> filter = null;
        if (columnNames != null && !columnNames.isEmpty()) {
            filter = new java.util.HashSet<>();
            for (String name : columnNames) {
                if (name != null) {
                    filter.add(name.toUpperCase(Locale.ROOT));
                }
            }
        }
        Map<String, String> typeOverrides = new LinkedHashMap<>(
                createColumnTypeOverrides(table, sourceType));
        if (appliesKeyWidthSeparately()) {
            applyKeyWidthOverrides(table, sourceType, typeOverrides);
        }
        List<String> notices = new ArrayList<>();
        for (ColumnMeta col : table.getColumns()) {
            if (col == null || col.getName() == null) {
                continue;
            }
            if (filter != null && !filter.contains(col.getName().toUpperCase(Locale.ROOT))) {
                continue;
            }
            String type = typeOverrides.getOrDefault(keyOf(col), mapType(col, sourceType));
            ResolvedDefault resolved = resolveDefault(col, sourceType, type);
            if (resolved.omissionReason() != null) {
                notices.add("column " + col.getName() + " default "
                        + "'" + shortenDefault(col.getDefaultValue()) + "' omitted ("
                        + resolved.omissionReason() + ")");
            }
        }
        return notices;
    }

    /**
     * Whether a {@code DEFAULT} clause is legal on this already-rendered target type.
     *
     * <p>Only MySQL needs this: it rejects a default on TEXT/BLOB (error 1101 on 5.7; 8.0
     * takes an expression default only), which a row-size narrowing can turn a column into.
     * Every other product accepts a default on its LOB types.
     */
    protected boolean defaultClauseAllowed(String targetType) {
        return true;
    }

    /**
     * Whether a rendered target type declaration can carry a CURRENT_TIMESTAMP-style default.
     * Covers DATE/DATETIME/TIMESTAMP variants (including DATETIME2/DATETIMEOFFSET/TIMESTAMP
     * WITH TIME ZONE) across dialects. A TIME column is deliberately excluded: MySQL and
     * several strict targets reject a timestamp-typed default there, while the source's
     * CURRENT_TIME-style defaults are not recognised as timestamp defaults in the first place.
     */
    private static boolean isTemporalTypeDeclaration(String type) {
        if (type == null) {
            return false;
        }
        String upper = type.trim().toUpperCase(Locale.ROOT);
        // DATE also covers DATETIME/DATETIMEOFFSET; TIMESTAMP covers TIMESTAMPTZ variants.
        return upper.startsWith("DATE") || upper.startsWith("TIMESTAMP")
                || upper.startsWith("SMALLDATETIME");
    }

    /**
     * Whether an already-rendered default is a product current-time function (possibly after
     * {@link #adjustDefaultForType}). Covers the functions produced by the editable dialects:
     * CURRENT_TIMESTAMP[(n)], SYSTIMESTAMP, SYSDATETIME(), SYSDATETIMEOFFSET(), GETDATE(),
     * NOW(), and the parenthesized CURRENT_DATE expression form.
     */
    private boolean isCurrentTimeDefaultExpression(String renderedDefault) {
        if (renderedDefault == null) {
            return false;
        }
        String upper = renderedDefault.trim().toUpperCase(Locale.ROOT);
        return isCurrentTimestampDefault(upper)
                || upper.startsWith("CURRENT_DATE") || upper.startsWith("(CURRENT_DATE");
    }

    /**
     * Rewrites an already-rendered default so it matches the rendered target type.
     *
     * <p>Examples handled per product: MySQL's DATE columns cannot hold a
     * CURRENT_TIMESTAMP default (it becomes the {@code (CURRENT_DATE)} expression form),
     * and SQL Server's DATETIME2 needs SYSDATETIME() rather than the datetime-precision
     * GETDATE() the portable renderer produced. Null input passes through.
     */
    protected String adjustDefaultForType(String renderedDefault, String targetType) {
        return renderedDefault;
    }

    /**
     * Target column types chosen for the whole table instead of per column, keyed by
     * {@link #keyOf(ColumnMeta)}. Empty when the target has no whole-table constraint.
     */
    /**
     * Maximum key length (bytes) for this target's PRIMARY KEY and secondary UNIQUE indexes.
     * 0 means the product does not advertise a limit here (no key-width narrowing).
     */
    protected long maxPrimaryKeyBytes() {
        return 0L;
    }

    protected long maxUniqueKeyBytes() {
        return maxPrimaryKeyBytes();
    }

    /** Worst-case bytes per character of a text key column in the target declaration. */
    protected int keyTextBytesPerChar(ColumnMeta col, DatabaseType sourceType,
                                      String effectiveType) {
        return 4;
    }

    /** Target declaration for a text key column narrowed to {@code chars} characters. */
    protected String narrowedKeyTextType(ColumnMeta col, DatabaseType sourceType,
                                         String effectiveType, int chars) {
        return varcharType(Math.max(1, chars));
    }

    /**
     * Narrows text columns participating in the primary key or a secondary unique index so
     * the target can actually create that key. A source VARCHAR(800) utf8mb4 column mapped
     * verbatim exceeds InnoDB's 3072-byte key; Oracle maps VARCHAR2(1500) to CLOB (which
     * cannot be a primary key); SQL Server maps NVARCHAR(500) to a 1000-byte key above the
     * clustered-index limit. We keep the longest prefix the target can index rather than
     * letting CREATE TABLE fail; values that exceed the narrowed declaration fail at write
     * time (never silently truncated).
     */
    protected boolean appliesKeyWidthSeparately() {
        return true;
    }

    protected void applyKeyWidthOverrides(TableMeta table, DatabaseType sourceType,
                                          Map<String, String> typeOverrides) {
        long pkBudget = maxPrimaryKeyBytes();
        long uniqueBudget = maxUniqueKeyBytes();
        if ((pkBudget <= 0 && uniqueBudget <= 0) || table == null
                || table.getColumns() == null || table.getColumns().isEmpty()) {
            return;
        }
        Map<String, ColumnMeta> byName = new LinkedHashMap<>();
        Map<String, String> effective = new LinkedHashMap<>();
        Map<String, Integer> chars = new LinkedHashMap<>();
        for (ColumnMeta col : table.getColumns()) {
            if (col == null || col.getName() == null) {
                continue;
            }
            String key = keyOf(col);
            byName.put(key, col);
            String type = typeOverrides.getOrDefault(key, mapType(col, sourceType));
            effective.put(key, type);
            int length = textTypeChars(type, col);
            if (length > 0) {
                chars.put(key, length);
            }
        }
        if (pkBudget > 0 && table.getPrimaryKeys() != null
                && !table.getPrimaryKeys().isEmpty()) {
            fitKeyColumns(table, sourceType, "PRIMARY KEY", table.getPrimaryKeys(),
                    pkBudget, byName, effective, chars, typeOverrides);
        }
        if (uniqueBudget > 0 && table.getIndexes() != null) {
            for (IndexMeta index : table.getIndexes()) {
                if (index == null || !index.isUnique() || index.isPrimaryKey()
                        || index.getColumns() == null || index.getColumns().isEmpty()) {
                    continue;
                }
                fitKeyColumns(table, sourceType,
                        "UNIQUE index " + (index.getName() == null ? "" : index.getName()),
                        index.getColumns(), uniqueBudget, byName, effective, chars,
                        typeOverrides);
            }
        }
    }

    private void fitKeyColumns(TableMeta table, DatabaseType sourceType, String label,
                               List<String> keyColumns, long budget,
                               Map<String, ColumnMeta> byName,
                               Map<String, String> effective,
                               Map<String, Integer> chars,
                               Map<String, String> typeOverrides) {
        List<String> textKeys = new ArrayList<>();
        List<Integer> byteCosts = new ArrayList<>();
        long fixed = 0L;
        for (String column : keyColumns) {
            if (column == null) {
                continue;
            }
            String key = column.toUpperCase(Locale.ROOT);
            ColumnMeta col = byName.get(key);
            if (col == null) {
                continue;
            }
            String type = effective.get(key);
            if (chars.containsKey(key)) {
                int bpc = Math.max(1, keyTextBytesPerChar(col, sourceType, type));
                textKeys.add(key);
                byteCosts.add(bpc);
            } else {
                fixed += keyFixedBytes(col, type);
            }
        }
        if (textKeys.isEmpty()) {
            if (fixed > budget) {
                log.warn("Table {} {} needs about {} key byte(s) on {} (limit {}); widen the"
                        + " target key limit or shorten the source key columns.",
                        table.getName(), label, fixed, getClass().getSimpleName(), budget);
            }
            return;
        }
        if (fixed >= budget) {
            log.warn("Table {} {} has non-text key columns needing about {} byte(s) on {},"
                    + " already above the {} byte limit; the key cannot be created as declared.",
                    table.getName(), label, fixed, getClass().getSimpleName(), budget);
            return;
        }
        long available = budget - fixed;
        long total = 0L;
        for (int i = 0; i < textKeys.size(); i++) {
            total += (long) chars.get(textKeys.get(i)) * byteCosts.get(i);
        }
        if (total <= available) {
            return;
        }
        int[] limits = new int[textKeys.size()];
        for (int i = 0; i < textKeys.size(); i++) {
            long original = chars.get(textKeys.get(i));
            limits[i] = (int) Math.max(1L, Math.min(original,
                    original * available / Math.max(1L, total)));
        }
        long used = 0L;
        for (int i = 0; i < limits.length; i++) {
            used += (long) limits[i] * byteCosts.get(i);
        }
        while (used > available) {
            int largest = -1;
            long largestBytes = 0L;
            for (int i = 0; i < limits.length; i++) {
                if (limits[i] > 1 && (long) limits[i] * byteCosts.get(i) > largestBytes) {
                    largest = i;
                    largestBytes = (long) limits[i] * byteCosts.get(i);
                }
            }
            if (largest < 0) {
                break;
            }
            limits[largest]--;
            used -= byteCosts.get(largest);
        }
        if (used > available) {
            log.warn("Table {} {} cannot fit its text columns into {} target key byte(s);"
                    + " even one character per column needs about {} byte(s). CREATE TABLE"
                    + " may still fail on the target key limit.",
                    table.getName(), label, budget, used);
            return;
        }
        List<String> changes = new ArrayList<>();
        for (int i = 0; i < textKeys.size(); i++) {
            String key = textKeys.get(i);
            int original = chars.get(key);
            if (limits[i] >= original) {
                continue;
            }
            ColumnMeta col = byName.get(key);
            String oldType = effective.get(key);
            String newType = narrowedKeyTextType(col, sourceType, oldType, limits[i]);
            typeOverrides.put(key, newType);
            effective.put(key, newType);
            chars.put(key, limits[i]);
            changes.add(col.getName() + " " + oldType + " -> " + newType);
        }
        if (!changes.isEmpty()) {
            log.warn("Table {} {} narrowed column(s) {} for the {} byte target key limit;"
                    + " source values longer than the target declaration will fail at"
                    + " write time instead of being truncated.",
                    table.getName(), label, String.join(", ", changes), budget);
        }
    }

    private static long keyFixedBytes(ColumnMeta col, String type) {
        if (type != null) {
            String upper = type.trim().toUpperCase(Locale.ROOT);
            if (upper.startsWith("BINARY(") || upper.startsWith("VARBINARY(")
                    || upper.startsWith("RAW(")) {
                int open = upper.indexOf('(');
                int close = upper.indexOf(')', open + 1);
                if (open > 0 && close > open) {
                    try {
                        return Long.parseLong(upper.substring(open + 1, close).trim());
                    } catch (NumberFormatException ignored) {
                        // fall through to the JDBC width
                    }
                }
            }
        }
        return switch (col.getJdbcType()) {
            case Types.TINYINT, Types.BOOLEAN, Types.BIT -> 1;
            case Types.SMALLINT -> 2;
            case Types.INTEGER, Types.REAL, Types.FLOAT -> 4;
            case Types.BIGINT, Types.DOUBLE, Types.DATE, Types.TIME -> 8;
            case Types.TIMESTAMP -> 12;
            case Types.NUMERIC, Types.DECIMAL -> 16;
            default -> 16;
        };
    }

    /** Declared character width of a mapped text type, or 0 for a non-text type. */
    private static int textTypeChars(String type, ColumnMeta col) {
        if (type == null) {
            return 0;
        }
        String upper = type.trim().toUpperCase(Locale.ROOT);
        if (upper.startsWith("LONGTEXT") || upper.startsWith("MEDIUMTEXT")
                || upper.startsWith("TEXT") || upper.startsWith("CLOB")
                || upper.startsWith("NCLOB")) {
            // A key column mapped to a LOB (Oracle wide VARCHAR2, unknown-width text) must
            // be narrowed to the target's indexable width, not emitted as an illegal LOB
            // key; an unknown declared width is treated as unbounded and gets the max.
            return col.getSize() == null || col.getSize() <= 0
                    ? Integer.MAX_VALUE : col.getSize();
        }
        if (!(upper.startsWith("CHAR") || upper.startsWith("VARCHAR")
                || upper.startsWith("NCHAR") || upper.startsWith("NVARCHAR")
                || upper.startsWith("VARCHAR2"))) {
            return 0;
        }
        int open = upper.indexOf('(');
        if (open < 0) {
            return col.getSize() == null ? 0 : col.getSize();
        }
        int close = upper.indexOf(')', open + 1);
        if (close <= open) {
            return 0;
        }
        String body = upper.substring(open + 1, close).trim().split("[ ,]")[0];
        try {
            return Integer.parseInt(body);
        } catch (NumberFormatException e) {
            return col.getSize() == null ? 0 : col.getSize();
        }
    }

    protected Map<String, String> createColumnTypeOverrides(TableMeta table,
                                                            DatabaseType sourceType) {
        return java.util.Collections.emptyMap();
    }

    /** Case-folded key used by {@link #createColumnTypeOverrides}. */
    protected static String keyOf(ColumnMeta col) {
        return col.getName() == null ? "" : col.getName().toUpperCase(java.util.Locale.ROOT);
    }

    /** Trailing comment clause of a column definition; empty for targets without one. */
    protected String columnCommentClause(ColumnMeta col) {
        return "";
    }

    /**
     * Standard {@code COMMENT ON TABLE/COLUMN} statements for targets that keep comments as
     * separate DDL (Oracle-family, PostgreSQL-family, DB2, HANA). Only non-blank comments are
     * emitted for a newly created table; clearing an existing comment is handled by the
     * per-table/per-column change paths, which pass a blank value and emit {@code IS NULL}.
     */
    protected List<String> standardCommentDdl(TableMeta table, String schema, String tableName) {
        List<String> ddl = new ArrayList<>();
        if (table.getRemarks() != null && !table.getRemarks().isBlank()) {
            ddl.add(commentOnTableSql(schema, tableName, table.getRemarks()));
        }
        for (ColumnMeta column : table.getColumns()) {
            if (column.getRemarks() != null && !column.getRemarks().isBlank()) {
                ddl.add(commentOnColumnSql(schema, tableName, column.getName(),
                        column.getRemarks()));
            }
        }
        return ddl;
    }

    protected String commentOnTableSql(String schema, String table, String comment) {
        return "COMMENT ON TABLE " + qualify(schema, table) + " IS " + commentLiteral(comment);
    }

    protected String commentOnColumnSql(String schema, String table, String column,
                                        String comment) {
        return "COMMENT ON COLUMN " + qualify(schema, table) + "."
                + quoteIdentifier(column) + " IS " + commentLiteral(comment);
    }

    /** SQL literal for a comment; null/blank means "remove the comment". */
    protected static String commentLiteral(String comment) {
        return comment == null || comment.isBlank()
                ? "NULL"
                : "'" + comment.replace("'", "''") + "'";
    }

    /**
     * A single type token that already implies identity/serial behaviour (e.g. PostgreSQL
     * {@code BIGSERIAL}); null when the dialect uses a separate clause instead.
     */
    protected String autoIncrementColumnType(ColumnMeta col, DatabaseType sourceType) {
        return null;
    }

    /** A trailing clause such as {@code AUTO_INCREMENT} or {@code IDENTITY(1,1)}. */
    protected String autoIncrementClause() {
        return null;
    }

    protected String createTableSuffix(TableMeta table) {
        return "";
    }

    /**
     * An extra inline table constraint (e.g. MySQL's required key on an AUTO_INCREMENT
     * column), or {@code null} when the dialect needs none.
     */
    protected String additionalTableConstraint(TableMeta table, String targetTable) {
        return null;
    }

    /**
     * Whether {@code NOT NULL} may be emitted after the auto-increment/identity clause.
     * T-SQL and MySQL require/accept that order; DB2 rejects it (SQL0104) and its identity
     * columns are already implicitly NOT NULL.
     */
    protected boolean notNullAfterIdentityClause() {
        return true;
    }

    /**
     * Whether {@code DEFAULT} must be emitted before {@code NOT NULL}. Oracle's grammar is
     * {@code column_name data_type [DEFAULT expr] [inline_constraint ...]}, so the MySQL order
     * produces ORA-00907; every other supported target accepts either order.
     */
    protected boolean defaultBeforeNotNull() {
        return false;
    }

    /**
     * Strips redundant balanced outer parentheses from a default expression
     * ({@code ((0)) -> 0}, {@code (getdate()) -> getdate()}, {@code (N'x') -> N'x'}).
     * Only parentheses that enclose the whole expression are removed; string literals are
     * skipped so a closing parenthesis inside them cannot end the outer pair early.
     */
    private static String unwrapOuterParentheses(String value) {
        String s = value.trim();
        while (s.length() >= 2 && s.charAt(0) == '(' && s.charAt(s.length() - 1) == ')'
                && outerParenthesesWrapWhole(s)) {
            s = s.substring(1, s.length() - 1).trim();
        }
        return s;
    }

    private static boolean outerParenthesesWrapWhole(String s) {
        int depth = 0;
        boolean inQuote = false;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (inQuote) {
                if (c == '\'') {
                    if (i + 1 < s.length() && s.charAt(i + 1) == '\'') {
                        i++;
                    } else {
                        inQuote = false;
                    }
                }
                continue;
            }
            if (c == '\'') {
                inQuote = true;
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
                if (depth == 0) {
                    return i == s.length() - 1;
                }
                if (depth < 0) {
                    return false;
                }
            }
        }
        return false;
    }

    /**
     * Turns a sole SQL Server Unicode string literal ({@code N'abc'}) into an ordinary
     * string literal. An expression containing several tokens is left untouched so the
     * normal renderer can drop it instead of emitting malformed SQL.
     */
    private static String unwrapUnicodeStringLiteral(String value) {
        if (value.length() < 3 || (value.charAt(0) != 'N' && value.charAt(0) != 'n')
                || value.charAt(1) != '\'') {
            return value;
        }
        for (int i = 2; i < value.length(); i++) {
            if (value.charAt(i) != '\'') {
                continue;
            }
            if (i + 1 == value.length()) {
                return value.substring(1);
            }
            if (value.charAt(i + 1) == '\'') {
                i++;
                continue;
            }
            return value;
        }
        return value;
    }

    @Override
    public String renderDefaultValue(ColumnMeta column) {
        String def = column.getDefaultValue();
        if (def == null) {
            return null;
        }
        String trimmed = def.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        // Auto-increment columns carry a sequence default that must not be copied.
        if (column.isAutoIncrement()) {
            return null;
        }
        // SQL Server stores default definitions with redundant outer parentheses
        // ("((0))", "(getdate())", "('x')") and Unicode string literals as "N'x'".
        // Normalising these before classifying lets a default copied from SQL Server survive
        // on the target instead of being treated as a product-specific expression and lost.
        trimmed = unwrapOuterParentheses(trimmed);
        if (trimmed.isEmpty()) {
            return null;
        }
        trimmed = unwrapUnicodeStringLiteral(trimmed);
        String upper = trimmed.toUpperCase(Locale.ROOT);
        // A sequence-backed default (PostgreSQL's nextval(...), including a TEXT column whose
        // auto-increment flag was cleared as a driver artifact) names a sequence on the SOURCE
        // server. Copying it would make CREATE TABLE fail on the target.
        if (SEQ_DEFAULT.matcher(upper).matches()) {
            log.debug("Dropping non-portable sequence default for column {}: {}",
                    column.getName(), trimmed);
            return null;
        }
        if (upper.equals("NULL")) {
            return "NULL";
        }
        // Already a literal or a function call the target is likely to understand.
        if (trimmed.startsWith("'") || trimmed.startsWith("\"")) {
            String quoted = normalizeQuotedDefault(trimmed);
            if (quoted == null) {
                log.debug("Skipping unsupported quoted default expression for column {}: {}",
                        column.getName(), trimmed);
                return null;
            }
            // T3: a MySQL zero date is not a date on any other product (and PostgreSQL/Oracle/
            // SQL Server reject it), so drop the default on temporal columns for non-MySQL
            // targets. On a VARCHAR column the same text is just an ordinary string literal.
            if (family() != DatabaseType.DialectFamily.MYSQL
                    && isTemporalType(column.getJdbcType())
                    && ZERO_DATE_LITERAL.matcher(quoted).matches()) {
                log.debug("Dropping non-portable MySQL zero-date default for column {}",
                        column.getName());
                return null;
            }
            return quoted;
        }
        if (isCurrentTimestampDefault(upper)) {
            return currentTimestampFunction();
        }
        if (isNumeric(trimmed)) {
            return trimmed;
        }
        if (upper.equals("TRUE") || upper.equals("FALSE")) {
            return renderBooleanDefault(upper.equals("TRUE"));
        }
        // A product-specific expression: skip rather than emit something the target rejects.
        // Losing a default is recoverable; a failed CREATE TABLE blocks the whole table.
        log.debug("Skipping non-portable default for column {}: {}", column.getName(), trimmed);
        return null;
    }

    /** MySQL zero date, optionally with an all-zero time portion (and fractional zeros). */
    private static final java.util.regex.Pattern ZERO_DATE_LITERAL =
            java.util.regex.Pattern.compile(
                    "'0000-00-00(?: 00:00:00(?:\\.0+)?)?'");

    private static boolean isTemporalType(int jdbcType) {
        return jdbcType == Types.DATE || jdbcType == Types.TIME
                || jdbcType == Types.TIMESTAMP
                || jdbcType == Types.TIME_WITH_TIMEZONE
                || jdbcType == Types.TIMESTAMP_WITH_TIMEZONE;
    }

    /**
     * Converts a double-quoted default (PostgreSQL style) into single quotes, or returns
     * null when the value is not a single string literal (e.g. SQL Server
     * {@code ('a' + 'b')} after outer parentheses are stripped). Returning null lets the
     * caller drop the expression instead of emitting malformed DEFAULT SQL.
     */
    protected String normalizeQuotedDefault(String value) {
        String v = value;
        if (v.startsWith("'")) {
            int close = closingSingleQuoteEnd(v);
            if (close < 0) {
                return null;
            }
            // PostgreSQL appends a cast, e.g. 'active'::character varying. For a quoted
            // literal only a cast that follows its closing quote may be stripped: the
            // literal itself can contain "::", and cutting at the first occurrence leaves an
            // unterminated string. Any other trailing token is an expression, not a literal.
            if (v.startsWith("::", close)) {
                String cast = v.substring(close + 2).trim();
                // Reject a cast followed by an operator expression ('a'::text || 'b').
                if (cast.isEmpty() || cast.matches(".*[|&+*/<>=!;].*")) {
                    return null;
                }
                return v.substring(0, close);
            }
            return close == v.length() ? v : null;
        }
        if (v.startsWith("\"")) {
            int close = closingDoubleQuoteEnd(v);
            if (close != v.length()) {
                return null;
            }
            return "'" + v.substring(1, v.length() - 1).replace("'", "''") + "'";
        }
        return null;
    }

    /** Index just past a single-quoted literal, handling doubled quotes; -1 if unclosed. */
    private static int closingSingleQuoteEnd(String value) {
        for (int i = 1; i < value.length(); i++) {
            if (value.charAt(i) != '\'') {
                continue;
            }
            if (i + 1 < value.length() && value.charAt(i + 1) == '\'') {
                i++;
                continue;
            }
            return i + 1;
        }
        return -1;
    }

    /** Index just past a double-quoted token, handling doubled quotes; -1 if unclosed. */
    private static int closingDoubleQuoteEnd(String value) {
        for (int i = 1; i < value.length(); i++) {
            if (value.charAt(i) != '"') {
                continue;
            }
            if (i + 1 < value.length() && value.charAt(i + 1) == '"') {
                i++;
                continue;
            }
            return i + 1;
        }
        return -1;
    }

    /**
     * Matches a whole current-time function default, not an expression that merely starts
     * with one (e.g. Oracle {@code SYSDATE+1} or SQL Server {@code GETDATE()+1}). Dropping an
     * arithmetic expression default is recoverable; rewriting it to plain NOW()/GETDATE()
     * would silently change every defaulted value.
     */
    private static final java.util.regex.Pattern CURRENT_TIME_DEFAULT =
            java.util.regex.Pattern.compile(
                    "(?:CURRENT_TIMESTAMP|CURRENT\\s+TIMESTAMP|LOCALTIMESTAMP)"
                    + "(?:\\s*\\(\\s*\\d*\\s*\\))?"
                    + "|NOW\\s*\\(\\s*\\d*\\s*\\)"
                    + "|GETDATE\\s*\\(\\s*\\)"
                    + "|SYSDATE(?:\\s*\\(\\s*\\))?"
                    + "|SYSTIMESTAMP(?:\\s*\\(\\s*\\d*\\s*\\))?"
                    + "|SYSDATETIME\\s*\\(\\s*\\)"
                    + "|SYSDATETIMEOFFSET\\s*\\(\\s*\\)");

    protected boolean isCurrentTimestampDefault(String upper) {
        return upper != null && CURRENT_TIME_DEFAULT.matcher(upper.trim()).matches();
    }

    protected String currentTimestampFunction() {
        return "CURRENT_TIMESTAMP";
    }

    protected String renderBooleanDefault(boolean value) {
        return value ? "1" : "0";
    }

    protected boolean isNumeric(String s) {
        // Double.parseDouble also accepts NaN, Infinity and hex doubles (0x1p4); none of
        // them are legal DEFAULT literals on any target, so reject them up front.
        String trimmed = s.trim();
        if (!trimmed.matches("[+-]?(\\d+\\.?\\d*|\\.\\d+)([eE][+-]?\\d+)?")) {
            return false;
        }
        try {
            return Double.isFinite(Double.parseDouble(trimmed));
        } catch (NumberFormatException e) {
            return false;
        }
    }

    @Override
    public String getAddColumnSql(String schema, String table, ColumnMeta column,
                                  DatabaseType sourceType) {
        return "ALTER TABLE " + qualify(schema, table) + " ADD COLUMN "
                + columnDefinition(column, sourceType);
    }

    @Override
    public String getDropColumnSql(String schema, String table, String columnName) {
        return "ALTER TABLE " + qualify(schema, table) + " DROP COLUMN " + quoteIdentifier(columnName);
    }

    @Override
    public String getCreateIndexSql(IndexMeta index, String schema, String table) {
        String cols = index.getColumns().stream()
                .map(this::quoteIdentifier)
                .collect(Collectors.joining(", "));
        return "CREATE " + (index.isUnique() ? "UNIQUE " : "") + "INDEX "
                + quoteIdentifier(indexNameFor(index, table)) + " ON "
                + qualify(schema, table) + indexMethodClause(index)
                + " (" + cols + ")" + indexIncludeClause(index)
                + indexNullsDistinctClause(index);
    }

    /** Optional PostgreSQL-style {@code USING method} clause; empty elsewhere. */
    protected String indexMethodClause(IndexMeta index) {
        return "";
    }

    /** Optional PostgreSQL-style {@code INCLUDE (...)} clause; empty elsewhere. */
    protected String indexIncludeClause(IndexMeta index) {
        return "";
    }

    /** Optional {@code NULLS NOT DISTINCT} suffix for unique indexes; empty elsewhere. */
    protected String indexNullsDistinctClause(IndexMeta index) {
        return "";
    }

    /**
     * Index names are schema-scoped in some products and table-scoped in others. Prefixing
     * with the table keeps names unique when the target scopes them per schema.
     */
    protected String indexNameFor(IndexMeta index, String table) {
        String name = index.getName();
        if (!indexNamesAreGlobal()) {
            return truncateIdentifier(name);
        }
        if (name.toLowerCase(java.util.Locale.ROOT)
                .contains(table.toLowerCase(java.util.Locale.ROOT))) {
            return truncateIdentifier(name);
        }
        return truncateIdentifier(table + "_" + name);
    }

    /** True when index names must be unique across the schema, not just the table. */
    protected boolean indexNamesAreGlobal() {
        return false;
    }

    protected String truncateIdentifier(String name) {
        return truncateIdentifier(name, maxIdentifierLength(), 0);
    }

    /**
     * Shortens a generated name to a character budget and, when the product counts bytes, to a
     * UTF-8 byte budget too (0 = no byte budget).
     *
     * <p>Both budgets are needed because they are different limits: Oracle's pre-12.2 cap is 30
     * <em>bytes</em>, so a 15-character CJK name measured only in characters went through at 35
     * bytes and every CREATE behind it failed with ORA-00972.
     *
     * <p>The suffix is a hash of the whole name, so two names sharing a prefix stay distinct.
     */
    protected String truncateIdentifier(String name, int maxChars, int maxBytes) {
        if (name == null) {
            return null;
        }
        if ((maxChars <= 0 || name.codePointCount(0, name.length()) <= maxChars)
                && (maxBytes <= 0 || utf8Length(name) <= maxBytes)) {
            return name;
        }
        String hash = Integer.toHexString(name.hashCode());
        int suffix = hash.length() + 1; // "_" + hash
        int charsLeft = maxChars > 0 ? maxChars - suffix : Integer.MAX_VALUE;
        int bytesLeft = maxBytes > 0 ? maxBytes - suffix : Integer.MAX_VALUE;
        if (charsLeft <= 0 || bytesLeft <= 0) {
            // A budget below the suffix length cannot be met with a hash; leave the name alone
            // rather than emit a bare, collision-prone suffix nobody can map back.
            return name;
        }
        StringBuilder kept = new StringBuilder();
        int chars = 0;
        int bytes = 0;
        for (int i = 0; i < name.length(); ) {
            int cp = name.codePointAt(i);
            int width = utf8Width(cp);
            if (chars + 1 > charsLeft || bytes + width > bytesLeft) {
                break;
            }
            kept.appendCodePoint(cp);
            chars++;
            bytes += width;
            i += Character.charCount(cp);
        }
        return kept + "_" + hash;
    }

    private static int utf8Length(String name) {
        return name.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
    }

    /** UTF-8 length of one code point. */
    private static int utf8Width(int cp) {
        if (cp < 0x80) {
            return 1;
        }
        if (cp < 0x800) {
            return 2;
        }
        return cp < 0x10000 ? 3 : 4;
    }

    protected int maxIdentifierLength() {
        return 63;
    }

    @Override
    public String getDropIndexSql(IndexMeta index, String schema, String table) {
        return "DROP INDEX " + quoteIdentifier(indexNameFor(index, table));
    }

    @Override
    public String getDropTableSql(String schema, String table) {
        return "DROP TABLE " + qualify(schema, table);
    }

    @Override
    public String getDropViewSql(String schema, String view) {
        return "DROP VIEW " + qualify(schema, view);
    }

    @Override
    public String getDropProcedureSql(String schema, String procedure, boolean isFunction) {
        return "DROP " + (isFunction ? "FUNCTION " : "PROCEDURE ") + qualify(schema, procedure);
    }

    @Override
    public String getDeleteByPkSql(String schema, String table, List<String> pkColumns) {
        if (pkColumns == null || pkColumns.isEmpty()) {
            throw new IllegalArgumentException("delete.requires.pk");
        }
        String where = pkColumns.stream()
                .map(c -> quoteIdentifier(c) + " = ?")
                .collect(Collectors.joining(" AND "));
        return "DELETE FROM " + qualify(schema, table) + " WHERE " + where;
    }

    @Override
    public String getTruncateSql(String schema, String table) {
        return "TRUNCATE TABLE " + qualify(schema, table);
    }

    @Override
    public String getPaginationSql(String baseSql, long offset, int limit) {
        // SQL:2008 form, supported by most modern products.
        return baseSql + " OFFSET " + offset + " ROWS FETCH NEXT " + limit + " ROWS ONLY";
    }

    @Override
    public String getDisableConstraintsSql() {
        return null;
    }

    @Override
    public String getEnableConstraintsSql() {
        return null;
    }

    @Override
    public boolean supportsAlterColumnType() {
        return true;
    }

    /** Default bind order: one value per column, in the order given. */
    @Override
    public List<String> upsertBindOrder(List<String> columns, List<String> pkColumns) {
        return new ArrayList<>(columns);
    }

    /** Non-key columns, i.e. the ones an upsert should overwrite. */
    protected List<String> nonKeyColumns(List<String> columns, List<String> pkColumns) {
        // Locale.ROOT: in Turkish "id".toUpperCase() is "İD", which stops matching "ID".
        List<String> pkUpper = pkColumns.stream()
                .map(c -> c.toUpperCase(java.util.Locale.ROOT))
                .collect(Collectors.toList());
        return columns.stream()
                .filter(c -> !pkUpper.contains(c.toUpperCase(java.util.Locale.ROOT)))
                .collect(Collectors.toList());
    }

    protected String placeholders(int count) {
        return String.join(", ", java.util.Collections.nCopies(count, "?"));
    }

    /**
     * One placeholder per column, decorated per the target column's JDBC type where a
     * dialect needs it ({@link #placeholderFor(Integer)}). A null/empty type map yields
     * plain question marks.
     */
    protected String typedPlaceholders(List<String> columns,
                                       java.util.Map<String, Integer> columnJdbcTypes) {
        if (columnJdbcTypes == null || columnJdbcTypes.isEmpty()) {
            return placeholders(columns.size());
        }
        return columns.stream()
                .map(c -> placeholderFor(columnJdbcTypes.get(c)))
                .collect(Collectors.joining(", "));
    }

    /**
     * Placeholder for a bind that lands in a column of this JDBC type. Plain {@code ?}
     * for every type by default; PostgreSQL-family dialects cast TIME binds (the sync
     * sends MySQL TIME values as strings because that domain can exceed 24h).
     */
    protected String placeholderFor(Integer jdbcType) {
        return "?";
    }

    /**
     * A comparison bound needs the same decoration as an assignment bind: the driver decides
     * the parameter type from the placeholder alone, and a string TIME cursor compared
     * against a PostgreSQL {@code time} column would otherwise fail on every cycle.
     */
    @Override
    public String comparisonPlaceholder(Integer jdbcType) {
        return placeholderFor(jdbcType);
    }

    protected String quotedList(List<String> names) {
        return names.stream().map(this::quoteIdentifier).collect(Collectors.joining(", "));
    }

    @Override
    public String getUpdateByPkSql(String schema, String table, List<String> columns,
                                   List<String> pkColumns, boolean guardUnchanged) {
        // Without a key there is no row to address: "UPDATE t SET c = ? WHERE " is not a
        // statement. The caller falls back to a plain INSERT, which is what a keyless
        // update-then-insert emulation means anyway.
        if (pkColumns.isEmpty()) {
            return null;
        }
        List<String> updatable = nonKeyColumns(columns, pkColumns);
        if (updatable.isEmpty()) {
            return null;
        }
        String sets = updatable.stream()
                .map(c -> quoteIdentifier(c) + " = ?")
                .collect(Collectors.joining(", "));
        String where = pkColumns.stream()
                .map(c -> quoteIdentifier(c) + " = ?")
                .collect(Collectors.joining(" AND "));
        if (guardUnchanged) {
            // NULL-safe: a value appearing or disappearing counts as a difference.
            String guard = updatable.stream()
                    .map(c -> {
                        String ref = quoteIdentifier(c);
                        return "(" + ref + " <> ? OR (" + ref + " IS NULL AND ? IS NOT NULL)"
                                + " OR (" + ref + " IS NOT NULL AND ? IS NULL))";
                    })
                    .collect(Collectors.joining(" OR "));
            where = where + " AND (" + guard + ")";
        }
        return "UPDATE " + qualify(schema, table) + " SET " + sets + " WHERE " + where;
    }

    @Override
    public String getSelectByPkSql(String schema, String table, List<String> pkColumns) {
        String where = pkColumns.stream()
                .map(c -> quoteIdentifier(c) + " = ?")
                .collect(Collectors.joining(" AND "));
        return "SELECT 1 FROM " + qualify(schema, table) + " WHERE " + where;
    }
}
