package com.qqmu.jync.service.etl;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Type families, precheck compatibility and the small set of lossless conversions ETL applies
 * when the source result type differs from an existing target column.
 *
 * <p>There is deliberately no general implicit conversion: arbitrary text is never parsed as a
 * date/number/boolean and values are never silently narrowed. Only plain exact decimals,
 * standard ISO date/time text and 0/1 booleans are converted; anything else is left for the
 * target database to accept or reject, and the precheck warns about the mismatch.
 */
final class EtlColumnTypes {

    enum Kind {
        TEXT, NUMBER, TEMPORAL, BINARY, BOOLEAN, OTHER
    }

    enum Temporal {
        DATE, TIME, TIMESTAMP, TIME_WITH_ZONE, TIMESTAMP_WITH_ZONE
    }

    private static final Pattern PARENS = Pattern.compile("\\([^)]*\\)");
    private static final Pattern NON_ALNUM = Pattern.compile("[^A-Z0-9]+");
    private static final Pattern DECIMAL =
            Pattern.compile("[+-]?(?:\\d+(?:\\.\\d*)?|\\.\\d+)(?:[eE][+-]?\\d+)?");
    private static final Pattern DATE = Pattern.compile("\\d{4}-\\d{2}-\\d{2}");
    private static final Pattern TIME =
            Pattern.compile("\\d{2}:\\d{2}(?::\\d{2}(?:\\.\\d{1,9})?)?");
    private static final Pattern TIMESTAMP = Pattern.compile(
            "\\d{4}-\\d{2}-\\d{2}[ T]\\d{2}:\\d{2}(?::\\d{2}(?:\\.\\d{1,9})?)?");

    private EtlColumnTypes() {
    }

    static Kind kind(int jdbcType, String typeName) {
        // Array/structured values can carry names such as "_varchar"; they are not scalar
        // text columns whatever the type name looks like.
        if (jdbcType == Types.ARRAY || jdbcType == Types.STRUCT
                || jdbcType == Types.JAVA_OBJECT || jdbcType == Types.DISTINCT
                || jdbcType == Types.REF || jdbcType == Types.DATALINK
                || jdbcType == Types.ROWID) {
            return Kind.OTHER;
        }
        Kind named = kindByName(typeName);
        if (named != null) {
            return named;
        }
        return kindByJdbc(jdbcType);
    }

    private static Kind kindByJdbc(int jdbcType) {
        return switch (jdbcType) {
            case Types.CHAR, Types.VARCHAR, Types.LONGVARCHAR, Types.NCHAR,
                    Types.NVARCHAR, Types.LONGNVARCHAR, Types.CLOB, Types.NCLOB ->
                    Kind.TEXT;
            case Types.BIT, Types.BOOLEAN -> Kind.BOOLEAN;
            case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT,
                    Types.FLOAT, Types.REAL, Types.DOUBLE, Types.NUMERIC,
                    Types.DECIMAL -> Kind.NUMBER;
            case Types.DATE, Types.TIME, Types.TIME_WITH_TIMEZONE,
                    Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE -> Kind.TEMPORAL;
            case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY, Types.BLOB ->
                    Kind.BINARY;
            default -> Kind.OTHER;
        };
    }

    private static Kind kindByName(String typeName) {
        String base = baseName(typeName);
        if (base.isEmpty()) {
            return null;
        }
        if (base.equals("BINARY FLOAT") || base.equals("BINARY DOUBLE")
                || base.equals("BINARY DOUBLE PRECISION")) {
            return Kind.NUMBER;
        }
        // Bit strings wider than one bit (and varying bit strings) are not Booleans: treating
        // BIT(4) as a boolean let values like 5 collapse to TRUE or be re-rendered as 0001.
        // Keep them out of the implicit-conversion path; the database handles them.
        if (base.equals("BIT VARYING") || base.startsWith("VARBIT")
                || fixedBitWidth(typeName) > 1) {
            return Kind.OTHER;
        }
        String[] tokens = base.split(" ");
        for (String token : tokens) {
            if (token.equals("JSON") || token.equals("JSONB") || token.equals("UUID")
                    || token.equals("UNIQUEIDENTIFIER") || token.startsWith("XML")
                    || token.startsWith("GEO") || token.equals("VARIANT")
                    || token.equals("VECTOR")) {
                return Kind.OTHER;
            }
        }
        for (String token : tokens) {
            if (token.startsWith("DATE") || token.startsWith("TIME")
                    || token.equals("SMALLDATETIME") || token.equals("SECONDDATE")
                    || token.startsWith("INTERVAL")) {
                return Kind.TEMPORAL;
            }
        }
        for (String token : tokens) {
            if (token.startsWith("BOOL") || token.equals("BIT")) {
                return Kind.BOOLEAN;
            }
        }
        for (String token : tokens) {
            if (token.equals("INT") || token.equals("INTEGER") || token.startsWith("INT2")
                    || token.startsWith("INT4") || token.startsWith("INT8")
                    || token.startsWith("UINT") || token.equals("BIGINT")
                    || token.equals("SMALLINT") || token.equals("TINYINT")
                    || token.equals("MEDIUMINT") || token.startsWith("NUMBER")
                    || token.startsWith("NUMERIC") || token.startsWith("DECIMAL")
                    || token.equals("DEC") || token.startsWith("FLOAT")
                    || token.equals("DOUBLE") || token.equals("REAL")
                    || token.startsWith("MONEY") || token.equals("SMALLMONEY")
                    || token.equals("SERIAL") || token.equals("BIGSERIAL")
                    || token.equals("SMALLSERIAL") || token.startsWith("DECFLOAT")
                    || token.equals("YEAR")) {
                return Kind.NUMBER;
            }
        }
        for (String token : tokens) {
            if (token.equals("BINARY") || token.startsWith("VARBINARY")
                    || token.endsWith("BLOB") || token.equals("BYTEA")
                    || token.equals("RAW") || token.equals("IMAGE")) {
                return Kind.BINARY;
            }
        }
        for (String token : tokens) {
            if (token.startsWith("CHAR") || token.startsWith("VARCHAR")
                    || token.startsWith("NVARCHAR") || token.startsWith("NCHAR")
                    || token.startsWith("CLOB") || token.endsWith("TEXT")
                    || token.equals("STRING") || token.equals("ENUM")
                    || token.equals("SET")) {
                return Kind.TEXT;
            }
        }
        return null;
    }

    private static String baseName(String typeName) {
        if (typeName == null) {
            return "";
        }
        String upper = typeName.trim().toUpperCase(Locale.ROOT);
        if (upper.isEmpty()) {
            return "";
        }
        upper = PARENS.matcher(upper).replaceAll(" ");
        return NON_ALNUM.matcher(upper).replaceAll(" ").trim();
    }

    static boolean compatible(EtlSourceColumn source, EtlTargetColumn target) {
        return compatible(source.jdbcType(), source.typeName(),
                target.jdbcType(), target.typeName());
    }

    static boolean compatible(int srcJdbc, String srcType, int dstJdbc, String dstType) {
        if (srcJdbc == Types.NULL || dstJdbc == Types.NULL) {
            return true;
        }
        Kind src = kind(srcJdbc, srcType);
        Kind dst = kind(dstJdbc, dstType);
        if (src == dst) {
            if (src == Kind.OTHER) {
                String srcName = baseName(srcType);
                String dstName = baseName(dstType);
                if (!srcName.isEmpty() && !dstName.isEmpty() && !srcName.equals(dstName)
                        && !otherAlias(srcName, dstName)) {
                    return false;
                }
            }
            return true;
        }
        // Boolean <-> integer 0/1 is the one cross-family pair Jync treats as compatible.
        return (src == Kind.BOOLEAN && dst == Kind.NUMBER)
                || (src == Kind.NUMBER && dst == Kind.BOOLEAN);
    }

    /** Width from {@code BIT(n)}; 0 when absent or unparsable. */
    private static int fixedBitWidth(String typeName) {
        if (typeName == null) {
            return 0;
        }
        String upper = typeName.trim().toUpperCase(Locale.ROOT);
        if (!upper.startsWith("BIT")) {
            return 0;
        }
        int open = upper.indexOf('(');
        int close = upper.indexOf(')', open + 1);
        if (open < 0 || close < 0) {
            return 0;
        }
        try {
            return Integer.parseInt(upper.substring(open + 1, close).trim());
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    /**
     * Whether a source/target pair may use the target column's bind type and the narrow
     * conversions in {@link #convert}. Binary/OTHER sources are never converted — binding
     * their byte[] with a numeric/boolean target type would make the shared binder read
     * the bytes as BIT integers or booleans, silently changing the value instead of failing.
     */
    static boolean supportsConversion(EtlSourceColumn source, EtlTargetColumn target) {
        if (source == null || target == null
                || !convertibleTarget(target.jdbcType(), target.typeName())) {
            return false;
        }
        Kind src = kind(source.jdbcType(), source.typeName());
        Kind dst = kind(target.jdbcType(), target.typeName());
        return switch (dst) {
            case NUMBER -> src == Kind.TEXT || src == Kind.NUMBER || src == Kind.BOOLEAN;
            case TEMPORAL -> src == Kind.TEXT || src == Kind.TEMPORAL;
            case BOOLEAN -> src == Kind.BOOLEAN || src == Kind.NUMBER;
            default -> false;
        };
    }

    private static boolean otherAlias(String left, String right) {
        return (left.equals("JSON") && right.equals("JSONB"))
                || (left.equals("JSONB") && right.equals("JSON"))
                || (left.equals("UUID") && right.equals("UNIQUEIDENTIFIER"))
                || (left.equals("UNIQUEIDENTIFIER") && right.equals("UUID"));
    }

    static String label(int jdbcType, String typeName) {
        if (typeName != null && !typeName.isBlank()) {
            return typeName.trim();
        }
        return switch (jdbcType) {
            case Types.CHAR -> "CHAR";
            case Types.VARCHAR -> "VARCHAR";
            case Types.LONGVARCHAR -> "LONGVARCHAR";
            case Types.NCHAR -> "NCHAR";
            case Types.NVARCHAR -> "NVARCHAR";
            case Types.LONGNVARCHAR -> "LONGNVARCHAR";
            case Types.CLOB -> "CLOB";
            case Types.NCLOB -> "NCLOB";
            case Types.BIT -> "BIT";
            case Types.BOOLEAN -> "BOOLEAN";
            case Types.TINYINT -> "TINYINT";
            case Types.SMALLINT -> "SMALLINT";
            case Types.INTEGER -> "INTEGER";
            case Types.BIGINT -> "BIGINT";
            case Types.FLOAT -> "FLOAT";
            case Types.REAL -> "REAL";
            case Types.DOUBLE -> "DOUBLE";
            case Types.NUMERIC -> "NUMERIC";
            case Types.DECIMAL -> "DECIMAL";
            case Types.DATE -> "DATE";
            case Types.TIME -> "TIME";
            case Types.TIME_WITH_TIMEZONE -> "TIME WITH TIME ZONE";
            case Types.TIMESTAMP -> "TIMESTAMP";
            case Types.TIMESTAMP_WITH_TIMEZONE -> "TIMESTAMP WITH TIME ZONE";
            case Types.BINARY -> "BINARY";
            case Types.VARBINARY -> "VARBINARY";
            case Types.LONGVARBINARY -> "LONGVARBINARY";
            case Types.BLOB -> "BLOB";
            case Types.NULL -> "NULL";
            default -> "JDBC(" + jdbcType + ")";
        };
    }

    static boolean convertibleTarget(int jdbcType, String typeName) {
        Kind kind = kind(jdbcType, typeName);
        return kind == Kind.NUMBER || kind == Kind.TEMPORAL || kind == Kind.BOOLEAN;
    }

    /**
     * Applies only the safe conversions: exact decimal text to a number target, ISO text to a
     * temporal target, Boolean to 0/1 for a number target, and 0/1 to Boolean for a Boolean
     * target. Anything else is returned untouched so the target decides (and can report its
     * own error).
     */
    static Object convert(Object value, Kind targetKind, int targetJdbcType,
                          String targetTypeName) {
        return convert(value, targetKind,
                targetKind == Kind.TEMPORAL
                        ? temporalShape(targetJdbcType, targetTypeName) : null);
    }

    /**
     * Hot-path overload with the temporal shape precomputed once per target column, so a
     * date/time conversion does not re-normalize the target type name for every cell.
     */
    static Object convert(Object value, Kind targetKind, Temporal temporal) {
        if (value == null) {
            return null;
        }
        return switch (targetKind) {
            case NUMBER -> convertNumber(value);
            case TEMPORAL -> convertTemporal(value, temporal);
            case BOOLEAN -> convertBoolean(value);
            default -> value;
        };
    }

    private static Object convertNumber(Object value) {
        if (value instanceof CharSequence text) {
            BigDecimal decimal = parseDecimal(text.toString());
            return decimal == null ? value : decimal;
        }
        if (value instanceof Boolean flag) {
            return flag ? 1 : 0;
        }
        return value;
    }

    private static Object convertTemporal(Object value, Temporal shape) {
        if (!(value instanceof CharSequence text)) {
            return value;
        }
        if (shape == null || shape == Temporal.TIME_WITH_ZONE) {
            // TIME WITH TIME ZONE text already has a driver-specific path in JdbcRowMapper;
            // replacing it with an OffsetTime would change that established bind.
            return value;
        }
        Object parsed = parseTemporal(text.toString(), shape);
        return parsed == null ? value : parsed;
    }

    private static Object convertBoolean(Object value) {
        if (value instanceof Number number) {
            Boolean flag = zeroOrOne(number);
            return flag == null ? value : flag;
        }
        return value;
    }

    private static BigDecimal parseDecimal(String text) {
        String trimmed = text.trim();
        if (!DECIMAL.matcher(trimmed).matches()) {
            return null;
        }
        try {
            return new BigDecimal(trimmed);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static Temporal temporalShape(int jdbcType, String typeName) {
        String base = baseName(typeName);
        boolean withZone = base.contains("WITH TIME ZONE")
                || base.contains("WITH LOCAL TIME ZONE")
                || base.equals("TIMESTAMPTZ") || base.equals("TIMETZ")
                || base.equals("DATETIMEOFFSET");
        if (jdbcType == Types.TIMESTAMP_WITH_TIMEZONE) {
            return Temporal.TIMESTAMP_WITH_ZONE;
        }
        if (jdbcType == Types.TIME_WITH_TIMEZONE) {
            return Temporal.TIME_WITH_ZONE;
        }
        if (base.startsWith("TIMESTAMP") || base.startsWith("DATETIME")
                || base.equals("SMALLDATETIME") || base.equals("SECONDDATE")
                || base.equals("TIMESTAMPTZ") || base.equals("DATETIMEOFFSET")) {
            return withZone ? Temporal.TIMESTAMP_WITH_ZONE : Temporal.TIMESTAMP;
        }
        if (base.startsWith("TIME") || base.equals("TIMETZ")) {
            return withZone ? Temporal.TIME_WITH_ZONE : Temporal.TIME;
        }
        if (jdbcType == Types.TIMESTAMP) {
            return withZone ? Temporal.TIMESTAMP_WITH_ZONE : Temporal.TIMESTAMP;
        }
        if (jdbcType == Types.TIME) {
            return Temporal.TIME;
        }
        if (base.equals("DATE") || jdbcType == Types.DATE) {
            return Temporal.DATE;
        }
        return null;
    }

    private static Object parseTemporal(String text, Temporal shape) {
        String trimmed = text.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        try {
            return switch (shape) {
                case DATE -> {
                    if (!DATE.matcher(trimmed).matches()) {
                        yield null;
                    }
                    yield LocalDate.parse(trimmed);
                }
                case TIME -> {
                    if (!TIME.matcher(trimmed).matches()) {
                        yield null;
                    }
                    yield LocalTime.parse(trimmed);
                }
                case TIMESTAMP -> {
                    if (!TIMESTAMP.matcher(trimmed).matches()) {
                        yield null;
                    }
                    yield LocalDateTime.parse(trimmed.replace(' ', 'T'),
                            DateTimeFormatter.ISO_LOCAL_DATE_TIME);
                }
                case TIMESTAMP_WITH_ZONE -> {
                    String normalized = trimmed.length() > 10 && trimmed.charAt(10) == ' '
                            ? trimmed.substring(0, 10) + 'T' + trimmed.substring(11)
                            : trimmed;
                    yield OffsetDateTime.parse(normalized,
                            DateTimeFormatter.ISO_OFFSET_DATE_TIME);
                }
                // convertTemporal() rejects TIME_WITH_ZONE before calling here; keep the
                // enum switch exhaustive without a dead branch.
                default -> null;
            };
        } catch (DateTimeParseException | ArithmeticException e) {
            return null;
        }
    }

    private static Boolean zeroOrOne(Number number) {
        if (number instanceof Double d && (d.isNaN() || d.isInfinite())) {
            return null;
        }
        if (number instanceof Float f && (f.isNaN() || f.isInfinite())) {
            return null;
        }
        try {
            BigDecimal decimal = new BigDecimal(number.toString());
            if (decimal.compareTo(BigDecimal.ZERO) == 0) {
                return Boolean.FALSE;
            }
            if (decimal.compareTo(BigDecimal.ONE) == 0) {
                return Boolean.TRUE;
            }
            return null;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * A localizable diagnostic reason: message key plus up to two optional arguments. Used
     * only to make an already-failed target write point at a column; it never rejects a value
     * before the database sees it.
     */
    record Problem(String key, String arg, String arg2) {
        Problem(String key, String arg) {
            this(key, arg, null);
        }
    }

    static Problem problem(Object value, EtlTargetColumn target) {
        if (value == null || target == null) {
            return null;
        }
        Kind kind = kind(target.jdbcType(), target.typeName());
        return switch (kind) {
            case NUMBER -> numberProblem(value, target);
            case TEMPORAL -> temporalProblem(value, target);
            case BOOLEAN -> booleanProblem(value);
            case TEXT -> textProblem(value, target);
            case BINARY -> binaryProblem(value, target);
            default -> null;
        };
    }

    private static Problem numberProblem(Object value, EtlTargetColumn target) {
        BigDecimal decimal;
        if (value instanceof CharSequence text) {
            decimal = parseDecimal(text.toString());
            if (decimal == null) {
                return new Problem("etl.diag.notNumber", null);
            }
        } else if (value instanceof Boolean) {
            return null;
        } else if (value instanceof Number number) {
            if (number instanceof Double d && (d.isNaN() || d.isInfinite())) {
                return new Problem("etl.diag.notFinite", null);
            }
            if (number instanceof Float f && (f.isNaN() || f.isInfinite())) {
                return new Problem("etl.diag.notFinite", null);
            }
            try {
                decimal = new BigDecimal(number.toString());
            } catch (NumberFormatException e) {
                return null;
            }
        } else {
            return new Problem("etl.diag.notNumericValue", null);
        }
        if (target.precision() > 0) {
            BigDecimal significant = decimal.stripTrailingZeros();
            int integerDigits = significant.precision() - significant.scale();
            int maxIntegerDigits = target.precision() - target.scale();
            if (maxIntegerDigits >= 0 && integerDigits > maxIntegerDigits) {
                return new Problem("etl.diag.integerDigits",
                        String.valueOf(target.precision()), String.valueOf(target.scale()));
            }
            if (target.scale() >= 0 && significant.scale() > target.scale()) {
                return new Problem("etl.diag.scale", String.valueOf(target.scale()));
            }
        }
        return integerRangeProblem(decimal, target);
    }

    private static Problem integerRangeProblem(BigDecimal decimal, EtlTargetColumn target) {
        BigDecimal normalized = decimal.stripTrailingZeros();
        if (normalized.scale() > 0) {
            return null;
        }
        String base = baseName(target.typeName());
        boolean unsigned = base.contains("UNSIGNED");
        BigInteger min;
        BigInteger max;
        switch (target.jdbcType()) {
            case Types.TINYINT -> {
                min = BigInteger.valueOf(unsigned ? 0 : Byte.MIN_VALUE);
                max = BigInteger.valueOf(unsigned ? 255 : Byte.MAX_VALUE);
            }
            case Types.SMALLINT -> {
                min = BigInteger.valueOf(unsigned ? 0 : Short.MIN_VALUE);
                max = BigInteger.valueOf(unsigned ? 65535 : Short.MAX_VALUE);
            }
            case Types.INTEGER -> {
                if (unsigned) {
                    min = BigInteger.ZERO;
                    max = BigInteger.valueOf(4294967295L);
                } else {
                    min = BigInteger.valueOf(Integer.MIN_VALUE);
                    max = BigInteger.valueOf(Integer.MAX_VALUE);
                }
            }
            case Types.BIGINT -> {
                if (unsigned) {
                    min = BigInteger.ZERO;
                    max = new BigInteger("18446744073709551615");
                } else {
                    min = BigInteger.valueOf(Long.MIN_VALUE);
                    max = BigInteger.valueOf(Long.MAX_VALUE);
                }
            }
            default -> {
                return null;
            }
        }
        BigInteger integer = normalized.toBigIntegerExact();
        if (integer.compareTo(min) < 0 || integer.compareTo(max) > 0) {
            return new Problem("etl.diag.integerRange",
                    label(target.jdbcType(), target.typeName()));
        }
        return null;
    }

    private static Problem temporalProblem(Object value, EtlTargetColumn target) {
        Temporal shape = temporalShape(target.jdbcType(), target.typeName());
        if (value instanceof CharSequence text) {
            if (shape == null || shape == Temporal.TIME_WITH_ZONE) {
                return null;
            }
            return parseTemporal(text.toString(), shape) == null
                    ? new Problem("etl.diag.dateFormat", null) : null;
        }
        if (value instanceof java.util.Date
                || value instanceof java.time.temporal.Temporal) {
            return null;
        }
        return new Problem("etl.diag.notTemporalValue", null);
    }

    private static Problem booleanProblem(Object value) {
        if (value instanceof Boolean) {
            return null;
        }
        if (value instanceof Number number) {
            return zeroOrOne(number) == null
                    ? new Problem("etl.diag.booleanOnly01", null) : null;
        }
        if (value instanceof CharSequence text) {
            String normalized = text.toString().trim().toLowerCase(Locale.ROOT);
            return switch (normalized) {
                case "true", "false", "0", "1", "t", "f", "yes", "no", "on", "off" ->
                        null;
                default -> new Problem("etl.diag.notBoolean", null);
            };
        }
        return null;
    }

    private static Problem textProblem(Object value, EtlTargetColumn target) {
        if (value instanceof byte[] || value instanceof java.sql.Blob) {
            return new Problem("etl.diag.binaryToText", null);
        }
        if (value instanceof CharSequence text && boundedText(target)
                && text.length() > target.precision()) {
            return new Problem("etl.diag.textTooLong", String.valueOf(target.precision()));
        }
        return null;
    }

    private static boolean boundedText(EtlTargetColumn target) {
        if (target.precision() <= 0 || target.precision() >= 1_000_000_000) {
            return false;
        }
        String base = baseName(target.typeName());
        return !base.contains("TEXT") && !base.contains("CLOB") && !base.contains("JSON")
                && !base.contains("XML");
    }

    private static Problem binaryProblem(Object value, EtlTargetColumn target) {
        if (value instanceof byte[] bytes) {
            if (target.precision() > 0 && target.precision() < 1_000_000_000
                    && bytes.length > target.precision()) {
                return new Problem("etl.diag.textTooLong",
                        String.valueOf(target.precision()));
            }
            return null;
        }
        if (value instanceof CharSequence) {
            return new Problem("etl.diag.textToBinary", null);
        }
        return null;
    }
}
