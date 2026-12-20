package com.qqmu.jync.service.cdc;

import java.io.IOException;
import java.io.Serializable;
import java.math.BigInteger;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

import com.github.shyiko.mysql.binlog.event.deserialization.json.JsonBinary;
import com.qqmu.jync.dto.meta.ColumnMeta;

import lombok.extern.slf4j.Slf4j;

/**
 * Maps physical binlog cell values (as delivered by mysql-binlog-connector-java with
 * the compatibility modes pinned in BinlogClientFactory) to the Java values
 * JdbcRowMapper.bind expects. This is the single place where wire format meets the
 * JDBC type system — task book risk R1 lives and dies here, so every branch has a
 * matrix test.
 */
@Slf4j
public final class CdcRowMapper {

    /** Zero dates arrive as Long.MIN_VALUE under INVALID_DATE_AND_TIME_AS_MIN_VALUE. */
    static final long ZERO_DATE_SENTINEL = Long.MIN_VALUE;

    /** One warning per column per five minutes; the stats counter carries the volume. */
    private static final long ZERO_DATE_LOG_INTERVAL_MS = 300_000L;
    /** Bounded: a flood of distinct column names must not grow the map without limit. */
    private static final int ZERO_DATE_LOG_MAX_KEYS = 1024;
    private static final java.util.Map<String, Long> zeroDateLoggedAt =
            new java.util.concurrent.ConcurrentHashMap<>();

    public Map<String, Object> mapRow(Serializable[] binlogRow, CdcTableBinding binding,
                                      CdcRuntimeStats stats) throws CdcUnmappableValueException {
        return mapRow(binlogRow, binding, stats, CdcLobSpiller.disabled());
    }

    /**
     * Decode facts for one column, resolved once per binding instead of once per cell: see
     * {@link CdcTableBinding#columnPlans()}.
     */
    public record ColumnPlan(ColumnMeta column, String charset, Charset resolvedCharset,
                             CdcEnumDefinition enumDefinition, boolean json, boolean charLike,
                             boolean mysqlYear, boolean mysqlDatetime, boolean mysqlUnsigned,
                             int unsignedKind) {

        String name() {
            return column == null ? null : column.getName();
        }
    }

    /**
     * Maps one row image and hands oversized values to {@code spiller}. The spiller is the
     * transaction buffer's: it owns the files until the buffer is cleared, so the mapper
     * only rewrites values in place.
     */
    public Map<String, Object> mapRow(Serializable[] binlogRow, CdcTableBinding binding,
                                      CdcRuntimeStats stats, CdcLobSpiller spiller)
            throws CdcUnmappableValueException {
        java.util.List<ColumnPlan> plans = binding.columnPlans();
        if (binlogRow.length != plans.size()) {
            throw new CdcUnmappableValueException(binding.getTable(), "row-image",
                    "binlog row has " + binlogRow.length + " cells but metadata has "
                            + plans.size() + " columns (stale binding after DDL?)");
        }
        // Shared-schema array row: a buffered transaction holds thousands of these, and
        // the dense array avoids a per-column map entry. The schema order is the binding's
        // source-column order, so fill it by position instead of hashing every column name.
        CompactRow row = binding.rowSchema().newDenseRow();
        for (int i = 0; i < binlogRow.length; i++) {
            ColumnPlan plan = plans.get(i);
            row.putDirect(i, mapValue(binlogRow[i], plan, stats));
        }
        return spiller.spill(binding, row);
    }

    /**
     * 只解码主键列。UPDATE 前镜像仅用于 PK 比较与可能的旧键删除，DELETE 仅绑 PK：
     * 全列解码（字符集/JSON/枚举渲染 + 整行 map 分配）在宽表密集流上是监听线程的成倍
     * 浪费。与 SQL Server 引擎 keysOnlyReader 同一取舍；PK 不可能是 LOB，无需 spill。
     */
    public Map<String, Object> mapKeyRow(Serializable[] binlogRow, CdcTableBinding binding,
                                         CdcRuntimeStats stats) throws CdcUnmappableValueException {
        java.util.List<ColumnPlan> plans = binding.columnPlans();
        if (binlogRow.length != plans.size()) {
            throw new CdcUnmappableValueException(binding.getTable(), "row-image",
                    "binlog row has " + binlogRow.length + " cells but metadata has "
                            + plans.size() + " columns (stale binding after DDL?)");
        }
        CompactRow row = binding.keyRowSchema().newRow();
        int[] slots = binding.keySlotByColumn();
        for (int index : binding.pkColumnIndexes()) {
            ColumnPlan plan = plans.get(index);
            Object value = mapValue(binlogRow[index], plan, stats);
            int slot = slots[index];
            if (slot >= 0) {
                row.putDirect(slot, value);
            } else {
                row.put(plan.name(), value);
            }
        }
        return row;
    }

    /**
     * Maps a partial row image (binlog_row_image=MINIMAL/NOBLOB) into only the columns the
     * bitmap carries. Present columns are marked present even when their value is SQL NULL;
     * absent columns stay absent so the partial-update applier leaves them untouched.
     */
    public Map<String, Object> mapPartialRow(Serializable[] binlogRow, java.util.BitSet included,
                                             CdcTableBinding binding, CdcRuntimeStats stats,
                                             CdcLobSpiller spiller)
            throws CdcUnmappableValueException {
        if (included == null) {
            return mapRow(binlogRow, binding, stats, spiller);
        }
        java.util.List<ColumnPlan> plans = binding.columnPlans();
        requireCompactLength(binlogRow, included, plans.size(), binding);
        CompactRow row = binding.rowSchema().newRow();
        int cell = 0;
        for (int col = included.nextSetBit(0); col >= 0; col = included.nextSetBit(col + 1)) {
            if (col >= plans.size()) {
                throw new CdcUnmappableValueException(binding.getTable(), "row-image",
                        "binlog row image bit " + col + " is outside the "
                                + plans.size() + "-column binding");
            }
            row.putDirect(col, mapValue(binlogRow[cell++], plans.get(col), stats));
        }
        return spiller.spill(binding, row);
    }

    /**
     * Maps the primary-key columns present in a partial before-image / DELETE image. The
     * bitmap is indexed by full table column position; the compact cell array contains only
     * set bits. Missing any primary-key column is unmappable: the row has no identity.
     */
    public Map<String, Object> mapKeyRow(Serializable[] binlogRow, java.util.BitSet included,
                                         CdcTableBinding binding, CdcRuntimeStats stats)
            throws CdcUnmappableValueException {
        java.util.List<ColumnPlan> plans = binding.columnPlans();
        if (included == null
                || (included.length() <= plans.size()
                        && included.cardinality() == plans.size())) {
            return mapKeyRow(binlogRow, binding, stats);
        }
        requireCompactLength(binlogRow, included, plans.size(), binding);
        CompactRow row = binding.keyRowSchema().newRow();
        boolean[] pkFlags = binding.pkColumnFlags();
        int[] slots = binding.keySlotByColumn();
        int cell = 0;
        int mappedKeys = 0;
        for (int col = included.nextSetBit(0); col >= 0; col = included.nextSetBit(col + 1)) {
            if (col >= plans.size()) {
                throw new CdcUnmappableValueException(binding.getTable(), "row-image",
                        "binlog row image bit " + col + " is outside the "
                                + plans.size() + "-column binding");
            }
            if (pkFlags[col]) {
                ColumnPlan plan = plans.get(col);
                Object value = mapValue(binlogRow[cell], plan, stats);
                int slot = slots[col];
                if (slot >= 0) {
                    row.putDirect(slot, value);
                } else {
                    row.put(plan.name(), value);
                }
                mappedKeys++;
            }
            cell++;
        }
        if (mappedKeys != binding.pkNames().size()) {
            throw new CdcUnmappableValueException(binding.getTable(), "row-image",
                    "partial row image omits primary key column(s): mapped " + mappedKeys
                            + " of " + binding.pkNames().size());
        }
        return row;
    }

    private static void requireCompactLength(Serializable[] binlogRow, java.util.BitSet included,
                                             int columns, CdcTableBinding binding)
            throws CdcUnmappableValueException {
        if (included.length() > columns) {
            throw new CdcUnmappableValueException(binding.getTable(), "row-image",
                    "binlog row image has bit " + (included.length() - 1)
                            + " beyond the " + columns + "-column binding");
        }
        if (binlogRow.length != included.cardinality()) {
            throw new CdcUnmappableValueException(binding.getTable(), "row-image",
                    "binlog partial row has " + binlogRow.length + " cells but its bitmap"
                            + " marks " + included.cardinality() + " columns");
        }
    }

    static Object mapValue(Serializable raw, ColumnPlan plan, CdcRuntimeStats stats)
            throws CdcUnmappableValueException {
        return mapValue(raw, plan.column(), plan.resolvedCharset(), stats, plan.enumDefinition(),
                plan.json(), plan.charLike(), plan.mysqlYear(), plan.mysqlDatetime(),
                plan.mysqlUnsigned(), plan.unsignedKind());
    }

    static Object mapValue(Serializable raw, ColumnMeta column, String charsetName,
                           CdcRuntimeStats stats) throws CdcUnmappableValueException {
        return mapValue(raw, column, charsetName, stats, null);
    }

    static Object mapValue(Serializable raw, ColumnMeta column, String charsetName,
                           CdcRuntimeStats stats, CdcEnumDefinition enumDefinition)
            throws CdcUnmappableValueException {
        // No pre-resolved flags on this entry point: resolve them from the type name, but
        // only when a byte[] actually arrives. The charset is resolved once per call here
        // rather than inside the per-cell worker.
        Charset charset = raw instanceof byte[] ? resolveCharset(charsetName, column) : null;
        String typeName = column.getTypeName();
        boolean unsigned = isMysqlUnsignedInteger(column);
        return mapValue(raw, column, charset, stats, enumDefinition, null, null,
                isMysqlYear(typeName), isMysqlDatetime(typeName),
                unsigned, unsigned ? unsignedKind(typeName) : 0);
    }

    private static Object mapValue(Serializable raw, ColumnMeta column, Charset charset,
                                   CdcRuntimeStats stats, CdcEnumDefinition enumDefinition,
                                   Boolean json, Boolean charLike, boolean mysqlYear,
                                   boolean mysqlDatetime, boolean mysqlUnsigned,
                                   int unsignedKind)
            throws CdcUnmappableValueException {
        if (raw == null) {
            return null;
        }
        int jdbcType = column.getJdbcType();

        // ENUM arrives as its 1-based ordinal (Integer), SET as its bitmask (Long) — the
        // label list is not in the binlog. Render the text every other read path yields;
        // a value outside the (possibly stale) label list is unmappable, never guessed.
        if (enumDefinition != null && raw instanceof Number) {
            try {
                return enumDefinition.render((Number) raw);
            } catch (IllegalArgumentException e) {
                throw new CdcUnmappableValueException(column.getName(),
                        column.getTypeName(), raw);
            }
        }

        if (raw instanceof Integer year && mysqlYear) {
            // mysql-binlog-connector stores YEAR as 1900 + the one-byte value, so a zero
            // year (0000, the only value below 1901 MySQL can hold) arrives as 1900. The
            // baseline path reads getInt = 0; carry 0 on both paths instead of letting CDC
            // rewrite the first touch of the row to a year the source never contained.
            return year == 1900 ? Integer.valueOf(0) : year;
        }

        if (raw instanceof Long && isTemporal(jdbcType)) {
            long micros = (Long) raw;
            // TIMESTAMP/TIMESTAMP_V2 encode '0000-00-00 00:00:00' as epoch 0 (the valid
            // domain starts at 00:00:01); DATE/DATETIME/TIME use the MIN_VALUE sentinel.
            boolean zeroTimestamp = micros == 0L && jdbcType == Types.TIMESTAMP
                    && !mysqlDatetime;
            if (micros == ZERO_DATE_SENTINEL || zeroTimestamp) {
                if (stats != null) {
                    stats.addZeroDateCoerced(1);
                }
                String zeroKey = column.getName() + "\u0000" + jdbcType;
                long nowMs = System.currentTimeMillis();
                Long lastLogged = zeroDateLoggedAt.get(zeroKey);
                if (lastLogged == null || nowMs - lastLogged >= ZERO_DATE_LOG_INTERVAL_MS) {
                    if (zeroDateLoggedAt.size() >= ZERO_DATE_LOG_MAX_KEYS) {
                        zeroDateLoggedAt.clear();
                    }
                    zeroDateLoggedAt.put(zeroKey, nowMs);
                    log.warn("Zero date in column '{}' coerced to NULL (counted; further "
                            + "occurrences in this column are silent for 5 minutes)",
                            column.getName());
                }
                return null;
            }
            switch (jdbcType) {
                case Types.DATE:
                    return java.sql.Date.valueOf(Instant.ofEpochMilli(micros / 1000L)
                            .atZone(java.time.ZoneOffset.UTC).toLocalDate());
                case Types.TIME:
                    // Ruling R5: java.sql.Time is a 1970-epoch wall clock — it cannot carry
                    // MySQL's TIME domain (>24h, negative, fractional) through either driver
                    // direction. Emit the server's literal text instead; bindValue sends it
                    // back as a statement literal, exactly like the baseline getString path.
                    return formatTimeLiteral(micros);
                case Types.TIMESTAMP:
                default:
                    if (mysqlDatetime) {
                        // MySQL DATETIME is a zone-less wall clock: the binlog packs its
                        // fields as if they were UTC. Emit the server's literal text, exactly
                        // like the baseline readTemporal getString path, so the binder sees
                        // the same value on every target. A Timestamp here would instead make
                        // each driver that renders zone-less temporal columns through the JVM
                        // default zone (pgjdbc, ojdbc, H2, …) shift the whole column by the
                        // zone offset — on the documented Asia/Shanghai deployment CDC would
                        // rewrite DATETIME values the full load had already written correctly.
                        return formatDateTimeLiteral(micros);
                    }
                    // MySQL TIMESTAMP is a real instant; keep the java.sql.Timestamp. floorDiv
                    // keeps the seconds base aligned with the floored (always >= 0) nanos for
                    // pre-1970 fractions; truncating division lands a second late.
                    java.sql.Timestamp ts =
                            new java.sql.Timestamp(Math.floorDiv(micros, 1_000_000L) * 1000L);
                    ts.setNanos((int) (Math.floorMod(micros, 1_000_000L) * 1000L));
                    return ts;
            }
        }

        if (raw instanceof byte[]) {
            byte[] bytes = (byte[]) raw;
            if (json != null ? json : isJsonType(column.getTypeName())) {
                // Ruling R2: in the binlog a JSON column carries MySQL's INTERNAL BINARY
                // format (type-code byte + offset tables), not text — charset-decoding it
                // produces garbage. The client library bundles the JsonBinary codec (the
                // same one its JSON_STRING compatibility mode uses), so decode to the
                // canonical text form here and keep the baseline path's String contract.
                return decodeBinaryJson(bytes, column);
            }
            if (charLike != null ? charLike : isCharLikeType(jdbcType, column.getTypeName())) {
                return new String(bytes, charset);
            }
            if (jdbcType == Types.BIT) {
                if (column.getSize() != null && column.getSize() == 1) {
                    return Boolean.valueOf(bytes.length > 0 && bytes[0] != 0);
                }
                return bytes; // wider BIT: hand the raw bits to setBytes, targets cope
            }
            if (isBinaryLike(jdbcType)) {
                return bytes;
            }
            throw new CdcUnmappableValueException(column.getName(), column.getTypeName(), "byte[" + bytes.length + "]");
        }

        if (raw instanceof java.util.BitSet) {
            // Ruling R4: BIT(n) cells arrive as java.util.BitSet (bit index i = value bit
            // 2^i) — the compat modes do not cover BIT, so the old byte[] branch never saw
            // them and every BIT row died as "unmappable" (skip+count, silent row loss).
            if (jdbcType == Types.BIT) {
                return toBigEndianBytes((java.util.BitSet) raw, column);
            }
            throw new CdcUnmappableValueException(column.getName(), column.getTypeName(), raw);
        }

        // The binlog connector returns MySQL unsigned integers as their signed two's-
        // complement value (it carries no unsigned flag in the row image). The target DDL
        // is widened for unsigned sources, but a negative primitive would be stored as-is
        // (or move a primary key to a negative value). Reinterpret by the declared width.
        if (raw instanceof Number number && mysqlUnsigned) {
            return unsignedIntegerValue(number, unsignedKind);
        }

        if (raw instanceof Integer || raw instanceof Long || raw instanceof java.math.BigDecimal
                || raw instanceof Double || raw instanceof Float || raw instanceof Boolean
                || raw instanceof Short || raw instanceof Byte || raw instanceof BigInteger) {
            return raw;
        }

        throw new CdcUnmappableValueException(column.getName(), column.getTypeName(), raw);
    }

    static boolean isMysqlUnsignedInteger(ColumnMeta column) {
        String name = column.getTypeName();
        if (name == null
                || !name.toUpperCase(java.util.Locale.ROOT).contains("UNSIGNED")) {
            return false;
        }
        switch (column.getJdbcType()) {
            case Types.TINYINT:
            case Types.SMALLINT:
            case Types.INTEGER:
            case Types.BIGINT:
                return true;
            default:
                return false;
        }
    }

    /** Reinterprets the connector's signed two's-complement primitive as unsigned. */
    static Object unsignedIntegerValue(Number number, String typeName) {
        return unsignedIntegerValue(number, unsignedKind(typeName));
    }

    /** Unsigned width code resolved once per column plan: 0 unknown/not unsigned. */
    static int unsignedKind(String typeName) {
        String name = typeName == null
                ? "" : typeName.trim().toUpperCase(java.util.Locale.ROOT);
        // Connector/J reports TINYINT(1) as BIT/typeName "BIT"; the 8-bit unsigned
        // reinterpretation still applies when COLUMN_TYPE marked the column unsigned.
        if (name.startsWith("TINYINT") || name.startsWith("BIT")) {
            return 1;
        }
        if (name.startsWith("SMALLINT")) {
            return 2;
        }
        if (name.startsWith("MEDIUMINT")) {
            return 3;
        }
        if (name.startsWith("INT")) {
            return 4;
        }
        if (name.startsWith("BIGINT")) {
            return 5;
        }
        return 0;
    }

    private static Object unsignedIntegerValue(Number number, int kind) {
        switch (kind) {
            case 1:
                return number.byteValue() & 0xFF;
            case 2:
                return number.shortValue() & 0xFFFF;
            case 3:
                return number.intValue() & 0xFFFFFF;
            case 4:
                return Integer.toUnsignedLong(number.intValue());
            case 5:
                long value = number.longValue();
                return value >= 0 ? java.math.BigInteger.valueOf(value)
                        : new java.math.BigInteger(Long.toUnsignedString(value));
            default:
                return number;
        }
    }

    private static boolean isTemporal(int jdbcType) {
        return jdbcType == Types.DATE || jdbcType == Types.TIME || jdbcType == Types.TIMESTAMP;
    }

    /** MySQL's zone-less DATETIME, as opposed to its zone-aware TIMESTAMP. */
    static boolean isMysqlDatetime(String typeName) {
        if (typeName == null) {
            return false;
        }
        String normalized = typeName.trim();
        if (normalized.length() < 8
                || !normalized.regionMatches(true, 0, "DATETIME", 0, 8)) {
            return false;
        }
        return normalized.length() == 8 || normalized.charAt(8) == '(';
    }

    static boolean isMysqlYear(String typeName) {
        return typeName != null && "YEAR".equalsIgnoreCase(typeName.trim());
    }

    /**
     * Formats a DATETIME's wall-clock micros as MySQL's literal text:
     * {@code yyyy-MM-dd HH:mm:ss} with a {@code .uuuuuu} fraction appended only when
     * sub-second micros are present. Whole-second values then render exactly like
     * {@code rs.getString} does on the baseline path for DATETIME(0) columns; a fractional
     * value is padded to six digits, value-equal on every target.
     */
    static String formatDateTimeLiteral(long micros) {
        long seconds = Math.floorDiv(micros, 1_000_000L);
        long fraction = Math.floorMod(micros, 1_000_000L);
        java.time.LocalDateTime wall = java.time.LocalDateTime.ofEpochSecond(
                seconds, 0, java.time.ZoneOffset.UTC);
        StringBuilder sb = new StringBuilder(26);
        pad(sb, wall.getYear(), 4).append('-');
        pad(sb, wall.getMonthValue(), 2).append('-');
        pad(sb, wall.getDayOfMonth(), 2).append(' ');
        pad(sb, wall.getHour(), 2).append(':');
        pad(sb, wall.getMinute(), 2).append(':');
        pad(sb, wall.getSecond(), 2);
        if (fraction != 0) {
            sb.append('.');
            String frac = Long.toString(fraction);
            for (int pad = frac.length(); pad < 6; pad++) {
                sb.append('0');
            }
            sb.append(frac);
        }
        return sb.toString();
    }

    private static StringBuilder pad(StringBuilder sb, int value, int width) {
        String digits = Integer.toString(value);
        for (int pad = digits.length(); pad < width; pad++) {
            sb.append('0');
        }
        return sb.append(digits);
    }

    /**
     * Formats duration-based TIME micros as MySQL's literal text (ruling R5):
     * {@code [-]HH:MM:SS} with the hours left UNCAPPED (MySQL's domain is
     * -838:59:59 … 838:59:59, not a wall clock) and a {@code .uuuuuu} fraction appended
     * only when sub-second micros are present — whole-second values then render exactly
     * like {@code rs.getString} does on the baseline path for TIME(0) columns.
     */
    static String formatTimeLiteral(long micros) {
        StringBuilder sb = new StringBuilder(18);
        long abs = micros;
        if (abs < 0) {
            sb.append('-');
            abs = -abs;
        }
        long hours = abs / 3_600_000_000L;
        long minutes = (abs / 60_000_000L) % 60;
        long seconds = (abs / 1_000_000L) % 60;
        long fraction = abs % 1_000_000L;
        if (hours < 10) {
            sb.append('0');
        }
        sb.append(hours).append(':');
        if (minutes < 10) {
            sb.append('0');
        }
        sb.append(minutes).append(':');
        if (seconds < 10) {
            sb.append('0');
        }
        sb.append(seconds);
        if (fraction != 0) {
            sb.append('.');
            String frac = Long.toString(fraction);
            for (int pad = frac.length(); pad < 6; pad++) {
                sb.append('0');
            }
            sb.append(frac);
        }
        return sb.toString();
    }

    /**
     * Rebuilds the big-endian byte image JDBC {@code setBytes} expects for a BIT column:
     * {@code ceil(n/8)} bytes from the declared width, set bit {@code i} landing at
     * {@code out[numBytes-1-(i>>>3)] |= 1<<(i&7)}. {@link java.util.BitSet#toByteArray()}
     * is little-endian AND trimmed, so reversing it is not equivalent (ruling R4) — the
     * rebuild is bit-by-bit. A set bit beyond the declared width is genuinely unmappable:
     * the skip+count residual path stays as-is for v1.5.0 (T17 surfaces the counter).
     */
    static byte[] toBigEndianBytes(java.util.BitSet bits, ColumnMeta column)
            throws CdcUnmappableValueException {
        Integer size = column.getSize();
        int numBytes = size != null && size > 0
                ? (size + 7) / 8
                : Math.max(1, (bits.length() + 7) / 8);
        byte[] out = new byte[numBytes];
        for (int i = bits.nextSetBit(0); i >= 0; i = bits.nextSetBit(i + 1)) {
            int byteIdx = numBytes - 1 - (i >>> 3);
            if (byteIdx < 0) {
                throw new CdcUnmappableValueException(column.getName(), column.getTypeName(), bits);
            }
            out[byteIdx] |= (byte) (1 << (i & 7));
        }
        return out;
    }

    static boolean isJsonType(String typeName) {
        return typeName != null && typeName.toUpperCase(Locale.ROOT).contains("JSON");
    }

    /**
     * Binary JSON -> canonical text via the codec bundled with the client library.
     * Ruling R2: undecodable payloads (unknown value type codes, truncated buffers)
     * must fail LOUDLY — an {@link IllegalStateException} rides the R1 choke path into
     * strike-out/ERROR classification — never pass garbage through as if it were text.
     * Text-shaped payloads (first byte above 0x0f, e.g. a leading '{' or '"') are
     * returned verbatim by the codec, so a JSON column that somehow arrives as text
     * still works. Known upstream limitation (disclosed, not fixed here): TIME values
     * INSIDE a JSON document are already lossy in MySQL's own server-side packing
     * (hours wrap at 32) and the 0.41.5 codec renders negative in-JSON times garbled;
     * plain JSON column values (objects/arrays/strings/numbers) — everything the
     * acceptance bar exercises — decode exactly.
     */
    static String decodeBinaryJson(byte[] bytes, ColumnMeta column) {
        try {
            return JsonBinary.parseAsString(bytes);
        } catch (IOException | RuntimeException e) {
            throw new IllegalStateException("Cannot decode binary JSON in column '"
                    + column.getName() + "' (" + bytes.length + " bytes)", e);
        }
    }

    static boolean isCharLikeType(int jdbcType, String typeName) {
        if (typeName != null && typeName.toUpperCase(Locale.ROOT).contains("JSON")) {
            return true; // MySQL JSON is reported as LONGVARCHAR; it is text to us
        }
        return jdbcType == Types.CHAR || jdbcType == Types.VARCHAR || jdbcType == Types.LONGVARCHAR
                || jdbcType == Types.NCHAR || jdbcType == Types.NVARCHAR || jdbcType == Types.LONGNVARCHAR
                || jdbcType == Types.CLOB;
    }

    private static boolean isBinaryLike(int jdbcType) {
        return jdbcType == Types.BINARY || jdbcType == Types.VARBINARY || jdbcType == Types.LONGVARBINARY
                || jdbcType == Types.BLOB;
    }

    /** MySQL charset name -> Java Charset, with a conservative fallback (Review Focus #3). */
    static Charset resolveCharset(String charsetName, ColumnMeta column) {
        if (charsetName == null || charsetName.trim().isEmpty()) {
            return StandardCharsets.UTF_8;
        }
        String normalized = charsetName.trim().toLowerCase(Locale.ROOT);
        switch (normalized) {
            case "utf8mb4": case "utf8": case "utf8mb3":
                return StandardCharsets.UTF_8;
            case "latin1":
                // MySQL's latin1 is cp1252, not ISO-8859-1: 0x80/0x93/0x94 are €/quotes.
                // Connector/J maps it to Cp1252 on the baseline path; match it here.
                return Charset.forName("windows-1252");
            case "binary":
                return StandardCharsets.ISO_8859_1; // byte-preserving
            case "ucs2":
                return StandardCharsets.UTF_16BE;
            case "utf32":
                return Charset.forName("UTF-32BE");
            case "ascii":
                return StandardCharsets.US_ASCII;
            default:
                try {
                    return Charset.forName(normalized); // gbk, big5, sjis, euckr, ...
                } catch (RuntimeException e) {
                    log.warn("Unknown charset '{}' on column {}; falling back to UTF-8",
                            charsetName, column.getName());
                    return StandardCharsets.UTF_8;
                }
        }
    }
}
