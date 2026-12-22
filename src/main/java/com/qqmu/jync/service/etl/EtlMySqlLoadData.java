package com.qqmu.jync.service.etl;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.service.converter.SqlDialect;

/**
 * MySQL-family bulk loading for ETL: renders buffered rows to a local TSV and lets the
 * server parse it with {@code LOAD DATA LOCAL INFILE}. The same driver properties
 * ({@code allowLoadLocalInfile} + spill-directory restriction) and server-side
 * {@code local_infile} probe as the sync engine's full-load path are used here.
 */
final class EtlMySqlLoadData {

    private static final Logger log = LoggerFactory.getLogger(EtlMySqlLoadData.class);
    private static final java.util.HexFormat HEX = java.util.HexFormat.of();

    private static final long PROBE_TTL_MS = 5 * 60_000L;
    private static final Map<String, Long> LOCAL_INFILE_OFF = new ConcurrentHashMap<>();
    private static final java.util.Set<String> OFF_LOGGED =
            ConcurrentHashMap.newKeySet();

    private EtlMySqlLoadData() {
    }

    /** Test hook: forget cached server {@code local_infile} probes. */
    static void clearProbeCache() {
        LOCAL_INFILE_OFF.clear();
        OFF_LOGGED.clear();
    }

    /**
     * Whether the MySQL-family target reports {@code local_infile=ON}. A failed probe
     * (an older fork without the variable, permissions) assumes enabled and lets the
     * LOAD DATA attempt fall back on failure, matching the sync engine's behavior.
     */
    static boolean localInfileEnabled(Connection target, DatabaseConfig config) {
        String key = (config == null ? "?" : String.valueOf(config.getId())) + "|"
                + (config == null ? "" : String.valueOf(config.getName()));
        long now = System.currentTimeMillis();
        Long offAt = LOCAL_INFILE_OFF.get(key);
        if (offAt != null && now - offAt < PROBE_TTL_MS) {
            return false;
        }
        boolean enabled = true;
        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT @@global.local_infile")) {
            if (rs.next()) {
                enabled = rs.getInt(1) != 0;
            }
        } catch (SQLException | RuntimeException unknown) {
            enabled = true;
        }
        if (!enabled) {
            boolean first = LOCAL_INFILE_OFF.put(key, now) == null;
            if (first && OFF_LOGGED.add(key)) {
                log.info("MySQL target '{}' reports local_infile=OFF; ETL uses batched INSERT"
                        + " instead of LOAD DATA. Enable it with SET PERSIST local_infile = ON"
                        + " (SYSTEM_VARIABLES_ADMIN) to use the bulk path.",
                        config == null ? "?" : config.getName());
            }
        } else {
            LOCAL_INFILE_OFF.remove(key);
            OFF_LOGGED.remove(key);
        }
        return enabled;
    }

    /** Temporal-with-zone values cannot be carried faithfully by the text TSV. */
    static boolean hasTemporalWithZone(List<EtlSourceColumn> sourceColumns,
                                       List<Integer> targetTypes) {
        if (sourceColumns != null) {
            for (EtlSourceColumn column : sourceColumns) {
                if (isTemporalWithZone(column.jdbcType())) {
                    return true;
                }
                String name = column.typeName();
                if (name != null) {
                    String upper = name.toUpperCase(Locale.ROOT);
                    if (upper.contains("WITH TIME ZONE") || upper.contains("TIMESTAMPTZ")) {
                        return true;
                    }
                }
            }
        }
        if (targetTypes != null) {
            for (Integer type : targetTypes) {
                if (type != null && isTemporalWithZone(type)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean isTemporalWithZone(int type) {
        return type == Types.TIMESTAMP_WITH_TIMEZONE || type == Types.TIME_WITH_TIMEZONE
                || type == -155 || type == -101 || type == -102;
    }

    static boolean[] binaryColumns(List<Integer> writeTypes) {
        boolean[] flags = new boolean[writeTypes.size()];
        for (int i = 0; i < flags.length; i++) {
            Integer type = writeTypes.get(i);
            flags[i] = type != null && isBinaryBindType(type);
        }
        return flags;
    }

    /** Render buffered rows (aligned to {@code columns}) into a UTF-8 TSV file. */
    static void writeTsv(Path file, List<Object[]> rows, List<Integer> types)
            throws IOException {
        try (java.io.Writer out = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
            StringBuilder line = new StringBuilder(256);
            char[] chars = new char[512];
            for (Object[] row : rows) {
                line.setLength(0);
                for (int i = 0; i < types.size(); i++) {
                    if (i > 0) {
                        line.append('\t');
                    }
                    appendField(line, row[i], types.get(i));
                }
                line.append('\n');
                int length = line.length();
                if (chars.length < length) {
                    chars = new char[Math.max(length, chars.length * 2)];
                }
                line.getChars(0, length, chars, 0);
                out.write(chars, 0, length);
            }
        }
    }

    /** One LOAD DATA statement; binary columns travel as hex and are decoded with UNHEX. */
    static String loadDataSql(SqlDialect dialect, String table, List<String> columns,
                              Path file, boolean[] binaryColumns) {
        String path = file.toAbsolutePath().toString()
                .replace("\\", "\\\\").replace("'", "''");
        StringBuilder columnList = new StringBuilder();
        StringBuilder binarySets = new StringBuilder();
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                columnList.append(", ");
            }
            String column = columns.get(i);
            if (binaryColumns[i]) {
                String variable = "@jync_" + i;
                columnList.append(variable);
                if (binarySets.length() > 0) {
                    binarySets.append(", ");
                }
                binarySets.append(column).append(" = UNHEX(").append(variable).append(')');
            } else {
                columnList.append(column);
            }
        }
        return "LOAD DATA LOCAL INFILE '" + path + "' INTO TABLE " + table
                + " CHARACTER SET utf8mb4 FIELDS TERMINATED BY '\\t' ESCAPED BY '\\\\'"
                + " LINES TERMINATED BY '\\n' (" + columnList + ")"
                + (binarySets.length() == 0 ? "" : " SET " + binarySets);
    }

    /** Render and execute one LOAD DATA segment; the temp file is always removed. */
    static void loadSegment(Connection target, SqlDialect dialect, String table,
                            List<String> columns, List<Object[]> rows, List<Integer> types,
                            SyncProperties properties, int timeoutSeconds) throws Exception {
        Path file = null;
        try {
            file = createTempFile(properties);
            writeTsv(file, rows, types);
            String sql = loadDataSql(dialect, table, columns, file, binaryColumns(types));
            try (Statement st = target.createStatement()) {
                if (timeoutSeconds > 0) {
                    st.setQueryTimeout(timeoutSeconds);
                }
                st.execute(sql);
            }
        } finally {
            if (file != null) {
                try {
                    Files.deleteIfExists(file);
                } catch (IOException ignored) {
                    // The spill directory's startup retention sweep handles a stuck file.
                }
            }
        }
    }

    /** Temporary table with the target's column types and no keys or secondary indexes. */
    static String stagingCreateSql(String stagingTable, List<String> columns,
                                   String targetTable) {
        return "CREATE TEMPORARY TABLE " + stagingTable + " AS SELECT "
                + String.join(", ", columns) + " FROM " + targetTable + " WHERE 1 = 0";
    }

    /** Set-based upsert from the staging table into the real target (MySQL semantics). */
    static String mergeSql(String targetTable, String stagingTable, List<String> columns,
                           List<String> keyColumns) {
        String columnList = String.join(", ", columns);
        List<String> updatable = columns.stream()
                .filter(c -> keyColumns.stream().noneMatch(k -> k.equalsIgnoreCase(c)))
                .collect(Collectors.toList());
        String updates;
        if (updatable.isEmpty()) {
            String key = keyColumns.get(0);
            updates = key + " = " + key;
        } else {
            updates = updatable.stream()
                    .map(c -> c + " = VALUES(" + c + ")")
                    .collect(Collectors.joining(", "));
        }
        return "INSERT INTO " + targetTable + " (" + columnList + ") SELECT "
                + columnList + " FROM " + stagingTable
                + " ON DUPLICATE KEY UPDATE " + updates;
    }

    /** Temp file under the LOB spill directory restricted by allowLoadLocalInfileInPath. */
    static Path createTempFile(SyncProperties properties) throws IOException {
        Path dir = Paths.get(properties.getLob().getSpillDir()).toAbsolutePath().normalize();
        Files.createDirectories(dir);
        return Files.createTempFile(dir, "jync-etl-load-", ".tsv");
    }

    private static void appendField(StringBuilder out, Object value, Integer targetType)
            throws IOException {
        if (value == null) {
            out.append("\\N");
            return;
        }
        if (value instanceof byte[] bytes) {
            if (targetType != null && isBinaryBindType(targetType)) {
                out.append(HEX.formatHex(bytes));
                return;
            }
            if (targetType != null && isNumericBindType(targetType)) {
                out.append(new java.math.BigInteger(1, bytes));
                return;
            }
            if (targetType != null && targetType == Types.BIT) {
                // BIT(n): a multi-bit value such as BIT(8) 0x05 is the number 5, not truthy 1.
                out.append(new java.math.BigInteger(1, bytes));
                return;
            }
            if (targetType != null && targetType == Types.BOOLEAN && bytes.length == 1) {
                out.append(bytes[0] != 0 ? "1" : "0");
                return;
            }
            throw new IOException("binary value cannot be represented in a LOAD DATA text file");
        }
        if (value instanceof Boolean flag) {
            out.append(flag ? "1" : "0");
            return;
        }
        if (value instanceof java.sql.Blob || value instanceof java.sql.Clob
                || value instanceof java.sql.SQLXML || value instanceof java.sql.Array
                || value instanceof java.time.OffsetDateTime
                || value instanceof java.time.ZonedDateTime
                || value instanceof java.time.Instant) {
            // Timezone-aware / stream objects cannot be represented faithfully by the text
            // format; fall back to the JDBC bind path for this segment.
            throw new IOException("value type cannot be rendered directly to LOAD DATA: "
                    + value.getClass().getName());
        }
        if (value instanceof Number || value instanceof java.sql.Timestamp
                || value instanceof java.sql.Date || value instanceof java.sql.Time) {
            out.append(value);
            return;
        }
        if (value instanceof java.time.LocalDateTime dateTime) {
            out.append(dateTime.toString().replace('T', ' '));
            return;
        }
        if (value instanceof java.time.LocalDate || value instanceof java.time.LocalTime) {
            out.append(value);
            return;
        }
        appendEscaped(out, value.toString());
    }

    private static void appendEscaped(StringBuilder out, String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '\\' -> out.append("\\\\");
                case '\t' -> out.append("\\t");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\0' -> out.append("\\0");
                case '\b' -> out.append("\\b");
                case '\u001A' -> out.append("\\Z");
                default -> out.append(c);
            }
        }
    }

    private static boolean isBinaryBindType(int type) {
        return type == Types.BINARY || type == Types.VARBINARY
                || type == Types.LONGVARBINARY || type == Types.BLOB;
    }

    private static boolean isNumericBindType(int type) {
        switch (type) {
            case Types.TINYINT:
            case Types.SMALLINT:
            case Types.INTEGER:
            case Types.BIGINT:
            case Types.FLOAT:
            case Types.REAL:
            case Types.DOUBLE:
            case Types.NUMERIC:
            case Types.DECIMAL:
                return true;
            default:
                return false;
        }
    }

    /** Sequence suffix for unique staging table names. */
    private static final AtomicLong STAGING_SEQ = new AtomicLong();

    static String newStagingName(Long taskId) {
        return "jync_etl_stage_" + (taskId == null ? 0 : taskId) + "_"
                + STAGING_SEQ.incrementAndGet() + "_" + (System.nanoTime() & 0xFFFFFFL);
    }
}
