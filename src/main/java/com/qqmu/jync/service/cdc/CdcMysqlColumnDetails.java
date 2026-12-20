package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import com.qqmu.jync.util.JdbcUtil;

/**
 * MySQL column facts the binary log does not carry, read once per table binding:
 * charset (row images ship raw bytes), ENUM/SET label definitions (row images ship the
 * ordinal/bitmask) and the unsigned-column set. Shared by the single-target binlog
 * consumer and the fan-out binding resolver so both decode identical values.
 */
public final class CdcMysqlColumnDetails {

    public final Map<String, String> charsets = new LinkedHashMap<>();
    public final Map<String, CdcEnumDefinition> enums = new LinkedHashMap<>();
    public final Set<String> unsigned = new HashSet<>();

    private CdcMysqlColumnDetails() {
    }

    public static CdcMysqlColumnDetails read(Connection conn, String database, String table,
                                             int queryTimeoutSeconds) throws SQLException {
        CdcMysqlColumnDetails details = new CdcMysqlColumnDetails();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT COLUMN_NAME, CHARACTER_SET_NAME, COLUMN_TYPE"
                        + " FROM information_schema.COLUMNS"
                        + " WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?")) {
            if (ps == null) {
                // Hand-built/mock connections occasionally return null for an
                // unprepared SQL string; production JDBC never does.
                return details;
            }
            JdbcUtil.applyQueryTimeout(ps, queryTimeoutSeconds);
            ps.setString(1, database);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    if (name == null) {
                        continue;
                    }
                    String upper = name.toUpperCase(Locale.ROOT);
                    String charset = rs.getString(2);
                    if (charset != null && !charset.isBlank()) {
                        details.charsets.put(upper, charset);
                    }
                    String columnType = rs.getString(3);
                    CdcEnumDefinition definition = CdcEnumDefinition.parse(columnType);
                    if (definition != null) {
                        details.enums.put(upper, definition);
                    }
                    if (columnType != null
                            && columnType.toLowerCase(Locale.ROOT).contains("unsigned")) {
                        details.unsigned.add(upper);
                    }
                }
            }
        }
        return details;
    }
}
