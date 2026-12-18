package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;

/**
 * DM8 {@code RLOG_APPEND_LOGIC=2} gives full old images; at 1 an UPDATE's redo carries
 * only the changed columns and the key. Direct JDBC targets can still apply those UPDATEs
 * as partial-column updates (unchanged target columns keep their previous values); fan-out,
 * event and cache targets need a complete row and must stay at 2. Checked once when a CDC
 * project is started (or its baseline is rebuilt), never in the consume loop.
 */
public final class DmRlogAppendLogic {

    public static final String PARAM = "RLOG_APPEND_LOGIC";
    public static final String FIX_SQL =
            "CALL SP_SET_PARA_VALUE(1,'RLOG_APPEND_LOGIC',2);";

    private DmRlogAppendLogic() {
    }

    /** @return the configured value, or null when the row is absent (never for a DM instance). */
    public static String read(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT PARA_VALUE FROM V$DM_INI"
                     + " WHERE PARA_NAME='" + PARAM + "'")) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    public static String normalize(String value) {
        return value == null ? "?" : value.trim();
    }

    /** Only the DM preset or a CUSTOM Oracle-family connection can be Dameng; Oracle presets are untouched. */
    public static boolean mayBeDmSource(DatabaseConfig source) {
        return source != null && (source.getType() == DatabaseType.DM
                || (source.getType() == DatabaseType.CUSTOM
                        && source.resolvedFamily() == DatabaseType.DialectFamily.ORACLE));
    }

    /** Whether this connection is actually a DM source (the DM preset or a custom Oracle-family DM). */
    public static boolean isDmSource(Connection conn, DatabaseConfig source) throws SQLException {
        if (source == null) {
            return false;
        }
        if (source.getType() == DatabaseType.DM) {
            return true;
        }
        if (source.resolvedFamily() != DatabaseType.DialectFamily.ORACLE
                || conn.getMetaData() == null) {
            return false;
        }
        String product = conn.getMetaData().getDatabaseProductName();
        return product != null && product.toUpperCase(java.util.Locale.ROOT).contains("DM");
    }

    /**
     * Whether this project can consume UPDATEs from {@code RLOG_APPEND_LOGIC=1} through
     * partial-column updates: only a direct JDBC target (no fan-out/message-queue sinks).
     */
    public static boolean supportsPartialUpdate(Project project, SyncConfig config) {
        if (project == null || project.getTargetKindOrDefault() != SyncTargetKind.JDBC) {
            return false;
        }
        if (config == null) {
            return true;
        }
        return isEmpty(config.getFanoutTargetDbIds())
                && isEmpty(config.getFanoutKafkaTargetIds());
    }

    private static boolean isEmpty(java.util.List<Long> ids) {
        return ids == null || ids.isEmpty();
    }

    public static void requireTwo(Connection conn) throws SQLException {
        String trimmed = read(conn);
        trimmed = trimmed == null ? null : trimmed.trim();
        if (!"2".equals(trimmed)) {
            throw new DmRlogAppendLogicException(trimmed);
        }
    }

    /**
     * Allows 2 (full image) everywhere, and 1 when this project is a direct JDBC target
     * (partial-column UPDATE compatibility). Anything else still fails with the fix dialog.
     */
    public static void requireAllowed(Connection conn, Project project, SyncConfig config)
            throws SQLException {
        String value = normalize(read(conn));
        if ("2".equals(value) || ("1".equals(value) && supportsPartialUpdate(project, config))) {
            return;
        }
        throw new DmRlogAppendLogicException(value);
    }
}
