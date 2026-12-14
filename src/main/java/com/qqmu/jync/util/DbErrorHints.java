package com.qqmu.jync.util;

import java.sql.SQLException;

/**
 * Operator-facing hints appended to database errors Jync wraps itself.
 *
 * <p>Only errors with a well-understood remediation get one. The first is storage
 * exhaustion: "Out of space" is a database or disk condition, but operators regularly read
 * it as a JVM heap problem and restart the process instead of freeing disk or extending a
 * tablespace.
 */
public final class DbErrorHints {

    /**
     * The wrapped write errors around this hint are English technical text
     * ({@code Batch write failed: ...}); a Chinese sentence here made the English UI read
     * half-and-half. The localized, user-facing explanation is produced by the alert layer
     * (which knows the configured alert language); this is just the log/error text.
     */
    static final String SPACE_SUFFIX =
            " (out of space — not a heap issue: check disk, tablespace and temporary space).";

    /** Stable part of {@link #SPACE_SUFFIX}, used to avoid stacking the hint twice. */
    private static final String SPACE_MARKER = "not a heap issue";

    private DbErrorHints() {
    }

    /** The suffix to append to a wrapped error message, or an empty string. */
    public static String spaceSuffix(Throwable error) {
        // A nested writer may already have annotated this exception; never stack the hint.
        for (Throwable current = error; current != null; current = current.getCause()) {
            String message = current.getMessage();
            if (message != null && message.contains(SPACE_MARKER)) {
                return "";
            }
        }
        return isSpaceExhaustion(error) ? SPACE_SUFFIX : "";
    }

    /** True when the text describes storage exhaustion (used by CDC's parked cause too). */
    public static boolean isSpaceExhaustionText(String message) {
        return DatabaseSpaceErrors.matches(message);
    }

    static boolean isSpaceExhaustion(Throwable error) {
        Throwable current = error;
        for (int depth = 0; current != null && depth < 6; depth++) {
            if (current instanceof SQLException sql && isSpaceCode(sql)) {
                return true;
            }
            String message = current.getMessage();
            // One recognition table for both the alert path and this hint; the phrases
            // include the SQL Server filegroup/log wording, MySQL's "Got error 28" and the
            // Oracle codes that are not covered by a numeric code alone.
            if (message != null && DatabaseSpaceErrors.matches(message)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static boolean isSpaceCode(SQLException error) {
        switch (error.getErrorCode()) {
            // Oracle: unable to extend table / undo / temp segment, allocate extent, quota,
            // archiver destination and recovery area.
            case 1652, 1653, 1654, 1658, 1659, 1688, 1536, 257, 19809, 19804:
            // MySQL: disk full / record file full.
            case 1021, 1114:
            // SQL Server: filegroup full / transaction log full.
            case 1105, 9002:
                return true;
            default:
                break;
        }
        // PostgreSQL: insufficient_resources (disk full).
        return "53100".equals(error.getSQLState());
    }
}
