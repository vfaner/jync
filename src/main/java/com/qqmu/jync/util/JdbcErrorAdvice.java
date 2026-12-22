package com.qqmu.jync.util;

import java.util.Locale;

import com.qqmu.jync.model.DatabaseType;

/**
 * Appends a remedy to driver errors whose own wording does not imply one, but only where the
 * wording is specific enough that the advice cannot mislead.
 *
 * <p>The first (and for now only) case is the PostgreSQL-protocol server error
 * {@code incorrect binary data format in bind parameter N}. Huawei GaussDB's JDBC driver
 * defaults to {@code batchMode=on}, whose batch packet derives each column's type from the
 * first bound row; a column bound under a different type is encoded in the wrong wire format
 * and rejected this way even when the SQL and values are correct. The driver's private batch
 * path is left enabled on purpose, so the remedy is the operator's call: turning
 * {@code batchMode} (and, for {@code bytea} columns, {@code blobMode}) off is the documented
 * escape hatch.
 */
public final class JdbcErrorAdvice {

    /** Server wording for a binary bind whose bytes do not match the inferred type. */
    static final String GAUSSDB_BINARY_BIND_MARKER =
            "incorrect binary data format in bind parameter";

    private JdbcErrorAdvice() {
    }

    /**
     * The remedy to append, or an empty string.
     *
     * @param targetType the resolved target product; {@code null} when the caller does not
     *     know it, in which case the hint names the product conditionally
     */
    public static String hintFor(String message, DatabaseType targetType) {
        return hintFor(message, targetType, false);
    }

    /**
     * ETL variant: its upsert key is configured per task (or derived from the source primary
     * key), so the remedy names the configured key / target constraint comparison instead of
     * the sync/CDC primary-key wording. Same detection and non-repetition rules as
     * {@link #hintFor(String, DatabaseType)}.
     */
    public static String etlHintFor(String message, DatabaseType targetType) {
        return etlHintFor(message, targetType, true);
    }

    /**
     * Mode-aware variant: the upsert-key remedy only fits UPSERT; APPEND/OVERWRITE tasks
     * colliding with a target unique constraint get the write-conflict wording instead.
     */
    public static String etlHintFor(String message, DatabaseType targetType, boolean upsert) {
        return hintFor(message, targetType, true, upsert);
    }

    private static String hintFor(String message, DatabaseType targetType, boolean etl) {
        return hintFor(message, targetType, etl, true);
    }

    private static String hintFor(String message, DatabaseType targetType, boolean etl,
                                  boolean upsert) {
        if (message == null) {
            return "";
        }
        String lower = message.toLowerCase(Locale.ROOT);
        if (lower.contains(GAUSSDB_BINARY_BIND_MARKER)) {
            // Already advised (a re-wrapped exception): do not repeat the sentence.
            if (lower.contains("batchmode=off")) {
                return "";
            }
            if (targetType == DatabaseType.GAUSSDB) {
                return ErrorAdviceSuffixes.GAUSS_ACTUAL_SUFFIX;
            }
            if (targetType == null) {
                return ErrorAdviceSuffixes.GAUSS_CONDITIONAL_SUFFIX;
            }
            return "";
        }
        if (mentionsUniqueViolation(lower)) {
            if (etl) {
                boolean already = lower.contains("etl upsert key conflict")
                        || message.contains("ETL「主键更新」键冲突")
                        || lower.contains("etl write unique-key conflict")
                        || message.contains("ETL 写入唯一键冲突");
                if (already) {
                    return "";
                }
                return upsert ? ErrorAdviceSuffixes.ETL_UNIQUE_CONFLICT_SUFFIX
                        : ErrorAdviceSuffixes.ETL_WRITE_CONFLICT_SUFFIX;
            }
            if (lower.contains("unique-constraint conflict")
                    || message.contains("目标唯一约束冲突")) {
                return "";
            }
            // The partial-UNIQUE-INDEX note only helps PostgreSQL-family targets; other
            // databases must not be told to check a WHERE predicate they do not have.
            boolean pgFamily = targetType == DatabaseType.POSTGRESQL
                    || targetType == DatabaseType.KINGBASE;
            return pgFamily ? ErrorAdviceSuffixes.PG_UNIQUE_CONFLICT_SUFFIX
                    : ErrorAdviceSuffixes.UNIQUE_CONFLICT_SUFFIX;
        }
        if (mentionsDmTruncation(lower, message)) {
            if (lower.contains("dameng char/nchar") || message.contains("达梦 CHAR/NCHAR")
                    || message.contains("达梦的 CHAR/NCHAR")) {
                return "";
            }
            if (targetType == DatabaseType.DM) {
                return ErrorAdviceSuffixes.DM_TRUNCATION_SUFFIX;
            }
            if (targetType == null) {
                return ErrorAdviceSuffixes.DM_TRUNCATION_CONDITIONAL_SUFFIX;
            }
        }
        return "";
    }

    private static boolean mentionsDmTruncation(String lower, String original) {
        return lower.contains("string truncated")
                || lower.contains("string data right truncation")
                || original.contains("字符串截断")
                || original.contains("字符串被截断");
    }

    private static boolean mentionsUniqueViolation(String lower) {
        return lower.contains("duplicate key value violates unique constraint")
                || lower.contains("violation of unique key constraint")
                || (lower.contains("duplicate entry") && lower.contains("for key"))
                || lower.contains("unique constraint failed")
                || lower.contains("violate unique constraint")
                || lower.contains("unique constraint violated")
                || lower.contains("违反唯一约束")
                || lower.contains("ora-00001");
    }
}
