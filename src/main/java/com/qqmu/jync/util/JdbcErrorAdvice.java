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

    private static final String GAUSSDB_HINT =
            " (Huawei GaussDB's JDBC driver types each batch column from the first bound row;"
            + " add batchMode=off to this connection's extra parameters or custom URL — and"
            + " blobMode=off when the target column is bytea — then retry)";

    // Short on purpose: the CDC card shows only the first 160 characters of the detail.
    private static final String GAUSSDB_CONDITIONAL_HINT =
            " (if the target is Huawei GaussDB, try batchMode=off — and blobMode=off for"
            + " bytea — in the connection's extra parameters or custom URL)";

    private static final String UNIQUE_CONFLICT_HINT =
            "（目标唯一约束冲突：Jync 按主键 upsert，主键之外的唯一约束/唯一索引不会被吸收；"
            + "请核对源/目标唯一索引定义——PostgreSQL/金仓重点检查部分 UNIQUE INDEX 的"
            + " WHERE 谓词——并排查目标主键不同的重复行或源端主键变更；对齐索引或清理"
            + "冲突行后重试/重建基线）";

    private JdbcErrorAdvice() {
    }

    /**
     * The remedy to append, or an empty string.
     *
     * @param targetType the resolved target product; {@code null} when the caller does not
     *     know it, in which case the hint names the product conditionally
     */
    public static String hintFor(String message, DatabaseType targetType) {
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
                return GAUSSDB_HINT;
            }
            if (targetType == null) {
                return GAUSSDB_CONDITIONAL_HINT;
            }
            return "";
        }
        if (mentionsUniqueViolation(lower)) {
            return lower.contains("目标唯一约束冲突")
                    || lower.contains("unique-constraint conflict") ? "" : UNIQUE_CONFLICT_HINT;
        }
        return "";
    }

    private static boolean mentionsUniqueViolation(String lower) {
        return lower.contains("duplicate key value violates unique constraint")
                || lower.contains("violation of unique key constraint")
                || (lower.contains("duplicate entry") && lower.contains("for key"))
                || lower.contains("unique constraint failed")
                || lower.contains("ora-00001");
    }
}
