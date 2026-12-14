package com.qqmu.jync.util;

import java.util.Locale;

/**
 * Recognises the vendor errors that mean "the source/target database ran out of space".
 *
 * <p>Alerts already contain the raw driver text; this only decides whether the notification
 * should say so in plain words and point at tablespace/disk cleanup instead of leaving the
 * operator to decode ORA-01653, MySQL 1114 or a bare SQLSTATE. Matching is deliberately
 * phrase-based rather than numeric-only: a bare "1105" or "1030" appears in unrelated SQL
 * text, so those codes are accepted only with the vendor's own wording around them.
 */
public final class DatabaseSpaceErrors {

    private DatabaseSpaceErrors() {
    }

    public static boolean matches(String text) {
        if (text == null || text.isBlank()) {
            return false;
        }
        String lower = text.toLowerCase(Locale.ROOT);

        // Oracle: unable to extend/allocate a segment, a tablespace quota, or the archive /
        // recovery-file destinations. ORA-04088 is a trigger wrapper and is accepted only
        // when the underlying space code is present in the same text.
        if (containsAny(lower,
                "ora-01652", "ora-01653", "ora-01654", "ora-01658", "ora-01659",
                "ora-01688", "ora-01536", "ora-00257", "ora-19809", "ora-19804")) {
            return true;
        }
        if (lower.contains("ora-04088") && containsAny(lower,
                "ora-0165", "ora-01688", "ora-01536", "表空间", "tablespace")) {
            return true;
        }

        // MySQL / MariaDB: table full, disk full, or an InnoDB write that ran out of space.
        if (containsAny(lower,
                "error code: 1114", "error code 1114", "errno: 1114", "errno 1114",
                "error code: 1021", "error code 1021", "errno: 1021", "errno 1021",
                "got error 28 from storage engine", "disk full")) {
            return true;
        }
        if (lower.contains("the table") && lower.contains("is full")) {
            return true;
        }

        // SQL Server: filegroup / data-file allocation and transaction-log growth.
        if (lower.contains("could not allocate space for object")
                || lower.contains("filegroup is full")
                || (lower.contains("filegroup") && lower.contains("is full"))
                || lower.contains("log file is full")
                || (lower.contains("transaction log for database") && lower.contains("is full"))
                || (lower.contains("database") && lower.contains("is full")
                        && lower.contains("log"))) {
            return true;
        }

        // PostgreSQL SQLSTATE 53100 and the OS wording every vendor eventually surfaces.
        if (containsAny(lower,
                "sqlstate: 53100", "sqlstate 53100", "sqlstate [53100]",
                "no space left on device", "out of space", "could not extend file",
                "disk quota exceeded", "sql0964c", "errno 28", "errno: 28")) {
            return true;
        }
        if (lower.contains("could not write to file") && lower.contains("no space")) {
            return true;
        }

        // DM / Yashan and any localised Oracle wording.
        if (lower.contains("表空间")
                && containsAny(lower, "不足", "已满", "无法扩展", "空间不够", "没有空间")) {
            return true;
        }
        return lower.contains("tablespace")
                && containsAny(lower, "full", "cannot extend", "unable to extend",
                        "no space", "out of space");
    }

    private static boolean containsAny(String text, String... needles) {
        for (String needle : needles) {
            if (text.contains(needle)) {
                return true;
            }
        }
        return false;
    }
}
