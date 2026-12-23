package com.qqmu.jync.util;

import java.util.Locale;

/**
 * Translates the fixed remedy sentences appended to raw driver errors (timeout, retired
 * connection, GaussDB batch mode, storage exhaustion) without touching the database's own
 * wording before them. Callers supply the message lookup so both the change log and ETL
 * run summaries share the same recognition table.
 */
public final class ErrorAdviceSuffixes {

    /** Resolves one i18n key, or null when missing. */
    public interface Lookup {
        String get(String key, Locale locale);
    }

    public static final String TIMEOUT_SUFFIX =
            " (the statement ran longer than its timeout: raise sync.copy-timeout-seconds for"
                    + " the row copy, sync.query-timeout-seconds for the writes, or index the"
                    + " cursor column so the read does not scan the whole table)";
    public static final String CONNECTION_RETIRED_SUFFIX =
            " (the pooled connection was closed or retired mid-read; this table is retried on"
                    + " the next cycle)";
    public static final String GAUSS_CONDITIONAL_SUFFIX =
            " (if the target is Huawei GaussDB, try batchMode=off — and blobMode=off for bytea"
                    + " — in the connection's extra parameters or custom URL)";
    public static final String GAUSS_ACTUAL_SUFFIX =
            " (Huawei GaussDB's JDBC driver types each batch column from the first bound row;"
                    + " add batchMode=off to this connection's extra parameters or custom URL —"
                    + " and blobMode=off when the target column is bytea — then retry)";
    public static final String SPACE_SUFFIX =
            " (out of space — not a heap issue: check disk, tablespace and temporary space).";
    public static final String UNIQUE_CONFLICT_SUFFIX =
            " (Primary key or unique-constraint conflict: written rows contain duplicate"
                    + " values (within the batch or against existing target rows); this is usual"
                    + " when the source has no primary key and one or a unique index was added on"
                    + " the target. Jync only upserts by primary key and cannot absorb a unique"
                    + " constraint/index outside the PK; clean duplicate rows or align source/"
                    + "target keys and unique indexes, then retry; a full reload is usually"
                    + " unnecessary when only the target constraint caused it)";
    public static final String PG_UNIQUE_CONFLICT_SUFFIX =
            " (Primary key or unique-constraint conflict: written rows contain duplicate"
                    + " values (within the batch or against existing target rows); this is usual"
                    + " when the source has no primary key and one or a unique index was added on"
                    + " the target. Jync only upserts by primary key and cannot absorb a unique"
                    + " constraint/index outside it; on PostgreSQL/Kingbase also check partial"
                    + " UNIQUE INDEX WHERE predicates. Clean duplicate rows or align source/target"
                    + " keys and unique indexes, then retry; a full reload is usually unnecessary"
                    + " when only the target constraint caused it)";
    /** Older stored rows keep this exact suffix; localization maps it to the current wording. */
    public static final String LEGACY_UNIQUE_CONFLICT_SUFFIX =
            " (Primary key or unique-constraint conflict: written rows contain duplicate"
                    + " values (within the batch or against existing target rows); this is usual"
                    + " when the source has no primary key and one or a unique index was added on"
                    + " the target. Jync only upserts by primary key and cannot absorb a unique"
                    + " constraint/index outside it; clean duplicate rows or align source/target"
                    + " keys and unique indexes, then retry; a full reload is usually unnecessary"
                    + " when only the target constraint caused it)";
    public static final String ETL_UNIQUE_CONFLICT_SUFFIX =
            " (ETL upsert key conflict: check that the configured upsert key columns match the"
                    + " target primary key/unique constraint named above; also check duplicate"
                    + " source keys or another writer on the target table, then retry)";
    public static final String ETL_WRITE_CONFLICT_SUFFIX =
            " (ETL write unique-key conflict: a written row collides with an existing target"
                    + " primary key or unique constraint; check duplicate source rows or"
                    + " another writer on the target table, then retry)";
    public static final String DM_TRUNCATION_SUFFIX =
            " (Dameng CHAR/NCHAR and bare VARCHAR(n) count bytes, not characters: the source"
                    + " value fits the same character length but exceeds the target's byte"
                    + " budget. Recreate or alter the target column as VARCHAR(n CHAR), or"
                    + " rebuild the target table with the current Jync; existing target columns"
                    + " are not altered automatically)";
    public static final String DM_TRUNCATION_CONDITIONAL_SUFFIX =
            " (if the target is Dameng, its CHAR/NCHAR and bare VARCHAR(n) count bytes, not"
                    + " characters: recreate or alter the target column as VARCHAR(n CHAR), or"
                    + " rebuild the target table with the current Jync)";

    private static final String[] ENGLISH_SUFFIXES = {
            TIMEOUT_SUFFIX, CONNECTION_RETIRED_SUFFIX, GAUSS_CONDITIONAL_SUFFIX,
            GAUSS_ACTUAL_SUFFIX, SPACE_SUFFIX, PG_UNIQUE_CONFLICT_SUFFIX,
            UNIQUE_CONFLICT_SUFFIX, LEGACY_UNIQUE_CONFLICT_SUFFIX,
            ETL_UNIQUE_CONFLICT_SUFFIX, ETL_WRITE_CONFLICT_SUFFIX, DM_TRUNCATION_SUFFIX,
            DM_TRUNCATION_CONDITIONAL_SUFFIX
    };
    private static final String[] MESSAGE_KEYS = {
            "log.detail.advice.timeout",
            "log.detail.advice.connectionRetired",
            "log.detail.advice.gaussConditional",
            "log.detail.advice.gaussActual",
            "log.detail.advice.space",
            "log.detail.advice.uniqueConflictPg",
            "log.detail.advice.uniqueConflict",
            "log.detail.advice.uniqueConflictLegacy",
            "log.detail.advice.etlUniqueConflict",
            "log.detail.advice.etlWriteConflict",
            "log.detail.advice.dmTruncation",
            "log.detail.advice.dmTruncationConditional"
    };

    private ErrorAdviceSuffixes() {
    }

    /** Returns the text with a recognized trailing remedy translated, or the text unchanged. */
    public static String localize(String text, Locale locale, Lookup lookup) {
        if (text == null || text.isEmpty() || lookup == null) {
            return text;
        }
        String result = text;
        for (int i = 0; i < ENGLISH_SUFFIXES.length; i++) {
            result = replace(result, ENGLISH_SUFFIXES[i], MESSAGE_KEYS[i], locale, lookup);
        }
        return result;
    }

    private static String replace(String text, String englishSuffix, String key,
                                  Locale locale, Lookup lookup) {
        if (!text.endsWith(englishSuffix)) {
            return text;
        }
        String hint = lookup.get(key, locale);
        if (hint == null) {
            return text;
        }
        boolean chinese = locale != null && "zh".equals(locale.getLanguage());
        String base = text.substring(0, text.length() - englishSuffix.length());
        String bracketed = chinese ? "（" + hint + "）" : " (" + hint + ")";
        if (englishSuffix.endsWith(").")) {
            bracketed += chinese ? "。" : ".";
        }
        return base + bracketed;
    }
}
