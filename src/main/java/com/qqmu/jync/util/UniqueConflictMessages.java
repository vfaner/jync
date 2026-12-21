package com.qqmu.jync.util;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Rewrites raw driver unique-constraint errors into a clear operator-facing explanation on
 * Chinese pages. The stored change-log text and the SQL error stay untouched for logs and
 * diagnostics; only the displayed sentence changes.
 *
 * <p>Formats are matched per vendor so identifiers (table and constraint names) survive and
 * platform-specific advice is only shown where it applies: the PostgreSQL/Kingbase partial
 * unique index note is never appended to a Dameng, MySQL, Oracle or SQL Server message.
 */
public final class UniqueConflictMessages {

    /** Resolves one i18n key with optional message arguments. */
    public interface Lookup {
        String get(String key, Locale locale, Object... args);
    }

    private static final String WRITE_PREFIX =
            "(?:[^:\\r\\n]{1,128}:\\s*)?"
                    + "(?:Batch write failed(?: at row \\d+ of the batch)?:\\s*)?";

    private static final Pattern DM = Pattern.compile(
            "^" + WRITE_PREFIX
                    + "(?:Violate unique constraint on|违反唯一约束)\\s*"
                    + "\\[([^\\]]+)\\]\\s*\\[([^\\]]+)\\].*$",
            Pattern.DOTALL);

    private static final Pattern POSTGRES = Pattern.compile(
            "^" + WRITE_PREFIX + "(?:ERROR:\\s*)?"
                    + "duplicate key value violates unique constraint \"([^\"]+)\".*$",
            Pattern.DOTALL);

    private static final Pattern MYSQL = Pattern.compile(
            "^" + WRITE_PREFIX + "Duplicate entry '[^']*' for key '([^']+)'.*$",
            Pattern.DOTALL);

    private static final Pattern ORACLE = Pattern.compile(
            "^" + WRITE_PREFIX + "ORA-00001: unique constraint \\(([^)]+)\\) violated.*$",
            Pattern.DOTALL | Pattern.CASE_INSENSITIVE);

    private static final Pattern H2 = Pattern.compile(
            "^" + WRITE_PREFIX + "Unique index or primary key violation: \"([^\"]+)\".*$",
            Pattern.DOTALL | Pattern.CASE_INSENSITIVE);

    private static final Pattern SQLSERVER = Pattern.compile(
            "^" + WRITE_PREFIX
                    + "Violation of (?:UNIQUE KEY|PRIMARY KEY) constraint '([^']+)'\\..*$",
            Pattern.DOTALL | Pattern.CASE_INSENSITIVE);

    private static final Pattern SQLSERVER_OBJECT = Pattern.compile(
            "\\bobject '([^']+)'", Pattern.CASE_INSENSITIVE);

    private UniqueConflictMessages() {
    }

    /**
     * Returns a localized explanation when the text is a recognized unique-constraint failure
     * on a Chinese page, otherwise {@code null} so the caller leaves the original text alone.
     */
    public static String rewrite(String text, Locale locale, Lookup lookup) {
        if (text == null || text.isBlank() || lookup == null || locale == null
                || !"zh".equals(locale.getLanguage())) {
            return null;
        }
        String trimmed = text.trim();
        Matcher m = DM.matcher(trimmed);
        if (m.matches()) {
            return lookup.get("log.detail.error.uniqueConflictTable", locale,
                    m.group(1), m.group(2));
        }
        m = SQLSERVER.matcher(trimmed);
        if (m.matches()) {
            Matcher object = SQLSERVER_OBJECT.matcher(trimmed);
            String table = object.find() ? object.group(1) : null;
            return table == null
                    ? lookup.get("log.detail.error.uniqueConflictConstraint", locale, m.group(1))
                    : lookup.get("log.detail.error.uniqueConflictTable", locale,
                            table, m.group(1));
        }
        m = POSTGRES.matcher(trimmed);
        if (m.matches()) {
            boolean pgAdvice = trimmed.contains(ErrorAdviceSuffixes.PG_UNIQUE_CONFLICT_SUFFIX)
                    || (!trimmed.contains(ErrorAdviceSuffixes.UNIQUE_CONFLICT_SUFFIX)
                        && !trimmed.contains(ErrorAdviceSuffixes.LEGACY_UNIQUE_CONFLICT_SUFFIX));
            return pgAdvice
                    ? lookup.get("log.detail.error.uniqueConflictPgConstraint", locale,
                            m.group(1))
                    : lookup.get("log.detail.error.uniqueConflictConstraint", locale,
                            m.group(1));
        }
        m = MYSQL.matcher(trimmed);
        if (m.matches()) {
            return lookup.get("log.detail.error.uniqueConflictConstraint", locale, m.group(1));
        }
        m = ORACLE.matcher(trimmed);
        if (m.matches()) {
            return lookup.get("log.detail.error.uniqueConflictConstraint", locale, m.group(1));
        }
        m = H2.matcher(trimmed);
        if (m.matches()) {
            String detail = m.group(1);
            int on = detail.toUpperCase(Locale.ROOT).indexOf(" ON ");
            String constraint = on > 0 ? detail.substring(0, on).trim() : detail;
            return lookup.get("log.detail.error.uniqueConflictConstraint", locale, constraint);
        }
        if (isUniqueViolation(trimmed)) {
            return lookup.get("log.detail.error.uniqueConflict", locale);
        }
        return null;
    }

    /** Whether a driver message reports a unique-key violation (not a DDL index failure). */
    static boolean isUniqueViolation(String text) {
        String lower = text.toLowerCase(Locale.ROOT);
        if (lower.contains("could not create unique index")
                || lower.contains("cannot create unique index")
                || lower.contains("duplicate key name")
                || lower.contains("duplicate column name")) {
            return false;
        }
        return lower.contains("violates unique constraint")
                || lower.contains("violate unique constraint")
                || lower.contains("violation of unique key constraint")
                || lower.contains("unique constraint failed")
                || lower.contains("unique constraint violated")
                || (lower.contains("unique constraint (") && lower.contains("violated"))
                || (lower.contains("duplicate entry") && lower.contains("for key"))
                || lower.contains("ora-00001")
                || lower.contains("unique index or primary key violation")
                || lower.contains("违反唯一约束")
                || (lower.contains("duplicate key") && lower.contains("already exists"));
    }
}
