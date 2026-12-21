package com.qqmu.jync.service.cdc;

import java.util.List;
import java.util.Locale;

/**
 * Which binlog Query statements change a table's structure.
 *
 * <p>MySQL writes more than table DDL to the binlog as Query events: privileges, account
 * management, maintenance and database creation are statements too. Filing those as
 * skipped-DDL tasks turns every {@code FLUSH PRIVILEGES} into an "action required" row,
 * forces the column projection on, and reports a replication gap that does not exist.
 *
 * <p>The test is a deny-list, not an allow-list: an unrecognised statement is still filed.
 * Missing a real structural change is far worse than filing one maintenance statement, so
 * only prefixes that can never alter a tracked table's columns are excluded.
 */
final class CdcDdlStatements {

    /** Statement prefixes that never change a tracked table's structure. */
    private static final List<String> NON_STRUCTURAL = List.of(
            // Transaction/session control can appear as Query events (optionally with a
            // leading comment); none of it alters a table's columns.
            "BEGIN",
            "COMMIT",
            "ROLLBACK",
            "START TRANSACTION",
            "SET",
            "GRANT ",
            "REVOKE ",
            "ANALYZE ",
            "OPTIMIZE ",
            "REPAIR ",
            "FLUSH ",
            "CHECK ",
            "CHECKSUM ",
            "CREATE USER ",
            "ALTER USER ",
            "DROP USER ",
            "RENAME USER ",
            "CREATE ROLE ",
            "ALTER ROLE ",
            "DROP ROLE ",
            "SET PASSWORD ",
            "SET DEFAULT ROLE ",
            "SET ROLE ",
            "CREATE DATABASE ",
            "CREATE SCHEMA ",
            "ALTER DATABASE ",
            "ALTER SCHEMA ",
            // A dropped database cannot be represented as a per-table task; the execute
            // dialog would run the statement verbatim on the target connection, where it
            // can delete a same-named database.
            "DROP DATABASE ",
            "DROP SCHEMA ",
            "CREATE TABLESPACE ",
            "ALTER TABLESPACE ",
            "DROP TABLESPACE ",
            "CREATE SERVER ",
            "ALTER SERVER ",
            "DROP SERVER ",
            "INSTALL PLUGIN ",
            "UNINSTALL PLUGIN ",
            "INSTALL COMPONENT ",
            "UNINSTALL COMPONENT ",
            "ALTER INSTANCE ",
            "CREATE LOGFILE GROUP ",
            "ALTER LOGFILE GROUP ",
            "DROP LOGFILE GROUP ");

    private CdcDdlStatements() {
    }

    /**
     * Whether the statement is a CREATE TABLE (any whitespace/comments before it allowed).
     * The binlog keeps the client's statement text, so the head may start on a new line or
     * with a leading comment; the auto-sync new-table hook must still recognise it.
     */
    private static final java.util.regex.Pattern CREATE_TABLE =
            java.util.regex.Pattern.compile("(?is)^CREATE\\s+TABLE\\b");

    static boolean isCreateTable(String sql) {
        String statement = stripLeadingNoise(sql).trim();
        return statement.length() >= 12
                && statement.regionMatches(true, 0, "CREATE", 0, 6)
                && CREATE_TABLE.matcher(statement).find();
    }

    /** {@code CREATE TEMPORARY TABLE} / {@code DROP TEMPORARY TABLE}, any whitespace. */
    private static final java.util.regex.Pattern TEMPORARY_TABLE =
            java.util.regex.Pattern.compile(
                    "(?is)^(?:CREATE|DROP)\\s+TEMPORARY\\s+TABLE\\b");

    /**
     * Whether this is a TEMPORARY table statement. The binlog query text keeps arbitrary
     * whitespace/newlines and comments between tokens; the previous literal
     * {@code "CREATE TEMPORARY TABLE"} check missed those variants and let a session-local
     * temporary table enter the structural-DDL path, clearing tracked buffers.
     */
    static boolean isTemporaryTableDdl(String sql) {
        String statement = stripLeadingNoise(sql).trim();
        return TEMPORARY_TABLE.matcher(statement).find();
    }

    /** One identifier, quoted or plain, as the parser of a statement head needs it. */
    private static final String IDENT =
            "(?:`[^`]+`|\"[^\"]+\"|\\[[^\\]]+\\]|[A-Za-z0-9_$]+)";

    private static final java.util.regex.Pattern USE_PREFIX = java.util.regex.Pattern.compile(
            "(?is)^USE\\s+" + IDENT + "\\s*;?\\s*");

    /**
     * Storage-only ALTERs: they move/rebuild a segment or change its physical options but
     * leave the logical column layout untouched, so the target needs no DDL and filing an
     * "action required" task is pure noise (the reported example was Oracle's
     * {@code ALTER TABLE ... SHRINK SPACE CHECK}). MySQL's engine/row-format rebuilds are
     * included for the same reason.
     */
    private static final java.util.regex.Pattern STORAGE_ONLY_TABLE =
            java.util.regex.Pattern.compile("(?is)^ALTER\\s+TABLE\\s+" + IDENT
                    + "(?:\\s*\\.\\s*" + IDENT + ")?\\s+(?:"
                    + "SHRINK\\s+SPACE|MOVE(?:\\s+PARTITION\\s+" + IDENT + ")?"
                    + "|SET\\s+TABLESPACE|LOGGING|NOLOGGING|PARALLEL|NOPARALLEL"
                    + "|COMPRESS|NOCOMPRESS"
                    + "|ENABLE\\s+ROW\\s+MOVEMENT|DISABLE\\s+ROW\\s+MOVEMENT"
                    + "|ENGINE\\s*=|ROW_FORMAT\\s*=|AUTO_INCREMENT\\s*=\\s*\\d+)"
                    + ".*");

    /** Index rebuilds/reorganisations do not change a table's columns either. */
    private static final java.util.regex.Pattern STORAGE_ONLY_INDEX =
            java.util.regex.Pattern.compile("(?is)^ALTER\\s+INDEX\\s+" + IDENT
                    + "(?:\\s*\\.\\s*" + IDENT + ")?\\s+(?:"
                    + "REBUILD|REORGANIZE|COALESCE|SHRINK\\s+SPACE|SET\\s+TABLESPACE)"
                    + ".*");

    /**
     * A second ALTER clause after a comma can still change the shape
     * ({@code ENGINE=InnoDB, ADD COLUMN note}). The storage-only pattern matches the first
     * clause and then {@code .*} would swallow that tail, so a mixed ALTER must not count as
     * maintenance. MySQL requires the comma between clauses; Oracle's storage options never
     * introduce one.
     */
    private static final java.util.regex.Pattern STRUCTURAL_ALTER_CLAUSE =
            java.util.regex.Pattern.compile(
                    "(?is),\\s*(?:ADD|DROP|MODIFY|CHANGE|RENAME|ALTER|TRUNCATE)\\b");

    /**
     * Drops the leading comments and {@code USE} prefixes a statement may carry.
     *
     * <p>The binlog QUERY text keeps the comments the client sent, and a multi-statement
     * batch can prefix {@code USE db;}. Both sit in front of the head keyword, so every
     * rule anchored on {@code ^ALTER / ^RENAME / ^DROP} silently stopped matching: the
     * schema was never rewritten, the table never mapped and the clauses never read.
     *
     * <p>Versioned comments are not comments: {@code /*!NNNNN ...} (MySQL) and
     * {@code /*M!NNNNN ...} (MariaDB) wrap SQL the server actually executed. Their content
     * is unwrapped (the version guard dropped) rather than discarded, or a wrapped
     * {@code ALTER TABLE} would strip to an empty statement — filed as a structural change
     * with no table, while the schema rewrite and table mapping saw nothing at all.
     */
    static String stripLeadingNoise(String sql) {
        String statement = sql == null ? "" : sql;
        while (true) {
            statement = statement.stripLeading();
            if (statement.startsWith("/*")) {
                int open;
                boolean executable;
                if (statement.startsWith("/*!")) {
                    open = 3;
                    executable = true;
                } else if (statement.regionMatches(true, 0, "/*M!", 0, 4)) {
                    open = 4;
                    executable = true;
                } else {
                    open = 2;
                    executable = false;
                }
                int end = statement.indexOf("*/", open);
                if (end < 0) {
                    return statement;
                }
                String body = statement.substring(open, end);
                String rest = statement.substring(end + 2);
                if (!executable) {
                    statement = rest;
                    continue;
                }
                // Only the version guard is not SQL: digits, optionally led by spaces.
                int content = 0;
                while (content < body.length() && Character.isWhitespace(body.charAt(content))) {
                    content++;
                }
                while (content < body.length() && Character.isDigit(body.charAt(content))) {
                    content++;
                }
                statement = body.substring(content) + " " + rest;
                continue;
            }
            if (statement.startsWith("--") || statement.startsWith("#")) {
                int end = statement.indexOf('\n');
                if (end < 0) {
                    return statement;
                }
                statement = statement.substring(end + 1);
                continue;
            }
            // The regex engine ran on every BEGIN/SET/COMMIT Query event in the binlog;
            // only a statement actually starting with USE + whitespace can match.
            if (statement.length() > 3
                    && statement.regionMatches(true, 0, "USE", 0, 3)
                    && Character.isWhitespace(statement.charAt(3))) {
                java.util.regex.Matcher use = USE_PREFIX.matcher(statement);
                if (use.find()) {
                    statement = statement.substring(use.end());
                    continue;
                }
            }
            return stripComments(statement);
        }
    }

    /**
     * Collapses runs of unquoted whitespace to one space. The binlog Query text keeps the
     * client's formatting (newlines, tabs, spaces left around stripped inline comments) and
     * the transaction-control classifier compares keyword sequences such as
     * {@code COMMIT WORK} / {@code ROLLBACK TO SAVEPOINT}; without this a newline or an
     * inline comment between the keywords fell through to the DDL branch, where buffered
     * rows kept the position pinned and a ROLLBACK TO SAVEPOINT never restored the buffer.
     */
    static String collapseWhitespace(String sql) {
        if (sql == null || sql.isEmpty()) {
            return sql == null ? "" : sql;
        }
        StringBuilder out = new StringBuilder(sql.length());
        char quote = 0;
        boolean pendingSpace = false;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (quote != 0) {
                out.append(c);
                if (c == '\\' && quote != '`' && i + 1 < sql.length()) {
                    out.append(sql.charAt(++i));
                    continue;
                }
                if (c == quote) {
                    if (quote != '`' && i + 1 < sql.length() && sql.charAt(i + 1) == quote) {
                        out.append(sql.charAt(++i));
                        continue;
                    }
                    quote = 0;
                }
                continue;
            }
            if (c == '\'' || c == '"' || c == '`') {
                if (pendingSpace && out.length() > 0) {
                    out.append(' ');
                }
                pendingSpace = false;
                quote = c;
                out.append(c);
                continue;
            }
            if (Character.isWhitespace(c)) {
                pendingSpace = true;
                continue;
            }
            if (pendingSpace && out.length() > 0) {
                out.append(' ');
            }
            pendingSpace = false;
            out.append(c);
        }
        return out.toString();
    }

    /**
     * Removes SQL comments anywhere in a statement while leaving quoted text untouched.
     * Versioned comments ({@code /*!NNNNN ...}) are unwrapped because the server executed
     * their content. Inline comments before a clause head used to hide ADD/MODIFY/RENAME
     * from the clause classifier, so the DDL task closed without replaying the gap.
     */
    static String stripComments(String sql) {
        if (sql == null || sql.isEmpty()) {
            return sql == null ? "" : sql;
        }
        // Fast path: the overwhelming majority of statements carry no comment at all;
        // avoid allocating and copying the whole SQL into a StringBuilder.
        if (sql.indexOf("--") < 0 && sql.indexOf('#') < 0 && sql.indexOf("/*") < 0) {
            return sql;
        }
        StringBuilder out = new StringBuilder(sql.length());
        char quote = 0;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (quote != 0) {
                out.append(c);
                if (c == '\\' && quote != '`' && i + 1 < sql.length()) {
                    out.append(sql.charAt(++i));
                    continue;
                }
                if (c == quote) {
                    if (quote != '`' && i + 1 < sql.length() && sql.charAt(i + 1) == quote) {
                        out.append(sql.charAt(++i));
                        continue;
                    }
                    quote = 0;
                }
                continue;
            }
            if (c == '\'' || c == '"' || c == '`') {
                quote = c;
                out.append(c);
                continue;
            }
            if (c == '/' && i + 1 < sql.length() && sql.charAt(i + 1) == '*') {
                boolean executable = i + 2 < sql.length() && sql.charAt(i + 2) == '!'
                        || sql.regionMatches(true, i + 2, "M!", 0, 2);
                int contentStart = executable
                        ? (sql.charAt(i + 2) == '!' ? i + 3 : i + 4) : i + 2;
                int end = sql.indexOf("*/", contentStart);
                if (end < 0) {
                    out.append(sql.substring(i));
                    break;
                }
                if (executable) {
                    String body = sql.substring(contentStart, end);
                    int content = 0;
                    while (content < body.length()
                            && (Character.isWhitespace(body.charAt(content))
                                || Character.isDigit(body.charAt(content)))) {
                        content++;
                    }
                    out.append(' ').append(stripComments(body.substring(content))).append(' ');
                } else {
                    out.append(' ');
                }
                i = end + 1;
                continue;
            }
            if (c == '#' || (c == '-' && i + 1 < sql.length() && sql.charAt(i + 1) == '-'
                    && (i + 2 >= sql.length()
                        || Character.isWhitespace(sql.charAt(i + 2))))) {
                int end = sql.indexOf('\n', i);
                if (end < 0) {
                    break;
                }
                out.append(' ');
                i = end;
                continue;
            }
            out.append(c);
        }
        return out.toString();
    }

    static boolean changesTableStructure(String sql) {
        String upper = stripLeadingNoise(sql).trim().toUpperCase(Locale.ROOT);
        while (upper.endsWith(";")) {
            upper = upper.substring(0, upper.length() - 1).trim();
        }
        for (String prefix : NON_STRUCTURAL) {
            if (upper.startsWith(prefix)) {
                return false;
            }
        }
        boolean storageOnlyTable = STORAGE_ONLY_TABLE.matcher(upper).matches()
                && !STRUCTURAL_ALTER_CLAUSE.matcher(upper).find();
        return !storageOnlyTable && !STORAGE_ONLY_INDEX.matcher(upper).matches();
    }

    /** True for a {@code TRUNCATE [TABLE] ...} statement, including Oracle/DM redo shapes. */
    static boolean isTruncateTable(String sql) {
        if (sql == null) {
            return false;
        }
        String statement = stripLeadingNoise(sql).trim();
        while (statement.endsWith(";")) {
            statement = statement.substring(0, statement.length() - 1).trim();
        }
        if (statement.length() <= "TRUNCATE".length()
                || !statement.regionMatches(true, 0, "TRUNCATE", 0, 8)) {
            return false;
        }
        if (!Character.isWhitespace(statement.charAt(8))) {
            return false;
        }
        int pos = 9;
        while (pos < statement.length() && Character.isWhitespace(statement.charAt(pos))) {
            pos++;
        }
        if (pos >= statement.length()) {
            return false;
        }
        if (statement.length() - pos == 5
                && statement.regionMatches(true, pos, "TABLE", 0, 5)) {
            return false;
        }
        if (statement.length() - pos > 5
                && statement.regionMatches(true, pos, "TABLE", 0, 5)
                && Character.isWhitespace(statement.charAt(pos + 5))) {
            pos += 5;
            while (pos < statement.length() && Character.isWhitespace(statement.charAt(pos))) {
                pos++;
            }
            if (pos >= statement.length()) {
                return false;
            }
        }
        return CdcDdlTaskService.exclusivelyNamedTable(sql) != null;
    }
}
