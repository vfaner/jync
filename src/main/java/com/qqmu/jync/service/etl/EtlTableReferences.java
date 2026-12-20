package com.qqmu.jync.service.etl;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Whether an ETL source query reads the table the task writes.
 *
 * <p>That overlap — not "same database" — is what actually loops: a run that reads the table
 * it overwrites deletes its own input, and an append/upsert task re-reads rows it just wrote.
 * Two different tables in one database are a legitimate direction (清洗旧表写新表), so the
 * same-endpoint guard asks this question instead of refusing the whole run.
 *
 * <p>The match is lexical on purpose: no SQL parser is bundled, and the safe direction of an
 * error is "reject and let the operator rename the target". Comments and single-quoted string
 * literals are stripped first so a literal in the SELECT list cannot trigger a refusal, and
 * double-quoted identifiers are kept because they may be the table itself.
 */
final class EtlTableReferences {

    private EtlTableReferences() {
    }

    static boolean reads(String sql, String targetTable) {
        return reads(sql, targetTable, com.qqmu.jync.model.DatabaseType.DialectFamily.MYSQL);
    }

    /**
     * Family-aware form used by the save/precheck/run guards. Backslash escapes and {@code #}
     * line comments belong to MySQL syntax; treating them as such in PostgreSQL/Oracle/SQL
     * Server lets a trailing backslash or an apostrophe inside a comment swallow the rest of
     * the statement and hide the target table from the overlap check.
     */
    static boolean reads(String sql, String targetTable,
                         com.qqmu.jync.model.DatabaseType.DialectFamily family) {
        if (sql == null || sql.isBlank() || targetTable == null || targetTable.isBlank()) {
            return false;
        }
        String clean = stripLiteralsAndComments(sql, family);
        for (String candidate : candidates(targetTable)) {
            if (Pattern.compile("(?i)(?<![A-Za-z0-9_$#])" + Pattern.quote(candidate)
                    + "(?![A-Za-z0-9_$#])").matcher(clean).find()) {
                return true;
            }
        }
        return false;
    }

    /** The qualified name and its bare last segment: {@code S.NEW_TABLE} vs {@code NEW_TABLE}. */
    private static List<String> candidates(String table) {
        String unquoted = table.replace("\"", "").replace("`", "")
                .replace("[", "").replace("]", "").trim();
        List<String> out = new ArrayList<>(2);
        out.add(unquoted);
        int dot = unquoted.lastIndexOf('.');
        if (dot > 0 && dot < unquoted.length() - 1) {
            out.add(unquoted.substring(dot + 1));
        }
        return out;
    }

    private static String stripLiteralsAndComments(String sql,
                                                    com.qqmu.jync.model.DatabaseType.DialectFamily family) {
        boolean mysql = family == null
                || family == com.qqmu.jync.model.DatabaseType.DialectFamily.MYSQL;
        StringBuilder out = new StringBuilder(sql.length());
        int i = 0;
        int n = sql.length();
        while (i < n) {
            char c = sql.charAt(i);
            if (c == '\'') {
                // '...': '' is the SQL escape everywhere; \' is a MySQL default-mode escape.
                // Applying the MySQL rule to every family let a PostgreSQL literal ending in
                // a backslash swallow the rest of the query (including the target table).
                i++;
                while (i < n) {
                    char d = sql.charAt(i);
                    if (mysql && d == '\\' && i + 1 < n) {
                        i += 2;
                        continue;
                    }
                    if (d == '\'') {
                        if (i + 1 < n && sql.charAt(i + 1) == '\'') {
                            i += 2;
                            continue;
                        }
                        i++;
                        break;
                    }
                    i++;
                }
                out.append(' ');
            } else if (c == '"') {
                // Double quotes are identifiers in standard SQL and string literals in MySQL
                // default mode. The span is copied verbatim so `"NEW_ORDERS"` still matches,
                // but nothing inside it can open a single-quote literal — `"it's"` no longer
                // swallows the rest of the query.
                out.append(c);
                i++;
                while (i < n) {
                    char d = sql.charAt(i);
                    if (mysql && d == '\\' && i + 1 < n) {
                        out.append(d).append(sql.charAt(i + 1));
                        i += 2;
                        continue;
                    }
                    out.append(d);
                    i++;
                    if (d == '"') {
                        if (i < n && sql.charAt(i) == '"') {
                            out.append('"');
                            i++;
                            continue;
                        }
                        break;
                    }
                }
                out.append(' ');
            } else if (c == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
                while (i < n && sql.charAt(i) != '\n') {
                    i++;
                }
                out.append(' ');
            } else if (mysql && c == '#') {
                while (i < n && sql.charAt(i) != '\n') {
                    i++;
                }
                out.append(' ');
            } else if (c == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
                i += 2;
                while (i + 1 < n && !(sql.charAt(i) == '*' && sql.charAt(i + 1) == '/')) {
                    i++;
                }
                i = Math.min(n, i + 2);
                out.append(' ');
            } else {
                out.append(c);
                i++;
            }
        }
        return out.toString();
    }
}
