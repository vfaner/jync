package com.qqmu.jync.service.converter;

/**
 * Rewrites the schema qualifier of a view or routine body: {@code source.table} becomes
 * {@code target.table}.
 *
 * <p>The source dictionary spells the source schema out ({@code public.reg_record}) while the
 * target's tables are created in the project's target schema. Left untouched, the target
 * view body references a schema that does not hold the copied table and creation fails with
 * {@code relation "reg_record" does not exist}. The rewrite is product-neutral: it replaces
 * the identifier in front of a dot outside string literals and comments, and renders the
 * replacement with the target dialect's own quoting ({@code "s"}, {@code `s`} or {@code [s]}).
 *
 * <p>PostgreSQL dollar-quoted routine bodies ({@code $tag$ ... $tag$}) are code, not data,
 * and are rewritten as well; string literals and comments are never touched. A table alias
 * or CTE that happens to be named exactly like the source schema is not distinguishable from
 * a schema qualifier by this lexer and will be rewritten — an inherent limitation of a
 * text-level rewriter that does not parse the statement. A reference to a schema other than
 * the source schema is left alone — Jync only copies the project's own schema.
 */
public final class SqlSchemaRewriter {

    private SqlSchemaRewriter() {
    }

    public static String rewrite(String sql, String sourceSchema, String targetSchema,
                                 SqlDialect targetDialect) {
        return rewrite(sql, sourceSchema, targetSchema, targetDialect, false);
    }

    /**
     * @param backslashEscapes whether the source body's single-quoted literals use MySQL's
     *                         backslash escapes; those must be skipped as one unit or a
     *                         {@code \'} ends the literal early and the rest is mistaken for
     *                         code
     */
    public static String rewrite(String sql, String sourceSchema, String targetSchema,
                                 SqlDialect targetDialect, boolean backslashEscapes) {
        return rewrite(sql, sourceSchema, targetSchema, targetDialect, backslashEscapes, false);
    }

    /**
     * @param allowThreePart whether {@code database.schema.object} is valid in the source
     *                       product (SQL Server); a three-part token there is a schema, while
     *                       in PostgreSQL the middle segment is a table and must stay.
     */
    public static String rewrite(String sql, String sourceSchema, String targetSchema,
                                 SqlDialect targetDialect, boolean backslashEscapes,
                                 boolean allowThreePart) {
        if (sql == null || sql.isEmpty()
                || sourceSchema == null || sourceSchema.isBlank()
                || targetSchema == null || targetSchema.isBlank()
                || sourceSchema.equals(targetSchema)) {
            return sql;
        }
        String replacement = targetDialect == null
                ? targetSchema : targetDialect.quoteSchemaIdentifier(targetSchema);
        StringBuilder out = new StringBuilder(sql.length() + 16);
        int i = 0;
        int n = sql.length();
        while (i < n) {
            char c = sql.charAt(i);
            if (c == '\'') {
                i = copySingleQuoted(sql, i, out, backslashEscapes);
                continue;
            }
            if (c == '-' && i + 1 < n && sql.charAt(i + 1) == '-'
                    && dashCommentStarts(sql, i + 2, backslashEscapes)) {
                int end = sql.indexOf('\n', i);
                end = end < 0 ? n : end;
                out.append(sql, i, end);
                i = end;
                continue;
            }
            if (c == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
                int end = sql.indexOf("*/", i + 2);
                end = end < 0 ? n : end + 2;
                out.append(sql, i, end);
                i = end;
                continue;
            }
            if (c == '#' && backslashEscapes) {
                // MySQL's second line-comment form; the source dialect is MySQL when the
                // backslash flag is set.
                int end = sql.indexOf('\n', i);
                end = end < 0 ? n : end;
                out.append(sql, i, end);
                i = end;
                continue;
            }
            if (c == '"' || c == '`' || c == '[') {
                int end = quotedEnd(sql, i, c, backslashEscapes && c == '"');
                String token = sql.substring(i + 1, end - 1);
                if (isSchemaToken(token, sourceSchema)
                        && (allowThreePart
                            ? !precededBySourceSchema(sql, i, sourceSchema)
                            : !precededByDot(sql, i))
                        && followedByDot(sql, end)) {
                    out.append(replacement);
                } else {
                    out.append(sql, i, end);
                }
                i = end;
                continue;
            }
            // Dialect-prefixed string literals: PostgreSQL E'...' / U&'...' treat the
            // backslash as an escape, and Oracle q'[...]' / nq'...' use an alternate
            // delimiter. The plain single-quote scanner would end these early and rewrite
            // text inside the literal.
            if (c == 'q' || c == 'Q' || c == 'n' || c == 'N') {
                int qEnd = oracleQQuoteEnd(sql, i);
                if (qEnd > i) {
                    out.append(sql, i, qEnd);
                    i = qEnd;
                    continue;
                }
            }
            if ((c == 'E' || c == 'e') && i + 1 < n && sql.charAt(i + 1) == '\'') {
                out.append(c);
                i = copySingleQuoted(sql, i + 1, out, true);
                continue;
            }
            if ((c == 'U' || c == 'u') && i + 2 < n
                    && sql.charAt(i + 1) == '&' && sql.charAt(i + 2) == '\'') {
                out.append(sql, i, i + 2);
                i = copySingleQuoted(sql, i + 2, out, true);
                continue;
            }
            if (c == '$') {
                int tagEnd = dollarTagEnd(sql, i);
                if (tagEnd > 0) {
                    String tag = sql.substring(i, tagEnd);
                    int close = sql.indexOf(tag, tagEnd);
                    out.append(tag);
                    if (close < 0) {
                        out.append(sql, tagEnd, n);
                        return out.toString();
                    }
                    out.append(rewrite(sql.substring(tagEnd, close), sourceSchema,
                            targetSchema, targetDialect, backslashEscapes, allowThreePart));
                    out.append(tag);
                    i = close + tag.length();
                    continue;
                }
            }
            if (isIdentifierChar(c)) {
                int end = i + 1;
                while (end < n && isIdentifierChar(sql.charAt(end))) {
                    end++;
                }
                String token = sql.substring(i, end);
                if (isSchemaToken(token, sourceSchema)
                        && (allowThreePart
                            ? !precededBySourceSchema(sql, i, sourceSchema)
                            : !precededByDot(sql, i))
                        && followedByDot(sql, end)) {
                    out.append(replacement);
                } else {
                    out.append(token);
                }
                i = end;
                continue;
            }
            out.append(c);
            i++;
        }
        return out.toString();
    }

    /** A segment after a dot is a table/column name unless a three-part name is allowed. */
    private static boolean precededByDot(String sql, int start) {
        int i = start - 1;
        while (i >= 0 && Character.isWhitespace(sql.charAt(i))) {
            i--;
        }
        return i >= 0 && sql.charAt(i) == '.';
    }

    private static boolean isSchemaToken(String token, String sourceSchema) {
        return token != null && token.equalsIgnoreCase(sourceSchema.trim());
    }

    /**
     * A three-part name's first segment may be a database; do not also rewrite a segment
     * whose preceding segment is the source schema ({@code dbo.dbo.id}: the second dbo is a
     * table, not a schema).
     */
    private static boolean precededBySourceSchema(String sql, int start, String sourceSchema) {
        int i = start - 1;
        while (i >= 0 && Character.isWhitespace(sql.charAt(i))) {
            i--;
        }
        if (i < 0 || sql.charAt(i) != '.') {
            return false;
        }
        i--;
        while (i >= 0 && Character.isWhitespace(sql.charAt(i))) {
            i--;
        }
        int end = i + 1;
        char previous = i >= 0 ? sql.charAt(i) : '\0';
        if (previous == '"' || previous == '`' || previous == ']') {
            char open = previous == ']' ? '[' : previous;
            int openAt = sql.lastIndexOf(open, i - 1);
            if (openAt < 0) {
                return false;
            }
            return isSchemaToken(sql.substring(openAt + 1, i), sourceSchema);
        }
        while (i >= 0 && isIdentifierChar(sql.charAt(i))) {
            i--;
        }
        if (i + 1 >= end) {
            return false;
        }
        return isSchemaToken(sql.substring(i + 1, end), sourceSchema);
    }

    private static boolean followedByDot(String sql, int end) {
        int i = end;
        while (i < sql.length() && Character.isWhitespace(sql.charAt(i))) {
            i++;
        }
        return i < sql.length() && sql.charAt(i) == '.';
    }

    /**
     * MySQL starts a {@code --} comment only when the dashes are followed by whitespace or
     * a control character; elsewhere {@code a--1} is arithmetic. Other products always
     * start a comment.
     */
    private static boolean dashCommentStarts(String sql, int afterDashes,
                                             boolean mysqlCommentRules) {
        if (!mysqlCommentRules) {
            return true;
        }
        return afterDashes >= sql.length()
                || Character.isWhitespace(sql.charAt(afterDashes))
                || Character.isISOControl(sql.charAt(afterDashes));
    }

    private static boolean isIdentifierChar(char c) {
        // '#' is deliberately absent: MySQL starts a comment with it, and keeping it here
        // let "abc# comment" swallow the rest of the line as one identifier token.
        return Character.isLetterOrDigit(c) || c == '_' || c == '$' || c == '@';
    }

    /** Copies one single-quoted literal, including {@code ''} escapes; returns the next index. */
    private static int copySingleQuoted(String sql, int start, StringBuilder out,
                                        boolean backslashEscapes) {
        int i = start + 1;
        int n = sql.length();
        while (i < n) {
            char c = sql.charAt(i);
            if (backslashEscapes && c == '\\' && i + 1 < n) {
                // MySQL's default: the backslash escapes the next character, so \' does not
                // end the literal.
                i += 2;
                continue;
            }
            if (c == '\'') {
                if (i + 1 < n && sql.charAt(i + 1) == '\'') {
                    i += 2;
                    continue;
                }
                i++;
                break;
            }
            i++;
        }
        out.append(sql, start, i);
        return i;
    }

    /**
     * The index just past an Oracle {@code q'[...]'} / {@code nq'...'} literal, or -1 when
     * this position is not one. The delimiter is the character right after the opening
     * quote; brackets/parentheses/braces/angles pair with their closing form.
     */
    private static int oracleQQuoteEnd(String sql, int start) {
        int n = sql.length();
        int quote;
        char c = sql.charAt(start);
        if (c == 'q' || c == 'Q') {
            quote = start + 1;
        } else if ((c == 'n' || c == 'N') && start + 2 < n
                && (sql.charAt(start + 1) == 'q' || sql.charAt(start + 1) == 'Q')) {
            quote = start + 2;
        } else {
            return -1;
        }
        if (quote >= n || sql.charAt(quote) != '\'') {
            return -1;
        }
        int delimiter = quote + 1;
        if (delimiter >= n) {
            return n;
        }
        char open = sql.charAt(delimiter);
        char close = switch (open) {
            case '[' -> ']';
            case '{' -> '}';
            case '(' -> ')';
            case '<' -> '>';
            default -> open;
        };
        // Oracle's q-quote terminator is the delimiter followed by a quote, not the first
        // occurrence of the delimiter: q'[a] public.t]' contains a non-terminating ']'.
        int found = delimiter + 1;
        while ((found = sql.indexOf(close, found)) >= 0) {
            int end = found + 1;
            if (end < n && sql.charAt(end) == '\'') {
                return end + 1;
            }
            found++;
        }
        return n;
    }

    /**
     * The index just past a quoted identifier or (on MySQL) a double-quoted string,
     * handling the doubled-quote escape and, for MySQL, backslash escapes.
     */
    private static int quotedEnd(String sql, int start, char open,
                                 boolean backslashEscapes) {
        char close = open == '[' ? ']' : open;
        int i = start + 1;
        int n = sql.length();
        while (i < n) {
            char c = sql.charAt(i);
            if (backslashEscapes && c == '\\' && i + 1 < n) {
                i += 2;
                continue;
            }
            if (c == close) {
                if (i + 1 < n && sql.charAt(i + 1) == close) {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            i++;
        }
        return n;
    }

    /** The index just past a PostgreSQL dollar-quote opening tag, or -1. */
    private static int dollarTagEnd(String sql, int start) {
        int i = start + 1;
        int n = sql.length();
        if (i < n && sql.charAt(i) == '$') {
            return i + 1;
        }
        if (i >= n || !(Character.isLetter(sql.charAt(i)) || sql.charAt(i) == '_')) {
            return -1;
        }
        i++;
        while (i < n && (Character.isLetterOrDigit(sql.charAt(i)) || sql.charAt(i) == '_')) {
            i++;
        }
        return i < n && sql.charAt(i) == '$' ? i + 1 : -1;
    }
}
