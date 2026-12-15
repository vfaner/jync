package com.qqmu.jync.repository;

import java.util.Locale;

/**
 * Builds the LIKE pattern used by repository name searches. Computing the pattern in Java keeps
 * the query parameter a plain string on every metadata store: Hibernate binds a nullable
 * parameter inside HQL {@code lower(concat(...))} as bytea on PostgreSQL, while MySQL treats an
 * explicit {@code CAST(? AS CHAR)} with the connection collation as IMPLICIT and rejects a LIKE
 * against a table whose collation differs. A non-null parameter compared directly to
 * {@code lower(column) LIKE ?} avoids both failures.
 */
final class LikePatterns {

    private LikePatterns() {
    }

    static String contains(String value) {
        if (value == null || value.isEmpty()) {
            return "%";
        }
        return "%" + value.toLowerCase(Locale.ROOT) + "%";
    }
}
