package com.qqmu.jync.util;

import java.util.Locale;

/**
 * Recognises driver wording that means the JDBC connection (or a statement on it) was closed
 * underneath the caller — the database's idle timeout, a pool recycling the handle, or a
 * proxy/network reset.
 *
 * <p>The wording alone gives an operator nothing to act on, so the alert and change-log
 * renderers append a short remedy. Matching stays deliberately narrow: only messages that
 * unambiguously describe a closed handle, never a generic "connection error" that a
 * configuration fault could also produce.
 */
public final class DatabaseConnectionErrors {

    private static final String[] CLOSED_HANDLE_MARKERS = {
            // MySQL Connector/J (Statement.AlreadyClosed / Connection.2)
            "no operations allowed after statement closed",
            "no operations allowed after connection closed",
            // HikariCP / generic pool proxies
            "connection is closed",
            "connection has been closed",
            "statement is closed"
    };

    private DatabaseConnectionErrors() {
    }

    /** Whether the text names a connection or statement the caller found already closed. */
    public static boolean matches(String text) {
        if (text == null || text.isEmpty()) {
            return false;
        }
        String lower = text.toLowerCase(Locale.ROOT);
        for (String marker : CLOSED_HANDLE_MARKERS) {
            if (lower.contains(marker)) {
                return true;
            }
        }
        return false;
    }
}
