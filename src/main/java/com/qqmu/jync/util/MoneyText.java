package com.qqmu.jync.util;

import java.math.BigDecimal;

/**
 * Parses the localized text form of a {@code money} value.
 *
 * <p>PostgreSQL prints money according to {@code lc_monetary}: {@code $1,234.56} or
 * {@code 1.234,56 €}, with parentheses for negatives. The decimal point is the LAST
 * {@code '.'} or {@code ','} in the value and every earlier separator is thousands
 * grouping, which resolves both conventions without consulting the JVM locale. money
 * always carries its fraction digits, so a trailing separator is never a group marker.
 *
 * <p>Shared by the CDC literal parser and the full-load reader: before this, the full load
 * asked {@code getBigDecimal} for a money column, and pgjdbc could not parse the grouped
 * text, so any value at or above 1000 failed the table.
 */
public final class MoneyText {

    private MoneyText() {
    }

    /**
     * @throws NumberFormatException when the text carries no digits or is not a number
     */
    public static BigDecimal parse(String raw) {
        String body = raw.trim();
        boolean negative = body.startsWith("(") && body.endsWith(")");
        if (negative) {
            body = body.substring(1, body.length() - 1);
        }

        int lastSeparator = -1;
        for (int i = 0; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c == '.' || c == ',') {
                lastSeparator = i;
            }
        }

        StringBuilder numeric = new StringBuilder(body.length());
        for (int i = 0; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c >= '0' && c <= '9') {
                numeric.append(c);
            } else if (c == '-') {
                negative = true;
            } else if (i == lastSeparator) {
                numeric.append('.');
            }
        }
        BigDecimal value = new BigDecimal(numeric.toString());
        return negative ? value.negate() : value;
    }
}
