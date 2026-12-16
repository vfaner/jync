package com.qqmu.jync.service.cdc;

/**
 * Encodes and compares MySQL binlog positions for per-table baseline replay floors.
 *
 * <p>Positions are stored as {@code <file>:<pos>}. File names are compared numerically
 * over their trailing digit run when both share a prefix, so {@code mysql-bin.000009 <
 * mysql-bin.000010} and {@code binlog.9 < binlog.10} both hold; anything else falls back
 * to a case-insensitive lexical comparison.
 */
final class CdcBinlogPositions {

    private CdcBinlogPositions() {
    }

    static String encode(String file, long position) {
        return (file == null ? "" : file.trim()) + ":" + position;
    }

    /** True when {@code file}:{@code position} is at or before the encoded anchor. */
    static boolean atOrBefore(String file, long position, String anchor) {
        if (file == null || file.isBlank() || anchor == null || anchor.isBlank()) {
            return false;
        }
        int colon = anchor.lastIndexOf(':');
        if (colon <= 0 || colon + 1 >= anchor.length()) {
            return false;
        }
        String anchorFile = anchor.substring(0, colon).trim();
        long anchorPos;
        try {
            anchorPos = Long.parseLong(anchor.substring(colon + 1).trim());
        } catch (NumberFormatException invalid) {
            return false;
        }
        int fileCmp = compareFile(file.trim(), anchorFile);
        if (fileCmp != 0) {
            return fileCmp < 0;
        }
        return position <= anchorPos;
    }

    static int compareFile(String left, String right) {
        if (left.equals(right)) {
            return 0;
        }
        int leftDigits = trailingDigitsStart(left);
        int rightDigits = trailingDigitsStart(right);
        if (leftDigits >= 0 && rightDigits >= 0) {
            String leftPrefix = left.substring(0, leftDigits);
            String rightPrefix = right.substring(0, rightDigits);
            if (leftPrefix.equals(rightPrefix)) {
                try {
                    long leftNumber = Long.parseLong(left.substring(leftDigits));
                    long rightNumber = Long.parseLong(right.substring(rightDigits));
                    return Long.compare(leftNumber, rightNumber);
                } catch (NumberFormatException ignored) {
                    // Overflow / non-numeric suffix: lexical comparison below.
                }
            }
        }
        return left.compareToIgnoreCase(right);
    }

    private static int trailingDigitsStart(String value) {
        int i = value.length();
        while (i > 0 && Character.isDigit(value.charAt(i - 1))) {
            i--;
        }
        return i == value.length() ? -1 : i;
    }
}
