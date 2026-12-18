package com.qqmu.jync.model;

import java.util.Locale;

/**
 * Project-level target identifier case policy for table, column and index names.
 *
 * <p>{@link #AUTO} keeps each dialect's default (Oracle/DM/YashanDB fold bare names to
 * upper case, other products keep the source spelling); {@link #KEEP} quotes the source
 * spelling; {@link #UPPER}/{@link #LOWER} convert every target identifier before quoting.
 * The target schema itself is never converted.
 */
public enum TargetIdentifierCase {

    AUTO,
    KEEP,
    UPPER,
    LOWER;

    @com.fasterxml.jackson.annotation.JsonCreator
    public static TargetIdentifierCase parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return AUTO;
        }
        String value = raw.trim().toUpperCase(Locale.ROOT);
        if ("DEFAULT".equals(value) || "INHERIT".equals(value)) {
            return AUTO;
        }
        if ("PRESERVE".equals(value)) {
            return KEEP;
        }
        for (TargetIdentifierCase mode : values()) {
            if (mode.name().equals(value)) {
                return mode;
            }
        }
        return AUTO;
    }

    /** Converts one bare identifier; {@code null} stays {@code null}. */
    public String apply(String name) {
        if (name == null) {
            return null;
        }
        return switch (this) {
            case UPPER -> name.toUpperCase(Locale.ROOT);
            case LOWER -> name.toLowerCase(Locale.ROOT);
            default -> name;
        };
    }
}
