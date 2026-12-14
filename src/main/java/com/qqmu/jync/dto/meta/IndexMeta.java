package com.qqmu.jync.dto.meta;

import java.util.ArrayList;
import java.util.List;

import lombok.Getter;
import lombok.Setter;

/** An index definition, normalized across products. */
@Getter
@Setter
public class IndexMeta {

    private String name;

    private String tableName;

    private boolean unique;

    /** Column names in index order. */
    private List<String> columns = new ArrayList<>();

    /** True when this index backs the primary key and must not be created separately. */
    private boolean primaryKey;

    /**
     * PostgreSQL-family partial-index predicate ({@code WHERE ...}), or null. JDBC
     * {@code getIndexInfo} does not expose it; without it a source partial unique index would
     * be recreated on the target as a full unique index, rejecting rows the source allows.
     */
    private String predicate;

    /** True when at least one key is an expression, so columns alone cannot recreate it. */
    private boolean expression;

    /**
     * True when the source has a filtered/partial index but its definition was not visible
     * to the sync account. Creating it as a plain index could over-constrain the target, so
     * it is skipped rather than guessed.
     */
    private boolean definitionUnavailable;

    public String signature() {
        // Only append the new index properties when they carry information. Including
        // "null|false|false" for every ordinary index would change every stored signature
        // on upgrade and make the detector drop/recreate every index once for no reason.
        List<String> parts = new ArrayList<>(3);
        parts.add(String.valueOf(name).toUpperCase());
        parts.add(String.valueOf(unique));
        parts.add(String.join(",", columns).toUpperCase());
        if (predicate != null && !predicate.isBlank()) {
            parts.add("predicate=" + predicate);
        }
        if (expression) {
            parts.add("expression");
        }
        if (definitionUnavailable) {
            parts.add("definition-unavailable");
        }
        return String.join("|", parts);
    }

    @Override
    public String toString() {
        return (unique ? "UNIQUE " : "") + "INDEX " + name + " (" + String.join(", ", columns) + ")";
    }
}
