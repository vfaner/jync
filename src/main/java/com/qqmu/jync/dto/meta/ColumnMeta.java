package com.qqmu.jync.dto.meta;

import lombok.Getter;
import lombok.Setter;

/** A column definition, normalized across products. */
@Getter
@Setter
public class ColumnMeta {

    private String name;

    /** Product-specific type name as reported by the driver, e.g. {@code VARCHAR}. */
    private String typeName;

    /**
     * The vendor's full declaration when the JDBC metadata loses information, e.g. MySQL's
     * {@code enum('red','green')} / {@code set('a','b')} from {@code information_schema}.
     * Read and used only for same-family DDL rendering; never part of {@link #signature()}.
     */
    private String typeDeclaration;

    /** {@link java.sql.Types} constant. */
    private int jdbcType;

    private Integer size;

    private Integer decimalDigits;

    /**
     * {@code CHAR} when the source declares character length semantics (Oracle
     * {@code VARCHAR2(50 CHAR)}, CHAR_OCTET_LENGTH > COLUMN_SIZE). Null/other means byte
     * semantics or a product where the distinction does not exist.
     */
    private String lengthSemantics;

    private boolean nullable = true;

    private String defaultValue;

    private boolean autoIncrement;

    /**
     * True when the source catalog reports a computed/generated column. SQL Server CDC
     * change tables include computed columns but store NULL in every change row, so the
     * CDC binding drops them while the full-load path keeps them. Other readers leave this
     * false.
     */
    private boolean generated;

    private String remarks;

    /**
     * Source column character set and collation (MySQL family only). Kept so a same-family
     * target inherits column-level overrides too: a {@code _bin} unique column copied as the
     * table's case-insensitive default would silently merge rows under MySQL's
     * {@code ON DUPLICATE KEY UPDATE}. Null for non-character columns and other products.
     */
    private String charset;
    private String collation;

    /** 1-based position in the table. */
    private int ordinalPosition;

    /** True when the column takes part in the primary key. */
    private boolean primaryKey;

    /**
     * Signature used for structural diffing. Deliberately excludes
     * {@link #ordinalPosition} and {@link #remarks} so that a comment edit or a
     * column reorder does not trigger a spurious ALTER.
     */
    public String signature() {
        return String.join("|",
                String.valueOf(name).toUpperCase(),
                String.valueOf(typeName).toUpperCase(),
                String.valueOf(size),
                String.valueOf(decimalDigits),
                String.valueOf(nullable),
                String.valueOf(defaultValue),
                String.valueOf(autoIncrement));
    }

    /**
     * Whether {@link #typeName} is a MySQL-family character type that can carry a column
     * charset/collation override. Shared by metadata reading and DDL generation so the two
     * sides cannot drift.
     */
    public boolean isCharacterType() {
        if (typeName == null) {
            return false;
        }
        String type = typeName.toUpperCase(java.util.Locale.ROOT);
        return type.startsWith("CHAR") || type.startsWith("VARCHAR")
                || type.startsWith("NCHAR") || type.startsWith("NVARCHAR")
                || type.startsWith("TINYTEXT") || type.startsWith("TEXT")
                || type.startsWith("MEDIUMTEXT") || type.startsWith("LONGTEXT")
                || type.startsWith("ENUM") || type.startsWith("SET");
    }

    @Override
    public String toString() {
        return name + " " + typeName + (size != null && size > 0 ? "(" + size + ")" : "");
    }
}
