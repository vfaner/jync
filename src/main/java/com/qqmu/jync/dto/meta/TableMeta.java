package com.qqmu.jync.dto.meta;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import lombok.Getter;
import lombok.Setter;

/** A table definition together with its columns, keys and indexes. */
@Getter
@Setter
public class TableMeta {

    private String name;

    private String schema;

    private String remarks;

    /**
     * Source table default character set (MySQL family), copied so a target table created by
     * Jync keeps the source's storage width and comparison rules. Null when the source does
     * not report one or the target is not MySQL-family.
     */
    private String charset;

    /** Source table default collation; paired with {@link #charset}. */
    private String collation;

    private List<ColumnMeta> columns = new ArrayList<>();

    /** Primary key column names in key order. Empty when the table has no PK. */
    private List<String> primaryKeys = new ArrayList<>();

    private List<IndexMeta> indexes = new ArrayList<>();

    private List<ForeignKeyMeta> foreignKeys = new ArrayList<>();

    /** Approximate row count, used to decide whether full comparison is affordable. */
    private Long approximateRowCount;

    /**
     * Oracle only: the table was created {@code WITH ROWDEPENDENCIES}, so every row carries
     * its own {@code ORA_ROWSCN} commit SCN and the pseudo-column is usable as an incremental
     * cursor. {@code false} means block-level SCNs only (too coarse to poll on), {@code null}
     * means not probed — either the source is not Oracle or the dictionary query failed.
     */
    private Boolean rowLevelScn;

    public Optional<ColumnMeta> column(String columnName) {
        return columns.stream()
                .filter(c -> c.getName().equalsIgnoreCase(columnName))
                .findFirst();
    }

    public Map<String, ColumnMeta> columnsByUpperName() {
        Map<String, ColumnMeta> map = new LinkedHashMap<>();
        for (ColumnMeta c : columns) {
            map.put(c.getName().toUpperCase(), c);
        }
        return map;
    }

    public List<String> columnNames() {
        return columns.stream().map(ColumnMeta::getName).collect(Collectors.toList());
    }

    public boolean hasPrimaryKey() {
        return primaryKeys != null && !primaryKeys.isEmpty();
    }

    /** Non-primary-key indexes, i.e. the ones worth creating as standalone indexes. */
    public List<IndexMeta> secondaryIndexes() {
        return indexes.stream().filter(i -> !i.isPrimaryKey()).collect(Collectors.toList());
    }

    /** A foreign key constraint. */
    @Getter
    @Setter
    public static class ForeignKeyMeta {
        private String name;
        private String columnName;
        /** Referenced parent table, as reported by the JDBC imported-key result. */
        private String referencedTable;
        /** Referenced parent column. */
        private String referencedColumn;
    }
}
