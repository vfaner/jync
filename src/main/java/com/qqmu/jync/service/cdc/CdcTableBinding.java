package com.qqmu.jync.service.cdc;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.converter.VendorTypeMap;

import lombok.Getter;

/**
 * Everything the CDC pipeline knows about one tracked source table: metadata, per-column
 * charsets (binlog ships raw bytes in the column's own charset), the mapped target name,
 * and whether row events can be applied at all (no PK => updates/deletes cannot locate
 * the row; task book B4 keeps such tables on one-shot seeding and the UI marks them).
 */
@Getter
public final class CdcTableBinding {

    private final String database;
    private final String table;
    private final TableMeta meta;
    private final String targetTable;
    /** Column name (upper-case) -> MySQL charset name, e.g. "utf8mb4"; absent = binary/unknown. */
    private final Map<String, String> charsetByUpperColumn;
    /**
     * Column name (upper-case) -> ENUM/SET label list. The binlog only carries the ordinal
     * (ENUM) or bitmask (SET); the labels come from information_schema at binding time.
     */
    private final Map<String, CdcEnumDefinition> enumByUpperColumn;
    /** Upper-case columns whose MySQL COLUMN_TYPE says UNSIGNED (covers TINYINT(1) reported as BIT). */
    private final Set<String> unsignedByUpperColumn;
    private final boolean applicable;
    /**
     * SHA-256 over the ordered column names this binding decodes with; {@code null} when the
     * table could not be read. A binlog row image is positional, so this is the only thing
     * that can tell a later restart "the catalog is no longer the schema those rows were
     * written with" — see {@link CdcSchemaDrift}.
     */
    private final String layoutSignature;
    /**
     * {@link #columnNames()} is a per-row call on several paths, and LogMiner's redo parser
     * calls {@link #typeByColumn()} once per parsed row. Both are pure functions of
     * {@link #meta}, which is a snapshot — a layout change rebuilds the binding — so the
     * first caller pays and everyone after reuses one immutable copy.
     */
    private volatile List<String> columnNames;
    private volatile Map<String, Integer> typeByColumn;
    /**
     * Per-column decode facts in row-image order, built once: the charset, ENUM/SET labels and
     * type-name tests used to be re-resolved (each with a fresh upper-cased string) for every
     * column of every row.
     */
    private volatile List<CdcRowMapper.ColumnPlan> columnPlans;
    /** PK membership in {@link #columnPlans()} order, cached for the per-row key decoder. */
    private volatile boolean[] pkColumnFlags;
    /** Indices of PK columns in {@link #columnPlans()} order, cached for key-only reads. */
    private volatile int[] pkColumnIndexes;
    /** PK positions in {@link #rowSchema()} order (same order as {@link #pkNames()}). */
    private volatile int[] pkRowSchemaIndexes;
    /** Column index -> slot in {@link #keyRowSchema()}, or -1 for a non-key column. */
    private volatile int[] keySlotByColumn;
    /** Case-insensitive column lookup, cached: the MQ codec canonicalizes every cell. */
    private volatile Map<String, ColumnMeta> columnByUpperName;
    /** Exact column names cache; the common MQ source path is case-exact per cell. */
    private volatile Set<String> exactColumnNames;
    /** Shared deterministic row layout for compact buffered rows. */
    private volatile CompactRow.RowSchema rowSchema;
    private volatile CompactRow.RowSchema keyRowSchema;
    /** Cached {@code database.table} label for per-event/per-transaction map keys. */
    private volatile String qualifiedName;

    private CdcTableBinding(String database, String table, TableMeta meta, String targetTable,
                            Map<String, String> charsetByUpperColumn,
                            Map<String, CdcEnumDefinition> enumByUpperColumn,
                            Set<String> unsignedByUpperColumn, boolean applicable) {
        this.database = database;
        this.table = table;
        this.meta = meta;
        this.targetTable = targetTable;
        this.charsetByUpperColumn = charsetByUpperColumn;
        this.enumByUpperColumn = enumByUpperColumn;
        this.unsignedByUpperColumn = unsignedByUpperColumn;
        this.applicable = applicable;
        this.layoutSignature = layoutSignature(meta);
    }

    public static CdcTableBinding of(String database, String table, TableMeta meta,
                                     String targetTable, Map<String, String> charsetByUpperColumn) {
        return of(database, table, meta, targetTable, charsetByUpperColumn, null);
    }

    public static CdcTableBinding of(String database, String table, TableMeta meta,
                                     String targetTable, Map<String, String> charsetByUpperColumn,
                                     Map<String, CdcEnumDefinition> enumByUpperColumn) {
        return of(database, table, meta, targetTable, charsetByUpperColumn, enumByUpperColumn,
                null);
    }

    public static CdcTableBinding of(String database, String table, TableMeta meta,
                                     String targetTable, Map<String, String> charsetByUpperColumn,
                                     Map<String, CdcEnumDefinition> enumByUpperColumn,
                                     Set<String> unsignedByUpperColumn) {
        boolean applicable = meta != null && meta.hasPrimaryKey();
        return new CdcTableBinding(database, table, meta, targetTable,
                charsetByUpperColumn == null ? new LinkedHashMap<>() : charsetByUpperColumn,
                enumByUpperColumn == null ? new LinkedHashMap<>() : enumByUpperColumn,
                unsignedByUpperColumn == null ? Set.of()
                        : Collections.unmodifiableSet(new HashSet<>(unsignedByUpperColumn)),
                applicable);
    }

    /** Label definition of one ENUM/SET column; null for every other column. */
    public CdcEnumDefinition enumDefinition(String column) {
        return column == null ? null : enumByUpperColumn.get(column.toUpperCase(Locale.ROOT));
    }

    /** Ordered column names of the binding's schema snapshot; immutable and cached. */
    public List<String> columnNames() {
        List<String> names = columnNames;
        if (names == null) {
            List<String> built = new ArrayList<>(meta.getColumns().size());
            for (ColumnMeta column : meta.getColumns()) {
                built.add(column.getName());
            }
            names = List.copyOf(built);
            columnNames = names;
        }
        return names;
    }

    public List<String> pkNames() {
        return meta.getPrimaryKeys();
    }

    /** {@code database.table}, built once per binding instead of on every row event. */
    public String qualifiedName() {
        String name = qualifiedName;
        if (name == null) {
            name = database + "." + table;
            qualifiedName = name;
        }
        return name;
    }

    /** Column-order schema shared by every row of this binding. */
    CompactRow.RowSchema rowSchema() {
        CompactRow.RowSchema schema = rowSchema;
        if (schema == null) {
            // Share the parser's schema cache so a row decoded by test_decoding or
            // pgoutput/syslogical_output compares equal by identity to this binding.
            schema = PgTestDecodingParser.schemaFor(columnNames());
            rowSchema = schema;
        }
        return schema;
    }

    /** Key-column-only schema for buffered DELETE / pre-image key rows. */
    CompactRow.RowSchema keyRowSchema() {
        CompactRow.RowSchema schema = keyRowSchema;
        if (schema == null) {
            schema = PgTestDecodingParser.schemaFor(pkNames());
            keyRowSchema = schema;
        }
        return schema;
    }

    /**
     * Whether each column is part of the primary key, aligned with {@link #columnPlans()}.
     * The key decoder runs for every UPDATE before-image and DELETE row; a Set built from
     * the PK names on each call was pure allocation on the CDC hot path.
     */
    public boolean[] pkColumnFlags() {
        boolean[] flags = pkColumnFlags;
        if (flags == null) {
            Set<String> pk = new HashSet<>();
            for (String name : pkNames()) {
                if (name != null) {
                    pk.add(name.toUpperCase(Locale.ROOT));
                }
            }
            List<CdcRowMapper.ColumnPlan> plans = columnPlans();
            flags = new boolean[plans.size()];
            for (int i = 0; i < flags.length; i++) {
                String name = plans.get(i).name();
                flags[i] = name != null && pk.contains(name.toUpperCase(Locale.ROOT));
            }
            pkColumnFlags = flags;
        }
        return flags;
    }

    /** PK column positions in row-image order; lets DELETE/UPDATE-key reads skip non-key cells. */
    public int[] pkColumnIndexes() {
        int[] indexes = pkColumnIndexes;
        if (indexes == null) {
            boolean[] flags = pkColumnFlags();
            int count = 0;
            for (boolean flag : flags) {
                if (flag) {
                    count++;
                }
            }
            indexes = new int[count];
            int next = 0;
            for (int i = 0; i < flags.length; i++) {
                if (flags[i]) {
                    indexes[next++] = i;
                }
            }
            pkColumnIndexes = indexes;
        }
        return indexes;
    }

    /**
     * Schema positions of the primary-key columns, aligned with {@link #pkNames()}, for
     * direct array reads on a {@link CompactRow} built from this binding's row schema.
     */
    int[] pkRowSchemaIndexes() {
        int[] indexes = pkRowSchemaIndexes;
        if (indexes == null) {
            List<String> pks = pkNames();
            Map<String, Integer> byName = rowSchema().index;
            indexes = new int[pks.size()];
            for (int i = 0; i < indexes.length; i++) {
                Integer idx = byName.get(pks.get(i));
                indexes[i] = idx == null ? -1 : idx;
            }
            pkRowSchemaIndexes = indexes;
        }
        return indexes;
    }

    /**
     * Column-plan position -> key-row schema slot (-1 when the column is not a primary
     * key): lets the key decoder write directly into a {@link CompactRow}'s dense array
     * instead of hashing every PK column name.
     */
    int[] keySlotByColumn() {
        int[] slots = keySlotByColumn;
        if (slots == null) {
            List<CdcRowMapper.ColumnPlan> plans = columnPlans();
            slots = new int[plans.size()];
            java.util.Arrays.fill(slots, -1);
            Map<String, Integer> keyIndex = keyRowSchema().index;
            for (int column : pkColumnIndexes()) {
                CdcRowMapper.ColumnPlan plan = plans.get(column);
                if (plan == null || plan.name() == null) {
                    continue;
                }
                Integer slot = keyIndex.get(plan.name());
                if (slot != null) {
                    slots[column] = slot;
                }
            }
            keySlotByColumn = slots;
        }
        return slots;
    }

    /** Source JDBC type per column; immutable and cached. */
    public Map<String, Integer> typeByColumn() {
        Map<String, Integer> types = typeByColumn;
        if (types == null) {
            Map<String, Integer> built = new LinkedHashMap<>();
            for (ColumnMeta column : meta.getColumns()) {
                built.put(column.getName(), column.getJdbcType());
            }
            types = Collections.unmodifiableMap(built);
            typeByColumn = types;
        }
        return types;
    }

    /**
     * True when every column name in {@code row} maps to a column of this binding
     * (case-insensitive). Uses the cached upper-case column lookup instead of building a
     * fresh HashSet per event row on the MQ source hot path.
     */
    public boolean coversColumns(Map<String, Object> row) {
        if (row == null || row.isEmpty()) {
            return true;
        }
        for (String key : row.keySet()) {
            if (key == null || (!exactColumn(key) && columnByName(key) == null)) {
                return false;
            }
        }
        return true;
    }

    private boolean exactColumn(String name) {
        Set<String> exact = exactColumnNames;
        if (exact == null) {
            Set<String> built = new HashSet<>();
            if (meta != null && meta.getColumns() != null) {
                for (ColumnMeta column : meta.getColumns()) {
                    if (column != null && column.getName() != null) {
                        built.add(column.getName());
                    }
                }
            }
            exact = Set.copyOf(built);
            exactColumnNames = exact;
        }
        return exact.contains(name);
    }

    /**
     * The column metadata for a case-insensitive name, or null. The MQ codec canonicalizes
     * every cell of every row it writes; a linear scan over a wide table's columns per cell
     * made that O(columns²) per row.
     */
    public ColumnMeta columnByName(String name) {
        if (name == null || meta == null || meta.getColumns() == null) {
            return null;
        }
        Map<String, ColumnMeta> byName = columnByUpperName;
        if (byName == null) {
            Map<String, ColumnMeta> built = new HashMap<>();
            for (ColumnMeta column : meta.getColumns()) {
                if (column != null && column.getName() != null) {
                    built.putIfAbsent(column.getName().toUpperCase(Locale.ROOT), column);
                }
            }
            byName = Map.copyOf(built);
            columnByUpperName = byName;
        }
        return byName.get(name.toUpperCase(Locale.ROOT));
    }

    /**
     * Per-column decode facts in row-image order, resolved once from this snapshot.
     *
     * <p>{@link CdcRowMapper#mapRow} runs for every row of every transaction; resolving the
     * charset, the ENUM/SET labels and the JSON / char-like type tests there upper-cased the
     * column name and the type name several times per cell. A layout change rebuilds the
     * binding, so the plan cannot outlive the schema it describes.
     */
    public List<CdcRowMapper.ColumnPlan> columnPlans() {
        List<CdcRowMapper.ColumnPlan> plans = columnPlans;
        if (plans == null) {
            List<ColumnMeta> columns = meta == null || meta.getColumns() == null
                    ? List.of() : meta.getColumns();
            List<CdcRowMapper.ColumnPlan> built = new ArrayList<>(columns.size());
            for (ColumnMeta column : columns) {
                String name = column.getName();
                String upper = name == null ? "" : name.toUpperCase(Locale.ROOT);
                String charsetName = charsetByUpperColumn.get(upper);
                boolean unsigned = unsignedByUpperColumn.contains(upper)
                        || CdcRowMapper.isMysqlUnsignedInteger(column);
                built.add(new CdcRowMapper.ColumnPlan(column, charsetName,
                        CdcRowMapper.resolveCharset(charsetName, column),
                        enumByUpperColumn.get(upper),
                        CdcRowMapper.isJsonType(column.getTypeName()),
                        CdcRowMapper.isCharLikeType(column.getJdbcType(), column.getTypeName()),
                        CdcRowMapper.isMysqlYear(column.getTypeName()),
                        CdcRowMapper.isMysqlDatetime(column.getTypeName()),
                        unsigned,
                        unsigned ? CdcRowMapper.unsignedKind(column.getTypeName()) : 0));
            }
            plans = List.copyOf(built);
            columnPlans = plans;
        }
        return plans;
    }

    /**
     * Bind types as the target dialect wants them. A source type is not always the target's
     * bind type: a vendor code (SQL Server -157 {@code geometry}) is not a code every
     * target driver accepts in {@code setNull}, and Oracle renders a text LOB placeholder
     * as CLOB so nulls carry a type the driver accepts and large values leave the LONG
     * path. Canonicalize the vendor type first, then map it for the target.
     */
    public Map<String, Integer> typeByColumn(SqlDialect targetDialect,
                                             DatabaseType sourceType) {
        Map<String, Integer> types = new LinkedHashMap<>();
        for (ColumnMeta column : meta.getColumns()) {
            int canonical = VendorTypeMap.bindType(sourceType, column.getJdbcType(),
                    column.getTypeName());
            // Width/vendor refinements (BIT(n>1), YEAR, BIGINT UNSIGNED) must precede the
            // target-dialect mapping, exactly as the full load does. Without this CDC
            // bound BIT as a boolean and lost/wrong-typed the value.
            int effective = VendorTypeMap.effectiveBindType(sourceType, canonical,
                    column.getTypeName(), column.getSize());
            types.put(column.getName(),
                    targetDialect.bindJdbcType(column, sourceType, effective));
        }
        return types;
    }

    /**
     * Target-dialect DDL declaration per column, mirroring {@link #typeByColumn}. Dialects
     * whose native upsert needs typed parameter markers (DB2 MERGE: untyped markers are
     * re-resolved across the ON / UPDATE / INSERT contexts and disagree, SQL0418 / 42610)
     * wrap each placeholder in {@code CAST(? AS <declaration>)}. Columns the dialect maps
     * to nothing castable are simply absent from the map and keep an untyped marker.
     */
    public Map<String, String> declarationByColumn(SqlDialect targetDialect,
                                                   DatabaseType sourceType) {
        Map<String, String> declarations = new LinkedHashMap<>();
        for (ColumnMeta column : meta.getColumns()) {
            String mapped = targetDialect.mapType(column, sourceType);
            String castable = mapped == null ? null : targetDialect.castType(mapped);
            if (castable != null) {
                declarations.put(column.getName(), castable);
            }
        }
        return declarations;
    }

    /**
     * Fingerprint of the ordered column list, case-folded (MySQL column names are
     * case-insensitive). Names only on purpose: a type change does not move a positional
     * value into another column, while add / drop / rename / reorder all change the ordered
     * name list. Null when the table has no metadata.
     */
    public static String layoutSignature(TableMeta meta) {
        if (meta == null || meta.getColumns() == null) {
            return null;
        }
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by every Java runtime", e);
        }
        for (ColumnMeta column : meta.getColumns()) {
            String name = column == null || column.getName() == null
                    ? "" : column.getName().toUpperCase(Locale.ROOT);
            digest.update(name.getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0);
        }
        return hex(digest.digest());
    }

    private static String hex(byte[] bytes) {
        char[] out = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            out[i * 2] = Character.forDigit((bytes[i] >> 4) & 0xF, 16);
            out[i * 2 + 1] = Character.forDigit(bytes[i] & 0xF, 16);
        }
        return new String(out);
    }
}
