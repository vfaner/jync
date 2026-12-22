package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.sync.ColumnCleanser;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.util.CollectionUtil;
import com.qqmu.jync.util.TargetTableVerifier;

/**
 * Per-run cache of the source-layout-dependent half of a CDC write: the upsert statement,
 * its bind order, the column-to-JDBC-type map, DDL declarations, the emulated
 * update/insert pair, the delete-by-PK statement, and the table's column cleanser.
 *
 * <p>Every one of those is a pure function of the binding (column layout and primary key),
 * the target dialect and the run's configuration, yet before this cache each committed
 * source transaction rebuilt all of them: SQL string assembly, vendor type mapping and
 * column-rule regex compilation repeated once per transaction. A busy stream commits
 * thousands of transactions a second, so that rebuild was a measurable share of the apply
 * thread's work.
 *
 * <p>Scope is one consumer run — the cache is owned by
 * {@link CdcTargetTransactionFactory}, which lives exactly as long as the run. A DDL
 * rebuilds the binding ({@link CdcTableMetaSupplier#invalidate}), and the upsert plan is
 * keyed by binding identity plus the exact column list written: a new layout, a changed
 * primary key (which does not move the layout signature) and the column projection
 * switching on each get their own plan instead of a stale one. Correctness never rides on
 * eviction: a miss simply rebuilds.
 */
final class CdcWritePlanCache {

    /**
     * Bound on plans a pathological DDL loop may accumulate. Clearing is safe — the next
     * transaction rebuilds — and this stream should never get near it. Sized well above the
     * largest supported project (one upsert + one delete plan per table, plus projected
     * variants) so a 500-table project does not clear the cache while it is still filling.
     */
    private static final int MAX_PLANS = 2048;

    private final SyncContext ctx;
    private final Map<UpsertKey, UpsertPlan> upsertPlans = new ConcurrentHashMap<>();
    /** Partial-update statement per binding + exact present column set. */
    private final Map<UpsertKey, UpdatePlan> updatePlans = new ConcurrentHashMap<>();
    /** Keyed by binding identity: a rebuilt binding (DDL, type change) is a new key. */
    private final Map<CdcTableBinding, DeletePlan> deletePlans = new ConcurrentHashMap<>();
    private final Map<String, ColumnCleanser> cleansers = new ConcurrentHashMap<>();
    private final Object planLock = new Object();

    CdcWritePlanCache(SyncContext ctx) {
        this.ctx = ctx;
    }

    /** Column rules for one source table, compiled once per run. */
    ColumnCleanser cleanser(String table) {
        if (table == null) {
            return ColumnCleanser.forTable(ctx.getConfig(), null);
        }
        return cleansers.computeIfAbsent(table,
                name -> ColumnCleanser.forTable(ctx.getConfig(), name));
    }

    /** The upsert plan for this binding and the (possibly projected) column list. */
    UpsertPlan upsertPlan(CdcTableBinding binding, List<String> columns, Connection targetConn) {
        UpsertKey key = new UpsertKey(binding, columns);
        UpsertPlan plan = upsertPlans.get(key);
        if (plan != null) {
            return plan;
        }
        synchronized (planLock) {
            plan = upsertPlans.get(key);
            if (plan == null) {
                if (upsertPlans.size() >= MAX_PLANS) {
                    upsertPlans.clear();
                }
                plan = buildUpsertPlan(binding, columns, targetConn);
                upsertPlans.put(key, plan);
            }
            return plan;
        }
    }

    /**
     * Drops every plan. Called when a write proves the target's shape changed under us (a
     * generated column was added, for one) so the replay rebuilds from fresh metadata
     * instead of reusing a cached write list that names the new column.
     */
    void invalidateAll() {
        synchronized (planLock) {
            upsertPlans.clear();
            updatePlans.clear();
            deletePlans.clear();
        }
    }

    /**
     * The UPDATE-by-PK plan for one partial-update column set. Partial updates (unchanged
     * TOAST columns) are rare per row but can repeat across every transaction of a hot
     * table; building the SQL string and bind order for each group was pure per-transaction
     * work. Returns null when only key columns are present (no usable UPDATE).
     */
    UpdatePlan updatePlan(CdcTableBinding binding, List<String> present,
                          List<String> pkColumns, Map<String, Integer> types) {
        return updatePlan(binding, present, pkColumns, types, Set.of());
    }

    UpdatePlan updatePlan(CdcTableBinding binding, List<String> present,
                          List<String> pkColumns, Map<String, Integer> types,
                          Set<String> blobColumns) {
        UpsertKey key = new UpsertKey(binding, present);
        UpdatePlan plan = updatePlans.get(key);
        if (plan != null) {
            return plan;
        }
        SqlDialect dialect = ctx.getTargetDialect();
        String sql = dialect.getUpdateByPkSql(ctx.getTargetSchema(), binding.getTargetTable(),
                present, pkColumns, false);
        if (sql == null) {
            return null;
        }
        synchronized (planLock) {
            UpdatePlan cached = updatePlans.get(key);
            if (cached != null) {
                return cached;
            }
            if (updatePlans.size() >= MAX_PLANS) {
                updatePlans.clear();
            }
            List<String> order = new ArrayList<>(present.size());
            for (String column : present) {
                if (!CollectionUtil.containsIgnoreCase(pkColumns, column)) {
                    order.add(column);
                }
            }
            order.addAll(pkColumns);
            List<String> bindOrder = List.copyOf(order);
            CompactRow.RowSchema rowSchema = binding.rowSchema();
            UpdatePlan built = new UpdatePlan(sql, bindOrder, rowSchema,
                    bindTypes(bindOrder, types), bindIndexes(rowSchema, bindOrder),
                    blobTargets(bindOrder, blobColumns));
            updatePlans.put(key, built);
            return built;
        }
    }

    /** The delete-by-PK plan for this binding. */
    DeletePlan deletePlan(CdcTableBinding binding, Connection targetConn) {
        DeletePlan plan = deletePlans.get(binding);
        if (plan != null) {
            return plan;
        }
        synchronized (planLock) {
            plan = deletePlans.get(binding);
            if (plan != null) {
                return plan;
            }
            if (deletePlans.size() >= MAX_PLANS) {
                deletePlans.clear();
            }
            plan = buildDeletePlan(binding, targetConn);
            deletePlans.put(binding, plan);
            return plan;
        }
    }

    private UpsertPlan buildUpsertPlan(CdcTableBinding binding, List<String> columns,
                                       Connection targetConn) {
        SqlDialect dialect = ctx.getTargetDialect();
        List<String> kept = keepWritable(binding, columns, targetConn);
        List<String> pkColumns = List.copyOf(binding.pkNames());
        Map<String, Integer> types = new LinkedHashMap<>(binding.typeByColumn(
                dialect, ctx.effectiveSourceType()));
        upgradeUnicodeBinds(types, binding, targetConn);
        Set<String> blobColumns = blobColumns(binding, targetConn);
        boolean identityInsert = needsIdentityInsert(binding, dialect, targetConn);
        boolean genericEmulation = dialect instanceof GenericSqlDialect generic
                && !generic.supportsNativeUpsert();
        // openGauss/GaussDB cannot assign a key column in ON DUPLICATE KEY UPDATE, so a
        // table whose columns are all key has no valid native form.
        boolean keyOnlyEmulation = dialect.emulatesKeyOnlyUpsert()
                && !pkColumns.isEmpty() && pkColumns.size() == kept.size()
                && pkColumns.stream().allMatch(pk ->
                        CollectionUtil.containsIgnoreCase(kept, pk));
        if (!pkColumns.isEmpty() && (genericEmulation || keyOnlyEmulation)) {
            return emulated(dialect, binding, kept, pkColumns, types, blobColumns,
                    identityInsert);
        }
        Map<String, String> declarations = immutable(binding.declarationByColumn(
                dialect, ctx.effectiveSourceType()));
        String sql = dialect.getUpsertSql(ctx.getTargetSchema(), binding.getTargetTable(),
                kept, pkColumns, types, false, declarations);
        List<String> bindOrder = List.copyOf(dialect.upsertBindOrder(kept, pkColumns));
        return new UpsertPlan(binding, binding.getTargetTable(), kept, pkColumns, types,
                blobColumns, sql, bindOrder, false, null, List.of(), identityInsert);
    }

    /**
     * Whether this table needs {@code SET IDENTITY_INSERT ON} around the upsert. Only a
     * dialect that publishes the statement (SQL Server) and a target identity column can
     * need it; everything else answers false without a catalog read.
     */
    private boolean needsIdentityInsert(CdcTableBinding binding, SqlDialect dialect,
                                        Connection targetConn) {
        if (ctx.getTargetConfig() == null
                || dialect.getSetIdentityInsertSql(ctx.getTargetSchema(),
                        binding.getTargetTable(), true) == null) {
            return false;
        }
        try {
            return TargetTableVerifier.hasAutoIncrementColumn(targetConn,
                    ctx.getTargetSchema(), binding.getTargetTable(),
                    ctx.getTargetConfig().effectiveType(),
                    ctx.targetPreservesIdentifierCase(binding.getTargetTable()));
        } catch (SQLException | RuntimeException e) {
            return false;   // unknown: keep the old behaviour (the write reports 544)
        }
    }

    /**
     * The source columns that may be named in the target's INSERT/UPDATE. A target column
     * the catalog marks generated/computed rejects every write (PostgreSQL "cannot insert a
     * non-DEFAULT value", MySQL 3105, SQL Server 271, Oracle ORA-54013); omitting it lets the
     * target compute the value and keeps the stream alive. Primary-key columns are never
     * dropped: the upsert would lose its match target, so the existing hard error stays.
     */
    private List<String> keepWritable(CdcTableBinding binding, List<String> columns,
                                      Connection targetConn) {
        if (ctx.getTargetConfig() == null || columns.isEmpty()) {
            return List.copyOf(columns);
        }
        Set<String> generated;
        try {
            generated = TargetTableVerifier.generatedColumnsByUpperName(targetConn,
                    ctx.getTargetSchema(), binding.getTargetTable(),
                    ctx.getTargetConfig().effectiveType(),
                    ctx.targetPreservesIdentifierCase(binding.getTargetTable()));
        } catch (SQLException | RuntimeException e) {
            return List.copyOf(columns);
        }
        if (generated.isEmpty()) {
            return List.copyOf(columns);
        }
        Set<String> keys = new java.util.HashSet<>();
        for (String pk : binding.pkNames()) {
            keys.add(pk.toUpperCase(Locale.ROOT));
        }
        List<String> kept = new ArrayList<>(columns.size());
        for (String column : columns) {
            String upper = column.toUpperCase(Locale.ROOT);
            if (generated.contains(upper) && !keys.contains(upper)) {
                continue;
            }
            kept.add(column);
        }
        return kept.isEmpty() ? List.copyOf(columns) : List.copyOf(kept);
    }

    /**
     * SQL Server presets bind strings as varchar ({@code sendStringParametersAsUnicode=
     * false}) so varchar predicates stay index-seekable; a String bound that way into an
     * NVARCHAR column is encoded in the database codepage and loses Chinese/emoji. The full
     * load already names the target column's type explicitly; CDC derived its bind types
     * from the source metadata alone, so the same text that was written correctly by the
     * baseline came back as {@code ?} through the stream. Map text-ish bind types onto
     * NVARCHAR/NCHAR where the target catalog says so — one metadata read per plan, and
     * the plan is cached for the run.
     */
    private void upgradeUnicodeBinds(Map<String, Integer> types, CdcTableBinding binding,
                                     Connection targetConn) {
        if (ctx.getTargetConfig() == null
                || ctx.getTargetConfig().effectiveType() != DatabaseType.SQLSERVER) {
            return;
        }
        Map<String, String> targetTypes;
        try {
            targetTypes = TargetTableVerifier.columnTypeNamesByUpperName(targetConn,
                    ctx.getTargetSchema(), binding.getTargetTable(),
                    ctx.getTargetConfig().effectiveType(), false);
        } catch (SQLException | RuntimeException e) {
            return;                       // metadata unreadable: keep the default binds
        }
        if (targetTypes.isEmpty()) {
            return;
        }
        for (Map.Entry<String, Integer> entry : types.entrySet()) {
            if (!isTextBindType(entry.getValue())) {
                continue;
            }
            String declared = targetTypes.get(
                    entry.getKey().toUpperCase(Locale.ROOT));
            if (declared == null) {
                continue;
            }
            String name = declared.trim().toUpperCase(Locale.ROOT);
            int paren = name.indexOf('(');
            if (paren > 0) {
                name = name.substring(0, paren).trim();
            }
            if ("NVARCHAR".equals(name) || "NCHAR".equals(name)
                    || "NTEXT".equals(name)) {
                entry.setValue(Types.NVARCHAR);
            }
        }
    }

    /**
     * Text-borne bind types, including the generic OTHER/ARRAY a PostgreSQL enum, uuid or
     * array arrives as (their value is a String, and the target column is NVARCHAR).
     */
    private static boolean isTextBindType(Integer type) {
        if (type == null) {
            return false;
        }
        switch (type) {
            case Types.CHAR:
            case Types.VARCHAR:
            case Types.LONGVARCHAR:
            case Types.CLOB:
            case Types.NCHAR:
            case Types.NVARCHAR:
            case Types.LONGNVARCHAR:
            case Types.NCLOB:
            case Types.OTHER:
            case Types.ARRAY:
                return true;
            default:
                return false;
        }
    }

    /**
     * The target columns the catalog declares as the A-compatibility {@code blob} type.
     *
     * <p>Read once per binding per run (the plan cache is the natural home): the answer is a
     * function of the binding's layout, and a DDL rebuilds the binding — and therefore this
     * plan — with a fresh lookup. Only dialects whose driver splits blob from bytea ask, and
     * only tables that actually carry a binary column pay for the catalog query.
     */
    private Set<String> blobColumns(CdcTableBinding binding, Connection targetConn) {
        SqlDialect dialect = ctx.getTargetDialect();
        if (dialect == null || !dialect.bindsACompatibilityBlobColumns()
                || !hasBinaryColumn(binding)) {
            return Set.of();
        }
        try {
            return TargetTableVerifier.aCompatibilityBlobColumns(targetConn,
                    ctx.getTargetSchema(), binding.getTargetTable(), ctx.getTargetType(),
                    ctx.targetPreservesIdentifierCase(binding.getTargetTable()));
        } catch (SQLException | RuntimeException e) {
            // Metadata must never stop the stream: an unreadable catalog keeps the bytea
            // bind, which is what previous releases did.
            return Set.of();
        }
    }

    private static boolean hasBinaryColumn(CdcTableBinding binding) {
        if (binding.getMeta() == null || binding.getMeta().getColumns() == null) {
            return false;
        }
        for (ColumnMeta column : binding.getMeta().getColumns()) {
            int type = column.getJdbcType();
            if (type == java.sql.Types.BLOB || type == java.sql.Types.BINARY
                    || type == java.sql.Types.VARBINARY || type == java.sql.Types.LONGVARBINARY) {
                return true;
            }
        }
        return false;
    }

    /**
     * Update-then-insert fallback. Declarations cost nothing here: the emulated statements
     * carry no typed markers, so the CAST map is never built for this path.
     */
    private UpsertPlan emulated(SqlDialect generic, CdcTableBinding binding,
                                List<String> columns, List<String> pkColumns,
                                Map<String, Integer> types, Set<String> blobColumns,
                                boolean identityInsert) {
        String updateSql = generic.getUpdateByPkSql(ctx.getTargetSchema(),
                binding.getTargetTable(), columns, pkColumns, false);
        String insertSql = generic.getUpsertSql(ctx.getTargetSchema(),
                binding.getTargetTable(), columns, List.of(), types);
        List<String> updateBindOrder = List.of();
        if (updateSql != null) {
            // SET clause values first, then the WHERE key values.
            List<String> order = new ArrayList<>(columns.size());
            for (String column : columns) {
                if (!CollectionUtil.containsIgnoreCase(pkColumns, column)) {
                    order.add(column);
                }
            }
            order.addAll(pkColumns);
            updateBindOrder = List.copyOf(order);
        }
        return new UpsertPlan(binding, binding.getTargetTable(), columns, pkColumns, types,
                blobColumns, insertSql, List.of(), true, updateSql, updateBindOrder,
                identityInsert);
    }

    private DeletePlan buildDeletePlan(CdcTableBinding binding, Connection targetConn) {
        SqlDialect dialect = ctx.getTargetDialect();
        List<String> pkColumns = List.copyOf(binding.pkNames());
        Map<String, Integer> types = new LinkedHashMap<>(binding.typeByColumn(
                dialect, ctx.effectiveSourceType()));
        upgradeUnicodeBinds(types, binding, targetConn);
        String sql = dialect.getDeleteByPkSql(ctx.getTargetSchema(),
                binding.getTargetTable(), pkColumns);
        return new DeletePlan(binding.getTargetTable(), binding, pkColumns, types,
                blobColumns(binding, targetConn), sql);
    }

    private static <V> Map<String, V> immutable(Map<String, V> source) {
        return Collections.unmodifiableMap(new LinkedHashMap<>(source));
    }

    /** Per-bind-position blob-target flags, resolved once per cached plan. */
    static boolean[] blobTargets(List<String> bindOrder, Set<String> blobColumns) {
        boolean[] out = new boolean[bindOrder.size()];
        if (blobColumns == null || blobColumns.isEmpty()) {
            return out;
        }
        for (int i = 0; i < out.length; i++) {
            String column = bindOrder.get(i);
            out[i] = column != null && blobColumns.contains(column);
        }
        return out;
    }

    /** Bind JDBC types aligned with bindOrder, resolved once per cached plan. */
    static Integer[] bindTypes(List<String> bindOrder, Map<String, Integer> types) {
        Integer[] out = new Integer[bindOrder.size()];
        for (int i = 0; i < out.length; i++) {
            out[i] = types.get(bindOrder.get(i));
        }
        return out;
    }

    /**
     * Positions in a CompactRow values array for bindOrder, or null when any bind column
     * is not in that schema (caller falls back to the generic name-keyed binder).
     */
    static int[] bindIndexes(CompactRow.RowSchema schema, List<String> bindOrder) {
        if (schema == null || bindOrder.isEmpty()) {
            return null;
        }
        int[] out = new int[bindOrder.size()];
        for (int i = 0; i < out.length; i++) {
            String column = bindOrder.get(i);
            Integer index = column == null ? null : schema.index.get(column);
            if (index == null) {
                return null;
            }
            out[i] = index;
        }
        return out;
    }

    /** The statements one binding keeps for the native (single upsert) path. */
    static final class UpsertPlan {

        final String targetTable;
        final List<String> columns;
        final List<String> pkColumns;
        final Map<String, Integer> types;
        /** Target columns the catalog declared as A-compatibility {@code blob}. */
        final Set<String> blobColumns;
        /** The native upsert statement, or the plain INSERT when {@link #emulated}. */
        final String sql;
        final List<String> bindOrder;
        /** The target has no native upsert: run {@link #updateSql} then {@link #sql}. */
        final boolean emulated;
        /** Update-by-key statement of the emulated path; null for key-only tables. */
        final String updateSql;
        final List<String> updateBindOrder;
        /** The target has an identity column and the dialect supports IDENTITY_INSERT. */
        final boolean identityInsert;
        final CompactRow.RowSchema rowSchema;
        final Integer[] bindTypes;
        final int[] bindIndexes;
        /** Per-bind-position flag: catalog declared this target column A-compat blob. */
        final boolean[] blobTargets;
        /** Positions of {@link #columns} in {@link #rowSchema}, for dense partial-row checks. */
        final int[] columnIndexes;

        private UpsertPlan(CdcTableBinding binding, String targetTable,
                           List<String> columns, List<String> pkColumns,
                           Map<String, Integer> types, Set<String> blobColumns,
                           String sql, List<String> bindOrder,
                           boolean emulated, String updateSql, List<String> updateBindOrder,
                           boolean identityInsert) {
            this.targetTable = targetTable;
            this.columns = columns;
            this.pkColumns = pkColumns;
            this.types = types;
            this.blobColumns = blobColumns;
            this.sql = sql;
            this.bindOrder = bindOrder;
            this.emulated = emulated;
            this.updateSql = updateSql;
            this.updateBindOrder = updateBindOrder;
            this.identityInsert = identityInsert;
            this.rowSchema = binding.rowSchema();
            this.bindTypes = bindTypes(bindOrder, types);
            this.bindIndexes = bindIndexes(rowSchema, bindOrder);
            this.blobTargets = blobTargets(bindOrder, blobColumns);
            this.columnIndexes = bindIndexes(rowSchema, columns);
        }
    }

    /** Cached UPDATE-by-PK statement and its precomputed bind metadata. */
    static final class UpdatePlan {
        final String sql;
        final List<String> bindOrder;
        final CompactRow.RowSchema rowSchema;
        final Integer[] bindTypes;
        final int[] bindIndexes;
        final boolean[] blobTargets;

        private UpdatePlan(String sql, List<String> bindOrder,
                           CompactRow.RowSchema rowSchema, Integer[] bindTypes,
                           int[] bindIndexes, boolean[] blobTargets) {
            this.sql = sql;
            this.bindOrder = bindOrder;
            this.rowSchema = rowSchema;
            this.bindTypes = bindTypes;
            this.bindIndexes = bindIndexes;
            this.blobTargets = blobTargets;
        }
    }

    /** The statement and bind types the delete-by-PK path needs. */
    static final class DeletePlan {

        final String targetTable;
        final List<String> pkColumns;
        final Map<String, Integer> types;
        /** Target columns the catalog declared as A-compatibility {@code blob}. */
        final Set<String> blobColumns;
        final String sql;
        final CompactRow.RowSchema rowSchema;
        final CompactRow.RowSchema keyRowSchema;
        final Integer[] bindTypes;
        final int[] bindIndexes;
        final int[] keyBindIndexes;
        final boolean[] blobTargets;

        private DeletePlan(String targetTable, CdcTableBinding binding, List<String> pkColumns,
                           Map<String, Integer> types,
                           Set<String> blobColumns, String sql) {
            this.targetTable = targetTable;
            this.pkColumns = pkColumns;
            this.types = types;
            this.blobColumns = blobColumns;
            this.sql = sql;
            this.rowSchema = binding.rowSchema();
            this.keyRowSchema = binding.keyRowSchema();
            this.bindTypes = bindTypes(pkColumns, types);
            this.bindIndexes = bindIndexes(rowSchema, pkColumns);
            this.keyBindIndexes = bindIndexes(keyRowSchema, pkColumns);
            this.blobTargets = blobTargets(pkColumns, blobColumns);
        }
    }

    /**
     * Binding identity plus the exact column list. Identity, not the layout signature: a
     * DDL that changes only a column's type keeps the signature but rebuilds the binding,
     * and the cached bind types must follow the new metadata.
     *
     * <p>The column list is held by reference; callers pass the binding's own names or a
     * freshly built projected list and never mutate it afterwards.
     */
    private static final class UpsertKey {

        private final CdcTableBinding binding;
        private final List<String> columns;
        private final int hash;

        private UpsertKey(CdcTableBinding binding, List<String> columns) {
            this.binding = binding;
            this.columns = columns;
            this.hash = 31 * System.identityHashCode(binding) + columns.hashCode();
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof UpsertKey)) {
                return false;
            }
            UpsertKey that = (UpsertKey) other;
            return binding == that.binding && columns.equals(that.columns);
        }

        @Override
        public int hashCode() {
            return hash;
        }
    }
}
