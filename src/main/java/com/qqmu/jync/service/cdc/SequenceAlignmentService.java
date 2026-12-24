package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Service;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncSourceKind;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

import lombok.extern.slf4j.Slf4j;

/**
 * On-demand sequence alignment for PostgreSQL-family projects (PostgreSQL / KingbaseES and
 * compatible forks).
 *
 * <p>Logical replication replicates table rows, not sequence current values. A target
 * sequence created by the initial load is advanced once to {@code MAX(id)}; later source
 * {@code nextval()} calls do not move it, so before the target is opened for writes the
 * operator can align every selected table's serial/identity sequences to the source's
 * current value. This is a pre-cutover operation: it opens one short source and target
 * connection, discovers owned sequences per schema with one catalog query, and only
 * advances a target sequence when it is behind the source (never lowers it). It is never
 * run on the hot CDC apply path, so normal sync throughput is unaffected.
 */
@Service
@Slf4j
public class SequenceAlignmentService {

    /**
     * One catalog query per schema finds every auto-increment column and its sequence.
     * Two discovery paths are combined:
     * <ul>
     *   <li>Column defaults referencing a sequence ({@code nextval(...)}): the sequence
     *       may live in another schema (PG/Kingbase forbid cross-schema {@code OWNED BY}),
     *       and is the generator actually used by inserts.</li>
     *   <li>Owned serial/identity sequences ({@code pg_depend.deptype 'a'/'i'}) — kept as a
     *       fallback for columns whose default was cleared or whose dependency shape is
     *       older than {@code pg_attrdef}.</li>
     * </ul>
     * Default-referenced sequences come first, so when both paths resolve the same column
     * the generator named by the default wins. Rows are de-duplicated per column while
     * reading. Quote the sequence name so mixed-case identifiers survive both the state
     * query and the regclass cast used by setval.
     */
    static final String SEQUENCE_CATALOG_SQL =
            "SELECT table_name, column_name, sequence_name, column_position, source_priority"
            + " FROM ("
            + " SELECT c.relname AS table_name, a.attname AS column_name,"
            + " quote_ident(sn.nspname) || '.' || quote_ident(s.relname) AS sequence_name,"
            + " a.attnum AS column_position, 0 AS source_priority"
            + " FROM pg_attrdef ad"
            + " JOIN pg_class c ON c.oid = ad.adrelid"
            + " JOIN pg_namespace cn ON cn.oid = c.relnamespace"
            + " JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ad.adnum"
            + " JOIN pg_depend d ON d.classid = 'pg_attrdef'::regclass AND d.objid = ad.oid"
            + " JOIN pg_class s ON s.oid = d.refobjid AND s.relkind = 'S'"
            + " JOIN pg_namespace sn ON sn.oid = s.relnamespace"
            + " WHERE cn.nspname = ? AND c.relkind IN ('r', 'p')"
            + " AND a.attnum > 0 AND NOT a.attisdropped"
            + " AND d.refclassid = 'pg_class'::regclass"
            + " UNION ALL"
            + " SELECT c.relname, a.attname,"
            + " quote_ident(sn.nspname) || '.' || quote_ident(s.relname), a.attnum, 1"
            + " FROM pg_class c"
            + " JOIN pg_namespace cn ON cn.oid = c.relnamespace"
            + " JOIN pg_attribute a ON a.attrelid = c.oid"
            + " JOIN pg_depend d ON d.refobjid = c.oid AND d.refobjsubid = a.attnum"
            + " JOIN pg_class s ON s.oid = d.objid AND s.relkind = 'S'"
            + " JOIN pg_namespace sn ON sn.oid = s.relnamespace"
            + " WHERE cn.nspname = ? AND c.relkind IN ('r', 'p')"
            + " AND a.attnum > 0 AND NOT a.attisdropped"
            + " AND d.classid = 'pg_class'::regclass"
            + " AND d.refclassid = 'pg_class'::regclass"
            + " AND d.deptype IN ('a', 'i')"
            + ") seqs"
            + " ORDER BY table_name, column_position, source_priority";

    /** One table column's default-referenced sequence (may live in another schema). */
    static final String COLUMN_DEFAULT_SEQUENCE_SQL =
            "SELECT quote_ident(sn.nspname) || '.' || quote_ident(s.relname)"
            + " FROM pg_attrdef ad"
            + " JOIN pg_class c ON c.oid = ad.adrelid"
            + " JOIN pg_namespace cn ON cn.oid = c.relnamespace"
            + " JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ad.adnum"
            + " JOIN pg_depend d ON d.classid = 'pg_attrdef'::regclass AND d.objid = ad.oid"
            + " JOIN pg_class s ON s.oid = d.refobjid AND s.relkind = 'S'"
            + " JOIN pg_namespace sn ON sn.oid = s.relnamespace"
            + " WHERE cn.nspname = ? AND c.relname = ? AND a.attname = ?"
            + " AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped"
            + " AND d.refclassid = 'pg_class'::regclass"
            + " ORDER BY s.relname LIMIT 1";

    private final ProjectRepository projectRepository;
    private final DatabaseConfigRepository databaseConfigRepository;
    private final SyncContextFactory contextFactory;
    private final DataSourceManager dataSourceManager;
    private final SyncStateWriter stateWriter;

    /** Optional for hand-built tests; production holds the project lease during reset. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private SyncLockService syncLock;
    /** Optional for hand-built tests; creates the lease row a never-started project lacks. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private SyncTaskStore syncTaskStore;

    public SequenceAlignmentService(ProjectRepository projectRepository,
                                   DatabaseConfigRepository databaseConfigRepository,
                                   SyncContextFactory contextFactory,
                                   DataSourceManager dataSourceManager,
                                   SyncStateWriter stateWriter) {
        this.projectRepository = projectRepository;
        this.databaseConfigRepository = databaseConfigRepository;
        this.contextFactory = contextFactory;
        this.dataSourceManager = dataSourceManager;
        this.stateWriter = stateWriter;
    }

    /**
     * Outcome counts plus per-table problems for the API response and change log.
     * {@code lowered} is non-zero only for the explicit reset operation; normal alignment
     * never lowers a target sequence.
     */
    public record Result(int tablesChecked, int aligned, int lowered, int alreadyCurrent,
                         int skipped, int failed, List<String> problems) {
        public Result {
            problems = problems == null ? List.of() : List.copyOf(problems);
        }

        /** Compatibility constructor for callers/tests of the monotonic align operation. */
        public Result(int tablesChecked, int aligned, int alreadyCurrent, int skipped,
                      int failed, List<String> problems) {
            this(tablesChecked, aligned, 0, alreadyCurrent, skipped, failed, problems);
        }
    }

    private record TableRef(String schema, String table) {
        String qualifiedKey() {
            return schema + "." + table;
        }
    }

    record SequenceColumn(String column, String sequence) {
    }

    record TableSequences(String tableName, List<SequenceColumn> columns) {
        String sequenceFor(String column) {
            if (column == null) {
                return null;
            }
            for (SequenceColumn entry : columns) {
                if (entry.column().equals(column)) {
                    return entry.sequence();
                }
            }
            for (SequenceColumn entry : columns) {
                if (entry.column().equalsIgnoreCase(column)) {
                    return entry.sequence();
                }
            }
            return null;
        }

        boolean hasColumnExact(String column) {
            if (column == null) {
                return false;
            }
            for (SequenceColumn entry : columns) {
                if (entry.column().equals(column)) {
                    return true;
                }
            }
            return false;
        }
    }

    private enum ColumnOutcome { ALIGNED, LOWERED, CURRENT, SKIPPED, FAILED }

    /** Number of sequence relations read in one UNION ALL query. */
    static final int STATE_QUERY_BATCH = 100;

    /** Batch-read sequence states; per-sequence failures stay isolated for reporting. */
    record SequenceStates(Map<String, long[]> states, Map<String, String> errors) {
        static final SequenceStates EMPTY =
                new SequenceStates(Map.of(), Map.of());

        long[] state(String sequence) {
            return states.get(sequence);
        }

        String error(String sequence) {
            return errors.get(sequence);
        }
    }

    /**
     * Aligns the target sequences of every auto-increment column in the project's selected
     * tables to the source's current sequence position. Safe to run while the project is
     * enabled (monotonic setval only), though running it just before switching writes to
     * the target gives the smallest gap between source and target.
     */
    public Result alignProject(Long projectId) {
        return alignProject(projectId, false);
    }

    /**
     * Explicit repair for a target sequence that was previously pushed far above the source
     * (for example by an old full-load MAX(id) reseed over an outlier explicit id). Unlike
     * {@link #alignProject(Long)} this may lower a sequence, so it requires the project to be
     * stopped and is never called from the sync/CDC hot path.
     */
    public Result resetProject(Long projectId) {
        return alignProject(projectId, true);
    }

    private Result alignProject(Long projectId, boolean reset) {
        Project project = projectRepository.findById(projectId)
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
        if (project.getSourceKindOrDefault() != SyncSourceKind.JDBC
                || project.getTargetKindOrDefault() != SyncTargetKind.JDBC
                || project.getSourceDbId() == null || project.getTargetDbId() == null) {
            throw new IllegalArgumentException("error.sequenceAlign.unsupported");
        }
        DatabaseConfig source = databaseConfigRepository.findById(project.getSourceDbId())
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
        DatabaseConfig target = databaseConfigRepository.findById(project.getTargetDbId())
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
        if (!isPgFamily(source) || !isPgFamily(target)) {
            throw new IllegalArgumentException("error.sequenceAlign.unsupported");
        }
        if (reset && Boolean.TRUE.equals(project.getEnabled())) {
            throw new IllegalArgumentException("error.sequenceAlign.resetRequiresStopped");
        }

        // Lowering sequences mutates the target directly, so hold the project's sync lease
        // for the whole operation: a disabled project may still have an in-flight cycle on
        // this node or a peer, and the same lease also blocks a concurrent enable/start until
        // the reset finishes.
        SyncLockService.LockHandle resetLease = null;
        if (reset && syncLock != null) {
            // SyncLockStore.acquire updates the project's sync_task row; a disabled project
            // imported without ever being started has none yet.
            if (syncTaskStore != null) {
                syncTaskStore.ensureTask(project);
            }
            resetLease = syncLock.tryAcquire(projectId);
            if (resetLease == null) {
                throw new IllegalArgumentException("error.sequenceAlign.resetRequiresStopped");
            }
            try {
                Project latest = projectRepository.findById(projectId)
                        .orElseThrow(() -> new IllegalArgumentException(
                                "error.project.not.found"));
                if (Boolean.TRUE.equals(latest.getEnabled())) {
                    throw new IllegalArgumentException(
                            "error.sequenceAlign.resetRequiresStopped");
                }
                project = latest;
            } catch (RuntimeException e) {
                resetLease.close();
                throw e;
            }
        }

        Result result;
        try {
            SyncContext ctx;
            try {
                ctx = contextFactory.build(project, "sequence-align", null);
            } catch (IllegalStateException e) {
                throw new IllegalArgumentException(e.getMessage());
            }
            try (Connection sourceConn = dataSourceManager.getConnection(source);
                 Connection targetConn = dataSourceManager.getConnection(target)) {
                result = alignConnections(ctx, sourceConn, targetConn, reset);
            } catch (SQLException e) {
                throw new IllegalArgumentException(e.getMessage() == null
                        ? "error.sequenceAlign.connectionFailed" : e.getMessage());
            }
        } finally {
            if (resetLease != null) {
                resetLease.close();
            }
        }

        log.info("{}完成（项目 {}）：检查 {} 张表，对齐 {} 个序列，下调 {} 个，已一致 {} 个，"
                        + "跳过 {} 个，失败 {} 个",
                reset ? "序列重置" : "序列对齐", projectId, result.tablesChecked(),
                result.aligned(), result.lowered(), result.alreadyCurrent(), result.skipped(),
                result.failed());
        try {
            String actionLabel = reset ? "序列重置" : "序列对齐";
            stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                    ChangeType.INFO,
                    actionLabel + "：检查 " + result.tablesChecked() + " 张表，对齐 "
                            + result.aligned() + " 个序列，下调 " + result.lowered()
                            + " 个，已一致 " + result.alreadyCurrent() + " 个，跳过 "
                            + result.skipped() + " 个，失败 " + result.failed() + " 个"
                            + (result.problems().isEmpty() ? "" : "；" + String.join("；",
                                    result.problems().subList(0,
                                            Math.min(3, result.problems().size())))),
                    result.failed() == 0, 0L);
        } catch (RuntimeException e) {
            log.debug("Could not record sequence alignment log for project {}: {}",
                    projectId, e.getMessage());
        }
        return result;
    }

    /** Package-private seam: aligns using already-open connections (also used by tests). */
    Result alignConnections(SyncContext ctx, Connection sourceConn, Connection targetConn)
            throws SQLException {
        return alignConnections(ctx, sourceConn, targetConn, false);
    }

    /**
     * @param reset false keeps the pre-cutover monotonic alignment; true is the explicit
     *              reset operation allowed to lower a target sequence to the source state
     */
    Result alignConnections(SyncContext ctx, Connection sourceConn, Connection targetConn,
                            boolean reset) throws SQLException {
        SyncConfig config = ctx.getConfig();
        List<String> problems = new ArrayList<>();
        int tablesChecked = 0;
        int aligned = 0;
        int lowered = 0;
        int alreadyCurrent = 0;
        int skipped = 0;
        int failed = 0;
        List<TableRef> tables = selectedTables(ctx, config, sourceConn);

        Map<String, TableSequences> sourceCatalog = null;
        Map<String, TableSequences> targetCatalog = null;
        SequenceStates sourceStates = SequenceStates.EMPTY;
        SequenceStates targetStates = SequenceStates.EMPTY;
        Map<String, long[]> targetAdvanced = new LinkedHashMap<>();
        try {
            if (!tables.isEmpty() && ctx.getTargetSchema() != null
                    && !ctx.getTargetSchema().isBlank()) {
                sourceCatalog = loadSequenceCatalog(sourceConn, sourceSchemas(tables));
                targetCatalog = loadSequenceCatalog(targetConn,
                        List.of(ctx.getTargetSchema()));
                Set<String> sourceSeqs = new LinkedHashSet<>();
                Set<String> targetSeqs = new LinkedHashSet<>();
                for (TableRef ref : tables) {
                    TableSequences sourceTable = lookupCatalog(sourceConn, sourceCatalog,
                            ref.schema(), ref.table());
                    if (sourceTable == null || sourceTable.columns().isEmpty()) {
                        continue;
                    }
                    String mappedTarget = config.targetTableName(sourceTable.tableName());
                    TableSequences targetTableSequences = lookupCatalog(targetConn,
                            targetCatalog, ctx.getTargetSchema(), mappedTarget);
                    for (SequenceColumn column : sourceTable.columns()) {
                        sourceSeqs.add(column.sequence());
                        if (targetTableSequences != null) {
                            String targetSequence =
                                    targetTableSequences.sequenceFor(column.column());
                            if (targetSequence != null) {
                                targetSeqs.add(targetSequence);
                            }
                        }
                    }
                }
                if (!sourceSeqs.isEmpty()) {
                    sourceStates = loadSequenceStates(sourceConn, sourceSeqs);
                }
                if (!targetSeqs.isEmpty()) {
                    targetStates = loadSequenceStates(targetConn, targetSeqs);
                }
            }
        } catch (SQLException | RuntimeException e) {
            // Older or non-standard forks without this pg_depend relation shape fall back
            // to the conservative metadata + pg_get_serial_sequence path below.
            log.debug("序列对齐批量目录查询不可用，回退逐表元数据读取：{}", e.getMessage());
            sourceCatalog = null;
            targetCatalog = null;
            sourceStates = SequenceStates.EMPTY;
            targetStates = SequenceStates.EMPTY;
            targetAdvanced = new LinkedHashMap<>();
        }

        for (TableRef ref : tables) {
            tablesChecked++;
            try {
                if (sourceCatalog != null) {
                    TableSequences sourceTable = lookupCatalog(sourceConn, sourceCatalog,
                            ref.schema(), ref.table());
                    if (sourceTable == null || sourceTable.columns().isEmpty()) {
                        skipped++;
                        continue;
                    }
                    String targetTable = config.targetTableName(sourceTable.tableName());
                    TableSequences targetTableSequences = lookupCatalog(targetConn,
                            targetCatalog, ctx.getTargetSchema(), targetTable);
                    for (SequenceColumn column : sourceTable.columns()) {
                        String targetSequence = targetTableSequences == null ? null
                                : targetTableSequences.sequenceFor(column.column());
                        ColumnOutcome outcome = alignResolved(ref, column.column(),
                                sourceConn, targetConn, column.sequence(), targetSequence,
                                problems, sourceStates, targetStates, targetAdvanced, reset);
                        switch (outcome) {
                            case ALIGNED -> aligned++;
                            case LOWERED -> lowered++;
                            case CURRENT -> alreadyCurrent++;
                            case SKIPPED -> skipped++;
                            case FAILED -> failed++;
                        }
                    }
                } else {
                    TableMeta meta = ctx.getSourceReader().readTable(
                            sourceConn, ref.schema(), ref.table());
                    if (meta == null || meta.getColumns() == null) {
                        skipped++;
                        continue;
                    }
                    List<ColumnMeta> autoColumns = new ArrayList<>();
                    for (ColumnMeta column : meta.getColumns()) {
                        if (column.isAutoIncrement()) {
                            autoColumns.add(column);
                        }
                    }
                    if (autoColumns.isEmpty()) {
                        skipped++;
                        continue;
                    }
                    String sourceName = meta.getName() == null || meta.getName().isBlank()
                            ? ref.table() : meta.getName();
                    String targetTable = config.targetTableName(sourceName);
                    for (ColumnMeta column : autoColumns) {
                        ColumnOutcome outcome = alignColumn(ctx, sourceConn, targetConn,
                                ref, sourceName, targetTable, column.getName(), problems, reset);
                        switch (outcome) {
                            case ALIGNED -> aligned++;
                            case LOWERED -> lowered++;
                            case CURRENT -> alreadyCurrent++;
                            case SKIPPED -> skipped++;
                            case FAILED -> failed++;
                        }
                    }
                }
            } catch (SQLException | RuntimeException e) {
                failed++;
                String detail = ref.qualifiedKey() + ": " + e.getMessage();
                problems.add(detail);
                log.warn("序列对齐失败（表 {}）：{}", ref.qualifiedKey(), e.getMessage());
            }
        }
        return new Result(tablesChecked, aligned, lowered, alreadyCurrent, skipped, failed,
                problems);
    }

    private static boolean isPgFamily(DatabaseConfig config) {
        return config != null && config.getType() != null
                && config.resolvedFamily() == DatabaseType.DialectFamily.POSTGRES;
    }

    private List<TableRef> selectedTables(SyncContext ctx, SyncConfig config,
                                          Connection sourceConn) throws SQLException {
        List<String> names = new ArrayList<>();
        if (config.getTables() != null && !config.getTables().isEmpty()) {
            names.addAll(config.getTables());
        } else if (!config.isObjectSelectionExplicit()) {
            List<String> all = ctx.getSourceReader().listTableNames(
                    sourceConn, ctx.getSourceSchema());
            if (all != null) {
                names.addAll(all);
            }
        }
        Map<String, TableRef> unique = new LinkedHashMap<>();
        for (String raw : names) {
            if (raw == null || raw.isBlank()) {
                continue;
            }
            String trimmed = raw.trim();
            String schema = ctx.getSourceSchema();
            String table = trimmed;
            int dot = trimmed.indexOf('.');
            if (dot > 0 && dot < trimmed.length() - 1) {
                schema = unquote(trimmed.substring(0, dot).trim());
                table = unquote(trimmed.substring(dot + 1).trim());
            } else {
                table = unquote(table);
            }
            TableRef ref = new TableRef(schema, table);
            // Exact identity: PostgreSQL allows "Orders" and "orders" side by side; folding
            // them here would silently drop one table from the alignment pass.
            unique.putIfAbsent(String.valueOf(ref.schema()) + "\u0000" + ref.table(), ref);
        }
        return new ArrayList<>(unique.values());
    }

    private static String unquote(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        if (trimmed.length() >= 2 && trimmed.startsWith("\"") && trimmed.endsWith("\"")) {
            return trimmed.substring(1, trimmed.length() - 1).replace("\"\"", "\"");
        }
        return trimmed;
    }

    private static List<String> sourceSchemas(List<TableRef> tables) {
        Set<String> schemas = new LinkedHashSet<>();
        for (TableRef ref : tables) {
            if (ref.schema() != null && !ref.schema().isBlank()) {
                schemas.add(ref.schema());
            }
        }
        return new ArrayList<>(schemas);
    }

    private static String catalogKey(String schema, String table) {
        return (schema == null ? "" : schema) + "."
                + (table == null ? "" : table);
    }

    /** Exact catalog key first; folded lookup only for legacy/hand-typed spellings. */
    private static TableSequences lookupCatalog(Connection conn,
                                                Map<String, TableSequences> catalog,
                                                String schema, String table) {
        if (catalog == null) {
            return null;
        }
        String key = catalogKey(schema, table);
        TableSequences exact = catalog.get(key);
        if (exact != null) {
            return exact;
        }
        // A case-sensitive schema may contain "Orders" (no serial) beside "orders" (serial).
        // The exact table existing without a sequence must not borrow its sibling's sequence.
        if (conn != null && schema != null && !schema.isBlank() && table != null
                && exactTableExists(conn, schema, table)) {
            return null;
        }
        for (Map.Entry<String, TableSequences> entry : catalog.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(key)) {
                return entry.getValue();
            }
        }
        return null;
    }

    private static boolean exactTableExists(Connection conn, String schema, String table) {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT 1 FROM pg_catalog.pg_class c"
                        + " JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace"
                        + " WHERE n.nspname = ? AND c.relname = ?"
                        + " AND c.relkind IN ('r', 'p') LIMIT 1")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        } catch (SQLException | RuntimeException e) {
            return false;   // metadata unavailable: keep the legacy folded fallback
        }
    }

    /**
     * One catalog query per schema returns all serial/identity columns and their owned
     * sequences, keyed by {@code schema.table} preserving identifier case.
     */
    static Map<String, TableSequences> loadSequenceCatalog(Connection conn,
                                                           List<String> schemas)
            throws SQLException {
        Map<String, TableSequences> byTable = new LinkedHashMap<>();
        if (schemas == null || schemas.isEmpty()) {
            return byTable;
        }
        try (PreparedStatement ps = conn.prepareStatement(SEQUENCE_CATALOG_SQL)) {
            for (String schema : schemas) {
                if (schema == null || schema.isBlank()) {
                    continue;
                }
                ps.setString(1, schema);
                ps.setString(2, schema);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String table = rs.getString(1);
                        String column = rs.getString(2);
                        String sequence = rs.getString(3);
                        if (table == null || column == null || sequence == null
                                || sequence.isBlank()) {
                            continue;
                        }
                        String key = catalogKey(schema, table);
                        TableSequences entry = byTable.computeIfAbsent(key,
                                ignored -> new TableSequences(table, new ArrayList<>()));
                        // The query orders default-referenced sequences first; keep the
                        // first candidate per exact column so "ID" and "id" both survive
                        // while a duplicated spelling is aligned once.
                        if (!entry.hasColumnExact(column)) {
                            entry.columns().add(new SequenceColumn(column, sequence));
                        }
                    }
                }
            }
        }
        return byTable;
    }

    private ColumnOutcome alignColumn(SyncContext ctx, Connection sourceConn,
                                      Connection targetConn, TableRef ref,
                                      String sourceName, String targetTable, String column,
                                      List<String> problems, boolean reset) {
        String sourceQualified = ctx.getSourceDialect().qualify(ref.schema(), sourceName);
        String targetQualified = ctx.getTargetDialect().qualify(ctx.getTargetSchema(),
                targetTable);
        String sourceSeq;
        String targetSeq;
        String targetColumn = ctx.getConfig() == null
                ? column : ctx.getConfig().targetColumnName(column);
        try {
            sourceSeq = lookupSequence(sourceConn, sourceQualified, column,
                    ref.schema(), sourceName);
            targetSeq = lookupSequence(targetConn, targetQualified, targetColumn,
                    ctx.getTargetSchema(), targetTable);
        } catch (SQLException e) {
            failedProblem(problems, ref, column, e);
            return ColumnOutcome.FAILED;
        }
        return alignResolved(ref, column, sourceConn, targetConn, sourceSeq, targetSeq,
                problems, null, null, null, reset);
    }

    private ColumnOutcome alignResolved(TableRef ref, String column, Connection sourceConn,
                                        Connection targetConn, String sourceSeq,
                                        String targetSeq, List<String> problems,
                                        SequenceStates sourceStates,
                                        SequenceStates targetStates,
                                        Map<String, long[]> targetAdvanced, boolean reset) {
        if (sourceSeq == null) {
            return ColumnOutcome.SKIPPED;
        }
        if (targetSeq == null) {
            problems.add(ref.qualifiedKey() + "." + column + ": target column has no matching sequence");
            return ColumnOutcome.FAILED;
        }
        long[] sourceState;
        long[] targetState;
        if (sourceStates != null && targetStates != null) {
            String sourceError = sourceStates.error(sourceSeq);
            String targetError = targetStates.error(targetSeq);
            if (sourceError != null || targetError != null) {
                failedProblem(problems, ref, column,
                        sourceError != null ? sourceError : targetError);
                return ColumnOutcome.FAILED;
            }
            sourceState = sourceStates.state(sourceSeq);
            targetState = targetStates.state(targetSeq);
        } else {
            try {
                sourceState = readSequenceState(sourceConn, sourceSeq);
                targetState = readSequenceState(targetConn, targetSeq);
            } catch (SQLException e) {
                failedProblem(problems, ref, column, e);
                return ColumnOutcome.FAILED;
            }
        }
        if (sourceState == null) {
            return ColumnOutcome.SKIPPED;
        }
        long sourceLast = sourceState[0];
        boolean sourceCalled = sourceState[1] != 0L;
        long targetLast = targetState == null ? Long.MIN_VALUE : targetState[0];
        boolean targetCalled = targetState != null && targetState[1] != 0L;
        if (targetAdvanced != null) {
            long[] advanced = targetAdvanced.get(targetSeq);
            if (advanced != null) {
                targetLast = advanced[0];
                targetCalled = advanced[1] != 0L;
            }
        }
        boolean nextCalled = true;
        boolean needsAdvance;
        boolean needsLower = false;
        if (reset) {
            // Explicit reset: make the target generator produce exactly the source's next
            // value, even when the target is currently far ahead (an inflated sequence left
            // by an older MAX(id) reseed over an outlier explicit id).
            long sourceNext = sourceCalled ? sourceLast + 1 : sourceLast;
            long targetNext = targetState == null ? Long.MIN_VALUE
                    : (targetCalled ? targetLast + 1 : targetLast);
            if (sourceNext == targetNext) {
                return ColumnOutcome.CURRENT;
            }
            if (targetNext > sourceNext) {
                needsLower = true;
            }
            needsAdvance = true;
            nextCalled = sourceCalled;
        } else if (!sourceCalled) {
            // A sequence created with START WITH N (or setval(seq, N, false)) has
            // is_called=false: its *next* nextval() returns last_value itself, not
            // last_value+1. The target SERIAL sequence otherwise stays at 1 and generates a
            // different id than the source would.
            long targetNext = targetState == null ? Long.MIN_VALUE
                    : (targetCalled ? targetLast + 1 : targetLast);
            needsAdvance = targetNext < sourceLast;
            nextCalled = false;
        } else {
            needsAdvance = sourceLast > targetLast
                    || (sourceLast == targetLast && !targetCalled);
        }
        if (!needsAdvance) {
            return ColumnOutcome.CURRENT;
        }
        try {
            setSequence(targetConn, targetSeq, sourceLast, nextCalled);
            if (targetAdvanced != null) {
                targetAdvanced.put(targetSeq,
                        new long[]{sourceLast, nextCalled ? 1L : 0L});
            }
            log.debug("{} sequence {} of {}.{} to {} (is_called={})",
                    needsLower ? "Lowered" : "Aligned", targetSeq, ref.qualifiedKey(), column,
                    sourceLast, nextCalled);
            return needsLower ? ColumnOutcome.LOWERED : ColumnOutcome.ALIGNED;
        } catch (SQLException e) {
            failedProblem(problems, ref, column, e);
            return ColumnOutcome.FAILED;
        }
    }

    private static void failedProblem(List<String> problems, TableRef ref, String column,
                                      SQLException e) {
        failedProblem(problems, ref, column, e.getMessage());
    }

    private static void failedProblem(List<String> problems, TableRef ref, String column,
                                      String detail) {
        problems.add(ref.qualifiedKey() + "." + column + ": " + detail);
        log.warn("序列对齐失败（表 {}，列 {}）：{}", ref.qualifiedKey(), column, detail);
    }

    /** Resolves the PostgreSQL/Kingbase serial/identity sequence for one table column. */
    static String lookupSequence(Connection conn, String qualifiedTable, String column)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT pg_get_serial_sequence(?, ?)")) {
            ps.setString(1, qualifiedTable);
            ps.setString(2, column);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                String sequence = rs.getString(1);
                return rs.wasNull() || sequence == null || sequence.isBlank() ? null : sequence;
            }
        }
    }

    /**
     * Resolves a column's sequence: first the standard {@code pg_get_serial_sequence}
     * (SERIAL/IDENTITY owned sequence), then a {@code DEFAULT nextval(...)} reference.
     * The second path matters when the target sequence lives in a different schema than
     * its table: PG/Kingbase forbid cross-schema {@code OWNED BY}, so the sequence can
     * only be linked through the column default.
     */
    public static String lookupSequence(Connection conn, String qualifiedTable, String column,
                                        String schema, String table) throws SQLException {
        String sequence = lookupSequence(conn, qualifiedTable, column);
        if (sequence != null || schema == null || schema.isBlank()
                || table == null || table.isBlank()) {
            return sequence;
        }
        return lookupDefaultSequence(conn, schema, table, column);
    }

    /** Finds the sequence a column default ({@code nextval(...)}) references. */
    static String lookupDefaultSequence(Connection conn, String schema, String table,
                                        String column) throws SQLException {
        if (schema == null || schema.isBlank() || table == null || table.isBlank()
                || column == null || column.isBlank()) {
            return null;
        }
        try (PreparedStatement ps = conn.prepareStatement(COLUMN_DEFAULT_SEQUENCE_SQL)) {
            ps.setString(1, schema);
            ps.setString(2, table);
            ps.setString(3, column);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                String sequence = rs.getString(1);
                return rs.wasNull() || sequence == null || sequence.isBlank() ? null : sequence;
            }
        }
    }

    /**
     * Reads the state of many sequences with a small number of UNION ALL queries instead of
     * two round trips per sequence. A failed chunk falls back to one query per sequence so a
     * single missing/unreadable sequence cannot fail every other table's alignment.
     */
    static SequenceStates loadSequenceStates(Connection conn,
                                              Collection<String> sequences) {
        Map<String, long[]> states = new LinkedHashMap<>();
        Map<String, String> errors = new LinkedHashMap<>();
        if (sequences == null || sequences.isEmpty()) {
            return new SequenceStates(states, errors);
        }
        List<String> unique = new ArrayList<>(new LinkedHashSet<>(sequences));
        for (int from = 0; from < unique.size(); from += STATE_QUERY_BATCH) {
            List<String> batch = unique.subList(from,
                    Math.min(unique.size(), from + STATE_QUERY_BATCH));
            try {
                readSequenceStatesBatch(conn, batch, states);
            } catch (SQLException | RuntimeException batchFailure) {
                log.debug("批量读取 {} 个序列状态失败，回退逐个读取：{}", batch.size(),
                        batchFailure.getMessage());
                for (String sequence : batch) {
                    try {
                        long[] state = readSequenceState(conn, sequence);
                        if (state != null) {
                            states.put(sequence, state);
                        }
                    } catch (SQLException | RuntimeException e) {
                        errors.put(sequence, e.getMessage());
                    }
                }
            }
        }
        return new SequenceStates(states, errors);
    }

    private static void readSequenceStatesBatch(Connection conn, List<String> batch,
                                                Map<String, long[]> states)
            throws SQLException {
        StringBuilder sql = new StringBuilder(batch.size() * 80);
        if (batch.size() == 1) {
            // Keep the single-sequence shape identical to the original query.
            sql.append("SELECT 0, last_value, is_called FROM ").append(batch.get(0));
        } else {
            for (int i = 0; i < batch.size(); i++) {
                if (i > 0) {
                    sql.append(" UNION ALL ");
                }
                sql.append("SELECT ").append(i).append(", last_value, is_called FROM ")
                        .append(batch.get(i));
            }
            sql.append(" ORDER BY 1");
        }
        try (Statement statement = conn.createStatement();
             ResultSet rs = statement.executeQuery(sql.toString())) {
            int rows = 0;
            while (rs.next()) {
                int index = rs.getInt(1);
                if (index < 0 || index >= batch.size()) {
                    throw new SQLException("unexpected sequence state ordinal " + index);
                }
                states.put(batch.get(index),
                        new long[]{rs.getLong(2), rs.getBoolean(3) ? 1L : 0L});
                rows++;
            }
            if (rows != batch.size()) {
                throw new SQLException("expected " + batch.size()
                        + " sequence state rows, got " + rows);
            }
        }
    }

    /**
     * Reads {@code last_value} and {@code is_called} from a sequence. The sequence name comes
     * from the catalog / {@code pg_get_serial_sequence}, already qualified/quoted, not user
     * input.
     */
    public static long[] readSequenceState(Connection conn, String sequence) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT last_value, is_called FROM " + sequence);
             ResultSet rs = ps.executeQuery()) {
            if (!rs.next()) {
                return null;
            }
            return new long[]{rs.getLong(1), rs.getBoolean(2) ? 1L : 0L};
        }
    }

    /** Advances a sequence without ever moving it backwards. */
    static void setSequence(Connection conn, String sequence, long value) throws SQLException {
        setSequence(conn, sequence, value, true);
    }

    /**
     * Sets a sequence position; {@code isCalled=false} makes the next {@code nextval()}
     * return {@code value} itself (matching a source sequence that has not been called yet).
     */
    static void setSequence(Connection conn, String sequence, long value, boolean isCalled)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT setval(?::regclass, ?, ?)")) {
            ps.setString(1, sequence);
            ps.setLong(2, value);
            ps.setBoolean(3, isCalled);
            ps.execute();
        }
        if (!conn.getAutoCommit()) {
            conn.commit();
        }
    }
}
