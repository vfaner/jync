package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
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
     * One catalog query per schema finds every serial/identity column and the sequence it
     * owns ({@code pg_depend.deptype 'a'/'i'}). This replaces one metadata read per table
     * plus one pg_get_serial_sequence call per column, which matters when a project has
     * hundreds of tables. Quote the sequence name so mixed-case identifiers survive both
     * the state query and the regclass cast used by setval.
     */
    static final String SEQUENCE_CATALOG_SQL =
            "SELECT c.relname AS table_name, a.attname AS column_name,"
            + " quote_ident(sn.nspname) || '.' || quote_ident(s.relname) AS sequence_name"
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
            + " ORDER BY c.relname, a.attnum";

    private final ProjectRepository projectRepository;
    private final DatabaseConfigRepository databaseConfigRepository;
    private final SyncContextFactory contextFactory;
    private final DataSourceManager dataSourceManager;
    private final SyncStateWriter stateWriter;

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

    /** Outcome counts plus per-table problems for the API response and change log. */
    public record Result(int tablesChecked, int aligned, int alreadyCurrent, int skipped,
                         int failed, List<String> problems) {
        public Result {
            problems = problems == null ? List.of() : List.copyOf(problems);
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
                if (entry.column().equalsIgnoreCase(column)) {
                    return entry.sequence();
                }
            }
            return null;
        }
    }

    private enum ColumnOutcome { ALIGNED, CURRENT, SKIPPED, FAILED }

    /**
     * Aligns the target sequences of every auto-increment column in the project's selected
     * tables to the source's current sequence position. Safe to run while the project is
     * enabled (monotonic setval only), though running it just before switching writes to
     * the target gives the smallest gap between source and target.
     */
    public Result alignProject(Long projectId) {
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

        SyncContext ctx;
        try {
            ctx = contextFactory.build(project, "sequence-align", null);
        } catch (IllegalStateException e) {
            throw new IllegalArgumentException(e.getMessage());
        }

        Result result;
        try (Connection sourceConn = dataSourceManager.getConnection(source);
             Connection targetConn = dataSourceManager.getConnection(target)) {
            result = alignConnections(ctx, sourceConn, targetConn);
        } catch (SQLException e) {
            throw new IllegalArgumentException(e.getMessage() == null
                    ? "error.sequenceAlign.connectionFailed" : e.getMessage());
        }

        log.info("序列对齐完成（项目 {}）：检查 {} 张表，对齐 {} 个序列，已一致 {} 个，"
                        + "跳过 {} 个，失败 {} 个",
                projectId, result.tablesChecked(), result.aligned(), result.alreadyCurrent(),
                result.skipped(), result.failed());
        try {
            stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                    ChangeType.INFO,
                    "序列对齐：检查 " + result.tablesChecked() + " 张表，对齐 " + result.aligned()
                            + " 个序列，已一致 " + result.alreadyCurrent() + " 个，跳过 "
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
        SyncConfig config = ctx.getConfig();
        List<String> problems = new ArrayList<>();
        int tablesChecked = 0;
        int aligned = 0;
        int alreadyCurrent = 0;
        int skipped = 0;
        int failed = 0;
        List<TableRef> tables = selectedTables(ctx, config, sourceConn);

        Map<String, TableSequences> sourceCatalog = null;
        Map<String, TableSequences> targetCatalog = null;
        try {
            if (!tables.isEmpty() && ctx.getTargetSchema() != null
                    && !ctx.getTargetSchema().isBlank()) {
                sourceCatalog = loadSequenceCatalog(sourceConn, sourceSchemas(tables));
                targetCatalog = loadSequenceCatalog(targetConn,
                        List.of(ctx.getTargetSchema()));
            }
        } catch (SQLException | RuntimeException e) {
            // Older or non-standard forks without this pg_depend relation shape fall back
            // to the conservative metadata + pg_get_serial_sequence path below.
            log.debug("序列对齐批量目录查询不可用，回退逐表元数据读取：{}", e.getMessage());
            sourceCatalog = null;
            targetCatalog = null;
        }

        for (TableRef ref : tables) {
            tablesChecked++;
            try {
                if (sourceCatalog != null) {
                    TableSequences sourceTable = sourceCatalog.get(catalogKey(
                            ref.schema(), ref.table()));
                    if (sourceTable == null || sourceTable.columns().isEmpty()) {
                        skipped++;
                        continue;
                    }
                    String targetTable = config.targetTableName(sourceTable.tableName());
                    TableSequences targetTableSequences = targetCatalog.get(catalogKey(
                            ctx.getTargetSchema(), targetTable));
                    for (SequenceColumn column : sourceTable.columns()) {
                        String targetSequence = targetTableSequences == null ? null
                                : targetTableSequences.sequenceFor(column.column());
                        ColumnOutcome outcome = alignResolved(ref, column.column(),
                                sourceConn, targetConn, column.sequence(), targetSequence,
                                problems);
                        switch (outcome) {
                            case ALIGNED -> aligned++;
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
                                ref, sourceName, targetTable, column.getName(), problems);
                        switch (outcome) {
                            case ALIGNED -> aligned++;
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
        return new Result(tablesChecked, aligned, alreadyCurrent, skipped, failed, problems);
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
            unique.putIfAbsent(ref.qualifiedKey().toUpperCase(Locale.ROOT), ref);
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
        return (schema == null ? "" : schema).toLowerCase(Locale.ROOT) + "."
                + (table == null ? "" : table).toLowerCase(Locale.ROOT);
    }

    /**
     * One catalog query per schema returns all serial/identity columns and their owned
     * sequences, keyed by lower-case schema.table.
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
                        entry.columns().add(new SequenceColumn(column, sequence));
                    }
                }
            }
        }
        return byTable;
    }

    private ColumnOutcome alignColumn(SyncContext ctx, Connection sourceConn,
                                      Connection targetConn, TableRef ref,
                                      String sourceName, String targetTable, String column,
                                      List<String> problems) {
        String sourceQualified = ctx.getSourceDialect().qualify(ref.schema(), sourceName);
        String targetQualified = ctx.getTargetDialect().qualify(ctx.getTargetSchema(),
                targetTable);
        String sourceSeq;
        String targetSeq;
        try {
            sourceSeq = lookupSequence(sourceConn, sourceQualified, column);
            targetSeq = lookupSequence(targetConn, targetQualified, column);
        } catch (SQLException e) {
            failedProblem(problems, ref, column, e);
            return ColumnOutcome.FAILED;
        }
        return alignResolved(ref, column, sourceConn, targetConn, sourceSeq, targetSeq,
                problems);
    }

    private ColumnOutcome alignResolved(TableRef ref, String column, Connection sourceConn,
                                        Connection targetConn, String sourceSeq,
                                        String targetSeq, List<String> problems) {
        if (sourceSeq == null) {
            return ColumnOutcome.SKIPPED;
        }
        if (targetSeq == null) {
            problems.add(ref.qualifiedKey() + "." + column + "：目标列没有对应序列");
            return ColumnOutcome.FAILED;
        }
        long[] sourceState;
        long[] targetState;
        try {
            sourceState = readSequenceState(sourceConn, sourceSeq);
            targetState = readSequenceState(targetConn, targetSeq);
        } catch (SQLException e) {
            failedProblem(problems, ref, column, e);
            return ColumnOutcome.FAILED;
        }
        if (sourceState == null || sourceState[1] == 0L) {
            // Source sequence has never been called; there is no allocated value to copy.
            return ColumnOutcome.SKIPPED;
        }
        long sourceLast = sourceState[0];
        long targetLast = targetState == null ? Long.MIN_VALUE : targetState[0];
        boolean targetCalled = targetState != null && targetState[1] != 0L;
        boolean needsAdvance = sourceLast > targetLast
                || (sourceLast == targetLast && !targetCalled);
        if (!needsAdvance) {
            return ColumnOutcome.CURRENT;
        }
        try {
            setSequence(targetConn, targetSeq, sourceLast);
            log.debug("Aligned sequence {} of {}.{} to {}", targetSeq, ref.qualifiedKey(),
                    column, sourceLast);
            return ColumnOutcome.ALIGNED;
        } catch (SQLException e) {
            failedProblem(problems, ref, column, e);
            return ColumnOutcome.FAILED;
        }
    }

    private static void failedProblem(List<String> problems, TableRef ref, String column,
                                      SQLException e) {
        problems.add(ref.qualifiedKey() + "." + column + "：" + e.getMessage());
        log.warn("序列对齐失败（表 {}，列 {}）：{}", ref.qualifiedKey(), column, e.getMessage());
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
     * Reads {@code last_value} and {@code is_called} from a sequence. The sequence name comes
     * from the catalog / {@code pg_get_serial_sequence}, already qualified/quoted, not user
     * input.
     */
    static long[] readSequenceState(Connection conn, String sequence) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT last_value, is_called FROM " + sequence);
             ResultSet rs = ps.executeQuery()) {
            if (!rs.next()) {
                return null;
            }
            return new long[]{rs.getLong(1), rs.getBoolean(2) ? 1L : 0L};
        }
    }

    /** Advances a sequence without ever moving it backwards; nextval returns value + 1. */
    static void setSequence(Connection conn, String sequence, long value) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT setval(?::regclass, ?, true)")) {
            ps.setString(1, sequence);
            ps.setLong(2, value);
            ps.execute();
        }
        if (!conn.getAutoCommit()) {
            conn.commit();
        }
    }
}
