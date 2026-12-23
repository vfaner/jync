package com.qqmu.jync.service.etl;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Types;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import java.text.MessageFormat;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.MessageSource;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.stereotype.Service;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.converter.SqlDialectFactory;
import com.qqmu.jync.service.converter.VendorTypeMap;
import com.qqmu.jync.service.etl.EtlRunResult.Side;
import com.qqmu.jync.service.lob.LobBinder;
import java.util.Map;
import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.service.sync.SqlServerBulkCopyBridge;
import com.qqmu.jync.service.sync.PgCopyBridge;
import com.qqmu.jync.service.sync.PgCopyBinaryRenderer;
import com.qqmu.jync.service.sync.PgCopyRenderer;
import com.qqmu.jync.service.sync.JdbcRowMapper;
import com.qqmu.jync.service.sync.UniqueViolations;
import com.qqmu.jync.service.etl.mongo.MongoFilterParser;
import com.qqmu.jync.util.TargetTableVerifier;

/**
 * Copies the rows of a customer-authored query into a target table.
 *
 * <p>This is deliberately not the real-time sync engine: no cursor probing, no CDC, no
 * structure comparison. The customer owns the extraction SQL and the target table; Jync only
 * streams the result, creates the target table once from the result metadata when it is
 * missing, and reports which side failed. See {@link EtlWriteMode} for what is deleted.
 *
 * <p>An existing target is matched column by column, case-insensitively: the run writes the
 * intersection and reports the rest through {@link EtlRunResult#skippedColumns()} instead of
 * failing on a column the target does not have. A result sharing no column with the target is
 * refused before anything is written, and so is an upsert whose key would be pruned — every
 * such run would insert a duplicate. When the target's columns cannot be read (no metadata
 * privilege), the runner logs a warning and writes every result column, as it always did.
 */
@Service
public class EtlRunner {

    private static final Logger log = LoggerFactory.getLogger(EtlRunner.class);

    /** Matches {@code EtlCheckpoint.keyValue}'s 1024-character column. */
    private static final int MAX_CHECKPOINT_KEY_LENGTH = 1024;

    private final SyncProperties properties;
    private final SqlDialectFactory dialectFactory;
    private final EtlCheckpointStore checkpointStore;
    private final EtlSourceFactory sourceFactory;
    private final Clock clock;

    /** Optional Spring message bundle for localized target-write diagnostics. */
    @Autowired(required = false)
    MessageSource messageSource;

    /** Test-friendly constructor: every source is read through JDBC, as before. */
    public EtlRunner(SqlDialectFactory dialectFactory, EtlCheckpointStore checkpointStore) {
        this(dialectFactory, checkpointStore, (config, connections) ->
                new JdbcEtlSource(connections.open(config), config), new SyncProperties(),
                Clock.systemDefaultZone());
    }

    /** Unit-test entry: default tuning (all fast paths enabled, as in application.yml). */
    public EtlRunner(SqlDialectFactory dialectFactory, EtlCheckpointStore checkpointStore,
                     EtlSourceFactory sourceFactory) {
        this(dialectFactory, checkpointStore, sourceFactory, new SyncProperties(),
                Clock.systemDefaultZone());
    }

    @Autowired
    public EtlRunner(SqlDialectFactory dialectFactory, EtlCheckpointStore checkpointStore,
                     EtlSourceFactory sourceFactory, SyncProperties properties) {
        this(dialectFactory, checkpointStore, sourceFactory, properties,
                Clock.systemDefaultZone());
    }

    EtlRunner(SqlDialectFactory dialectFactory, EtlCheckpointStore checkpointStore,
              EtlSourceFactory sourceFactory, Clock clock) {
        this(dialectFactory, checkpointStore, sourceFactory, new SyncProperties(), clock);
    }

    EtlRunner(SqlDialectFactory dialectFactory, EtlCheckpointStore checkpointStore,
              EtlSourceFactory sourceFactory, SyncProperties properties, Clock clock) {
        this.properties = properties;
        this.dialectFactory = dialectFactory;
        this.checkpointStore = checkpointStore;
        this.sourceFactory = sourceFactory;
        this.clock = clock;
    }

    /** A target-commit callback used for live progress; implementations must never throw. */
    @FunctionalInterface
    public interface ProgressListener {
        void onProgress(long rowsRead, long rowsWritten);
    }

    public EtlRunResult run(EtlTask task, DatabaseConfig sourceConfig,
                            DatabaseConfig targetConfig, EtlConnectionProvider connections) {
        return run(task, sourceConfig, targetConfig, connections, (read, written) -> { });
    }

    public EtlRunResult run(EtlTask task, DatabaseConfig sourceConfig,
                            DatabaseConfig targetConfig, EtlConnectionProvider connections,
                            ProgressListener progress) {
        return run(task, sourceConfig, targetConfig, connections, progress, null);
    }

    public EtlRunResult run(EtlTask task, DatabaseConfig sourceConfig,
                            DatabaseConfig targetConfig, EtlConnectionProvider connections,
                            ProgressListener progress, EtlRunControl.Handle control) {
        return run(task, sourceConfig, targetConfig, connections, progress, control, null);
    }

    /**
     * @param leaseAlive checked between rows; false means another node has taken this task's
     *                   lease over, so continuing would write the same target twice
     */
    public EtlRunResult run(EtlTask task, DatabaseConfig sourceConfig,
                            DatabaseConfig targetConfig, EtlConnectionProvider connections,
                            ProgressListener progress, EtlRunControl.Handle control,
                            java.util.function.BooleanSupplier leaseAlive) {
        long rowsRead = 0;
        long rowsWritten = 0;
        // Live progress is best-effort: one metadata read + two updates per 2,000-row batch
        // is still 30k statements on a 60M-row copy, and the UI only needs a fresh number
        // about once a second. The final flush below always reports the exact totals.
        long lastProgressAt = 0L;
        // Labels of the result columns an existing target does not have. Empty when the table
        // is created by this run, when nothing is missing, or when its columns cannot be read.
        List<String> skippedColumns = List.of();
        EtlSource source = null;
        Connection target = null;
        Side stage = Side.PROGRAM;
        EtlPathStats.Selection pathSelection = new EtlPathStats.Selection();
        long runStartedNanos = System.nanoTime();

        try {
            if (task == null) {
                throw new EtlProgramException("error.etl.task.missing");
            }
            String previousRunResult = task.getLastRunResult();
            // One resolution for the whole run: pre-sql, the extraction, the range condition
            // and post-sql cannot straddle midnight, and an unknown name fails as this task's
            // defect before any connection is opened. Resolution comes before validation so
            // the checks judge the SQL that will actually run — a definition that empties the
            // extraction or the range condition is a program defect, not a target-side error.
            // The entity itself keeps its placeholders.
            task = EtlSqlVariables.resolve(task,
                    !EtlTaskValidation.isNativeMongo(sourceConfig), clock, targetConfig);
            validate(task, sourceConfig, targetConfig);

            DatabaseType sourceType = sourceConfig.effectiveType();
            SqlDialect targetDialect = dialectFactory.forType(
                    targetConfig.effectiveType(), null, targetConfig.resolvedFamily());
            boolean resumable = task.getWriteMode() != null
                    && task.getWriteMode().supportsResume()
                    && notBlank(task.getResumeKeyColumn());
            EtlCheckpointValue checkpoint = resumable
                    ? checkpointStore.load(task.getId()) : null;
            if (checkpoint != null && (checkpoint.isCompleted()
                    || previousRunFailedCheckpointClear(previousRunResult))) {
                // The previous range refresh finished; clearing its checkpoint failed then,
                // so the marker stood in for the deletion (or the previous run ended with
                // error.etl.checkpoint.clear because both clear and marker-save failed while
                // the store was down). Start a fresh generation now instead of resuming past
                // the old high-water mark and silently skipping range updates/deletes.
                checkpoint = null;
                try {
                    checkpointStore.clear(task.getId());
                } catch (RuntimeException e) {
                    log.debug("ETL task {} could not clear the completed range marker; "
                            + "the run will overwrite it: {}", task.getId(), e.toString());
                }
            }
            if (task.getWriteMode() == EtlWriteMode.OVERWRITE) {
                try {
                    checkpointStore.clear(task.getId());
                } catch (RuntimeException e) {
                    // OVERWRITE never reads a checkpoint; a metadata blip must not fail a
                    // copy that will replace the target anyway.
                    log.debug("ETL task {} could not clear a stale checkpoint before overwrite: {}",
                            task.getId(), e.toString());
                }
            }

            // Attribute each open to its own side: an unreachable source or target is a
            // connection failure, not a defect in the task configuration (PROGRAM).
            stage = Side.SOURCE;
            source = sourceFactory.open(sourceConfig, connections);
            stage = Side.TARGET;
            target = connections.open(targetConfig);
            if (targetConfig.effectiveType() == DatabaseType.IOTDB) {
                IotdbTargetAdapter.requireMillisecondPrecision(target);
            }
            // The configured host/port can be an alias for the very instance and schema the
            // source is reading. Ask the databases themselves before OVERWRITE can delete
            // the rows the extraction is about to fetch.
            Connection sourceConnection = source instanceof JdbcEtlSource jdbc
                    ? jdbc.connection() : null;
            if (EtlDatabaseIdentity.sameDatabase(sourceConnection, target,
                    sourceConfig, targetConfig)) {
                // Two containers from one image can answer with an identical weak identity
                // (no V$DATABASE access, DB_UNIQUE_NAME both FREE). What actually loops is
                // reading the table being written, so the overlap decides — not the identity.
                if (EtlTableReferences.reads(task.getSourceSql(), task.getTargetTable(),
                        sourceConfig.resolvedFamily())) {
                    throw new EtlProgramException("error.etl.same.table");
                }
                log.info("ETL task {} reads and writes inside one database; source query does "
                        + "not touch target table '{}', proceeding", task.getId(),
                        task.getTargetTable());
            }
            target.setAutoCommit(false);

            String targetName = EtlSqlSupport.qualified(targetConfig, task.getTargetTable());

            stage = Side.SOURCE;
            try (EtlSourceCursor cursor = source.query(task, checkpoint)) {
                if (control != null) {
                    control.attach(cursor);
                }
                List<EtlSourceColumn> columns = cursor.columns();
                // The bind type is the target's, not the source's: Oracle creates a CLOB for
                // a wide/LONGVARCHAR source column, and the copy loop must bind and NULL-type
                // that column as one — otherwise LobBinder never sees the values it must
                // divert and the placeholder stays on the LONG path (ORA-01461 past 4000
                // bytes, or 2000 for binary).
                List<Integer> targetTypes = targetBindTypes(columns, sourceType, targetDialect);
                // Resolve the key before anything on the target is deleted: a typo must
                // not cost the operator the previous contents.
                int keyIndex = cursor.resumeKeyIndex();
                List<String> columnNames = columnNames(columns);

                stage = Side.TARGET;
                // Upsert keys are resolved against the result labels before the target is
                // created or written: a misspelled key must cost neither a table nor a row.
                List<String> upsertKeys = task.getWriteMode() == EtlWriteMode.UPSERT
                        ? EtlUpsertSql.resolve(columnNames,
                                EtlUpsertSql.parse(task.getUpsertKeyColumns()))
                        : List.of();
                boolean targetExists = EtlSqlSupport.exists(target, targetName,
                        taskTimeout(task));
                if (targetConfig.effectiveType() == DatabaseType.TDENGINE && targetExists
                        && TdengineTargetCheck.isSuperTable(target, targetName)) {
                    // Before keptColumnIndexes / pre-sql / DELETE: a super table refuses an
                    // INSERT without tbname, so a run that got further would have already
                    // removed rows it can never write back.
                    throw new EtlProgramException("error.etl.tdengine.stableTarget:" + targetName);
                }
                // An existing table defines what can be written. Extractions routinely select
                // more than the target carries (or an older table precedes a new column), so
                // the run writes the intersection and reports the rest. All of this is decided
                // before the pre-sql or the write-mode DELETE, so a configuration mistake
                // cannot empty the target it then fails to refill.
                ColumnPlan plan = resolveColumnPlan(target, task, targetName, columnNames,
                        targetTypes, targetExists, targetConfig.effectiveType());
                validateColumnPlan(plan, task, targetName, columnNames, upsertKeys);
                boolean targetCreated = ensureTargetTable(target, targetDialect, sourceType,
                        targetConfig, task.getTargetTable(), targetName, columns, upsertKeys,
                        targetExists, taskTimeout(task));
                // Pre-sql (cleanup, deletions, pre-transformations) runs after the target
                // table exists: its documented example is a DELETE on that table, which a
                // first run would otherwise fail before the table was created. It still runs
                // before the write-mode deletion and before any row is written. A failure is
                // the target's, not the program's.
                //
                // A continuation never replays it: the cursor reads only the keys after the
                // checkpoint, so a cleanup DELETE would remove the rows the first run already
                // committed and the continuation query could never bring them back.
                stage = Side.TARGET;
                boolean preSqlExecuted = false;
                if (task.getPreSql() != null && !task.getPreSql().isBlank()) {
                    if (checkpoint != null) {
                        log.warn("ETL task {} resumes after a checkpoint; skipping pre-sql "
                                + "so it cannot delete rows the first run already loaded",
                                task.getId());
                    } else {
                        executePreOrPost(target, task, task.getPreSql());
                        preSqlExecuted = true;
                    }
                }
                if (targetConfig.effectiveType() == DatabaseType.TDENGINE && !targetExists) {
                    // Jync cannot generate TDengine DDL, so a missing target is not created
                    // by ensureTargetTable — the operator's pre-sql may have created it just
                    // now. Refuse here, before the write-mode DELETE and any row write, so a
                    // missing table still costs nothing.
                    if (!EtlSqlSupport.exists(target, targetName, taskTimeout(task))) {
                        throw new EtlProgramException(
                                "error.etl.tdengine.targetTableMissing:" + targetName);
                    }
                    if (TdengineTargetCheck.isSuperTableIfKnown(target, targetName)) {
                        // The pre-SQL may have created a super table. Refuse it here with the
                        // same message the pre-existing case uses, instead of letting the
                        // first INSERT surface the server's raw "tbname required" error.
                        throw new EtlProgramException(
                                "error.etl.tdengine.stableTarget:" + targetName);
                    }
                }
                if (targetConfig.effectiveType() == DatabaseType.IOTDB && !targetExists) {
                    // IoTDB table DDL is not generated by Jync. The pre-SQL may have created
                    // the table just now; otherwise refuse before any row is written.
                    if (!EtlSqlSupport.exists(target, targetName, taskTimeout(task))) {
                        throw new EtlProgramException(
                                "error.etl.iotdb.targetTableMissing:" + targetName);
                    }
                }
                if (preSqlExecuted) {
                    // The pre-SQL may have created the missing IoTDB/TDengine table or
                    // changed the target's columns (including one Jync created this run);
                    // re-read its layout now so extra extraction columns are pruned instead
                    // of failing the first INSERT.
                    plan = resolveColumnPlan(target, task, targetName, columnNames,
                            targetTypes, true, targetConfig.effectiveType());
                    validateColumnPlan(plan, task, targetName, columnNames, upsertKeys);
                }
                int[] keptIndexes = plan.keptIndexes();
                List<String> writeColumns = plan.columns();
                List<Integer> writeTypes = new ArrayList<>(plan.types());
                skippedColumns = plan.skipped();
                List<EtlSourceColumn> writeSources = keptIndexes == null
                        ? columns : pick(columns, keptIndexes);
                List<String> writeTypeNames = new ArrayList<>(writeColumns.size());
                for (int i = 0; i < writeColumns.size(); i++) {
                    EtlSourceColumn sourceInfo = i < writeSources.size()
                            ? writeSources.get(i) : null;
                    writeTypeNames.add(sourceInfo == null ? null : sourceInfo.typeName());
                }
                List<Integer> convertIndexes = new ArrayList<>();
                List<EtlColumnTypes.Kind> convertKinds = new ArrayList<>();
                List<EtlColumnTypes.Temporal> convertTemporals = new ArrayList<>();
                for (int i = 0; i < writeColumns.size(); i++) {
                    EtlTargetColumn info = plan.targetColumns()
                            .get(writeColumns.get(i).toLowerCase(Locale.ROOT));
                    EtlSourceColumn sourceInfo = i < writeSources.size()
                            ? writeSources.get(i) : null;
                    if (info == null || sourceInfo == null
                            || !EtlColumnTypes.supportsConversion(sourceInfo, info)) {
                        continue;
                    }
                    // The existing target column decides the bind type for these families:
                    // a converted OffsetDateTime must be bound as TIMESTAMP_WITH_TIMEZONE,
                    // a 0/1 Boolean as the target BOOLEAN, and a number with the target width.
                    writeTypes.set(i, VendorTypeMap.bindType(targetConfig.effectiveType(),
                            info.jdbcType(), info.typeName()));
                    convertIndexes.add(i);
                    EtlColumnTypes.Kind kind = EtlColumnTypes.kind(info.jdbcType(),
                            info.typeName());
                    convertKinds.add(kind);
                    convertTemporals.add(kind == EtlColumnTypes.Kind.TEMPORAL
                            ? EtlColumnTypes.temporalShape(info.jdbcType(), info.typeName())
                            : null);
                }
                int[] convertPositions = convertIndexes.stream().mapToInt(Integer::intValue)
                        .toArray();
                EtlColumnTypes.Kind[] convertKindsArray = convertKinds.toArray(
                        new EtlColumnTypes.Kind[0]);
                EtlColumnTypes.Temporal[] convertTemporalsArray = convertTemporals.toArray(
                        new EtlColumnTypes.Temporal[0]);

                String insertSql = insertSql(targetName, writeColumns);
                String nativeUpsertSql = task.getWriteMode() == EtlWriteMode.UPSERT
                        ? EtlUpsertSql.nativeUpsert(targetConfig.effectiveType(), targetName,
                                writeColumns, upsertKeys)
                        : null;
                boolean keyGuaranteed = targetCreated && !preSqlExecuted;
                if (nativeUpsertSql != null && !keyGuaranteed
                        && !EtlUpsertIndexes.coversKeys(target, targetName, upsertKeys,
                                targetConfig.effectiveType())) {
                    // A target without a unique index on exactly the keys cannot make a
                    // repeated key collide: ON DUPLICATE KEY UPDATE would insert a second copy
                    // instead of updating the first. A pre-SQL that recreated the table can
                    // also drop the primary key Jync just created, so re-check after it ran.
                    log.info("ETL target {} has no unique index on {}, using the emulated upsert",
                            targetName, upsertKeys);
                    nativeUpsertSql = null;
                }
                boolean emulatedUpsert = task.getWriteMode() == EtlWriteMode.UPSERT
                        && nativeUpsertSql == null;
                // PostgreSQL-family drivers abort the whole transaction on a failed statement.
                // An INSERT that loses a race with a concurrent writer must therefore be
                // rolled back to a savepoint before its probe/UPDATE can run on the same
                // connection; other families keep the statement-level-error behavior.
                boolean upsertInsertSavepoint = emulatedUpsert
                        && targetConfig.resolvedFamily()
                                == DatabaseType.DialectFamily.POSTGRES;
                String writeSql = nativeUpsertSql != null ? nativeUpsertSql : insertSql;
                // Oracle 直接路径（与同步基线同口径）：仅原生 Oracle 预置的 APPEND 插入
                // 捷径加 APPEND_VALUES 提示；提示是建议性的，不适用的形状自动回落；
                // 直接路径跳过 INSERT 触发器并持表级锁至提交，可用同一总开关关闭。
                if (task.getWriteMode() == EtlWriteMode.APPEND && nativeUpsertSql == null
                        && targetConfig.effectiveType() == DatabaseType.ORACLE
                        && properties.isOracleDirectPathBaseline()) {
                    writeSql = targetDialect.directPathInsertSql(writeSql);
                }
                String updateSql = emulatedUpsert
                        ? EtlUpsertSql.update(targetName, writeColumns, upsertKeys) : null;

                // The emulation binds the SET values first, then the key, in the configured
                // key order; both lists are constant for the whole run. The positions index
                // the written row (already pruned), not the full extraction result.
                List<Integer> updateIndexes = emulatedUpsert
                        ? upsertBindingIndexes(writeColumns, upsertKeys) : List.of();
                // Both upsert forms match a row by its key, so both need the key positions:
                // the emulation binds them, the NULL check rejects a row without them.
                List<Integer> keyIndexes = upsertKeys.stream()
                        .map(writeColumns::indexOf).toList();
                List<Integer> updateTypes = updateIndexes.stream()
                        .map(writeTypes::get).toList();
                List<Integer> keyTypes = keyIndexes.stream().map(writeTypes::get).toList();
                // A target created by an external migration tool keeps its Oracle-flavoured
                // blob columns; only the catalog tells them apart from bytea, and the driver
                // declares a different parameter type for each. Resolved once per run for the
                // written columns, then picked per statement (UPDATE / probe) by position.
                boolean[] writeBlobFlags = blobFlags(writeColumns,
                        blobColumns(target, targetDialect, targetConfig, task.getTargetTable(),
                                writeTypes));
                boolean[] updateBlobFlags = pickFlags(writeBlobFlags, updateIndexes);
                boolean[] keyBlobFlags = pickFlags(writeBlobFlags, keyIndexes);
                boolean typeRisk = false;
                for (int i = 0; i < writeColumns.size(); i++) {
                    EtlTargetColumn targetInfo = plan.targetColumns()
                            .get(writeColumns.get(i).toLowerCase(Locale.ROOT));
                    if (targetInfo == null || i >= writeSources.size()) {
                        continue;
                    }
                    EtlSourceColumn sourceInfo = writeSources.get(i);
                    if (!EtlColumnTypes.compatible(sourceInfo, targetInfo)) {
                        typeRisk = true;
                        break;
                    }
                    // Same-family narrowing (e.g. VARCHAR(100) -> VARCHAR(20), BIGINT -> INT)
                    // is legal to bind but may reject a value; keep row diagnostics available.
                    if (targetInfo.precision() > 0 && targetInfo.precision() < 1_000_000_000
                            && sourceInfo.size() != null && sourceInfo.size() > 0
                            && sourceInfo.size() > targetInfo.precision()) {
                        typeRisk = true;
                        break;
                    }
                }
                WriteFailureContext writeContext = new WriteFailureContext(targetName,
                        writeColumns, writeSources, plan.targetColumns(), typeRisk,
                        new DiagnosticText(messageSource, diagnosticLocale()));
                // Rows of the transaction being written. Only the emulation needs them: its
                // UPDATEs are queued, and their counts alone cannot tell a missing key from an
                // unchanged row, so the values are kept until the batch has been sent.
                List<Object[]> pendingUpsertRows = new ArrayList<>();
                // The general PreparedStatement batch path keeps the rows until the batch
                // executes so a failed batch can be replayed row by row for diagnostics.
                List<Object[]> batchRows = new ArrayList<>();

                // PG COPY 快路径（ETL 版）：仅 APPEND + 不可续跑 + 非模拟 upsert + 无流式
                // LOB 列 + 原生 PG 目标。续跑任务保持批量 INSERT——COPY 段提交后无法
                // 按行回退到检查点语义。段失败回落批量（同连接回滚后重放缓冲行）。
                // Binary COPY encoding follows the target column catalog when it is
                // available: a jsonb target needs its version byte, a text target does not,
                // and openGauss reports DATE[] as _timestamp. Missing target metadata keeps
                // the source-derived types.
                List<Integer> binaryTypes = new ArrayList<>(writeTypes);
                List<String> binaryTypeNames = new ArrayList<>(writeTypeNames);
                Map<String, EtlTargetColumn> binaryTargetInfo = plan.targetColumns();
                if (binaryTargetInfo.isEmpty()) {
                    // The target table may have just been created by ensureTargetTable (or a
                    // pre-sql); read its actual layout now so JSONB/array columns get the
                    // target wire format instead of the source bind type.
                    TargetColumns inspected = targetColumns(target, targetName,
                            targetConfig.effectiveType(), taskTimeout(task));
                    if (inspected != null) {
                        binaryTargetInfo = inspected.columns();
                    }
                }
                if (!binaryTargetInfo.isEmpty()) {
                    for (int i = 0; i < writeColumns.size(); i++) {
                        EtlTargetColumn info = binaryTargetInfo
                                .get(writeColumns.get(i).toLowerCase(Locale.ROOT));
                        if (info != null && info.typeName() != null
                                && !info.typeName().isBlank()) {
                            binaryTypes.set(i, PgCopyBinaryRenderer.targetJdbcType(
                                    info.jdbcType(), info.typeName()));
                            binaryTypeNames.set(i, info.typeName());
                        }
                    }
                }
                boolean targetBinaryCapable = PgCopyBridge.availableForBinaryCopy(target,
                        targetConfig.getType());
                boolean rendererSupportsBinary = PgCopyBinaryRenderer.supportsAll(
                        binaryTypes, binaryTypeNames);
                // A jsonb/json source maps to LONGVARCHAR on the bind side, which the generic
                // stream-LOB guard would treat as an unstreamable CLOB. When the target catalog
                // maps it back to a binary-safe type, binary COPY can encode it instead.
                boolean streamLobBlocks = PgCopyBridge.hasStreamLobType(writeTypes)
                        && !(targetBinaryCapable && rendererSupportsBinary);
                String baseEtlCopySql = task.getWriteMode() == EtlWriteMode.APPEND
                        && !resumable && !emulatedUpsert
                        && !streamLobBlocks
                        && PgCopyBridge.familySupported(targetConfig.getType())
                        ? targetDialect.getCopyInSqlQualified(targetName, writeColumns)
                        : null;
                boolean etlBinaryCopy = baseEtlCopySql != null
                        && targetBinaryCapable && rendererSupportsBinary;
                // Binary columns on a non-native fork (openGauss A-compat blob) are left to
                // the bind path unless the BINARY renderer can encode every column; native
                // PostgreSQL keeps its \x CSV form.
                boolean etlCopyAllowed = baseEtlCopySql != null
                        && (targetConfig.effectiveType() == DatabaseType.POSTGRESQL
                                || etlBinaryCopy
                                || !PgCopyBridge.hasBinaryType(writeTypes));
                String etlCopySql = etlCopyAllowed
                        ? PgCopyBridge.copyInSqlWithFormat(baseEtlCopySql, etlBinaryCopy)
                        : null;
                boolean pgCopyEtl = etlCopySql != null
                        && (etlBinaryCopy
                            || PgCopyBridge.available(target, targetConfig.getType()));
                // SQL Server BulkCopy（ETL 版）：同一套门槛（APPEND、不可续跑、非模拟
                // upsert、无流式 LOB、原生 mssql 连接）；额外要求列未被裁剪——precision/
                // scale 按源结果集序号取，裁剪后的行与元数据对不上，宁可留在批量路径。
                boolean mssqlBulkEtl = !pgCopyEtl
                        && task.getWriteMode() == EtlWriteMode.APPEND && !resumable
                        && !emulatedUpsert && keptIndexes == null
                        && !PgCopyBridge.hasStreamLobType(writeTypes)
                        && targetConfig.effectiveType() == DatabaseType.SQLSERVER
                        && properties.isMssqlBulkBaseline()
                        && SqlServerBulkCopyBridge.available(target);
                Map<String, Integer> bulkTypeByColumn = null;
                Map<String, int[]> bulkPrecisionScale = null;
                List<Object[]> bulkBuffered = new ArrayList<>();
                if (mssqlBulkEtl) {
                    bulkTypeByColumn = new java.util.HashMap<>();
                    for (int i = 0; i < writeColumns.size(); i++) {
                        bulkTypeByColumn.put(writeColumns.get(i), writeTypes.get(i));
                    }
                }
                List<Object[]> copyBuffered = new ArrayList<>();
                long copySegmentBytes = properties.getPgCopySegmentBytes();
                long copyBytes = 0L;
                // Same protection as the sync path: a PG fork may expose the COPY API and
                // reject the CSV form. After two consecutive failures the rest of the run
                // uses the batched insert instead of retrying COPY for every segment.
                boolean etlCopyBroken = false;
                int etlCopyFailures = 0;
                // Same latch for SQL Server BulkCopy: a target that rejects the bulk stream
                // should not pay a failed bulk round trip and rollback on every segment.
                boolean mssqlBulkBroken = false;
                int mssqlBulkFailures = 0;
                // MySQL family: LOAD DATA LOCAL INFILE for APPEND/OVERWRITE/RANGE_OVERWRITE,
                // and (for UPSERT) load into a key-less temporary staging table then merge
                // with one ON DUPLICATE KEY UPDATE statement. Excludes Doris (no clause).
                boolean mysqlBulkAvailable = properties.isMysqlLoadDataBaseline()
                        && targetConfig.effectiveType() != null
                        && targetConfig.effectiveType().getFamily()
                                == DatabaseType.DialectFamily.MYSQL
                        && targetConfig.effectiveType() != DatabaseType.DORIS
                        && !emulatedUpsert
                        && !EtlMySqlLoadData.hasTemporalWithZone(columns, writeTypes)
                        && EtlMySqlLoadData.localInfileEnabled(target, targetConfig);
                boolean mysqlLoadDirect = mysqlBulkAvailable
                        && task.getWriteMode() != EtlWriteMode.UPSERT;
                // If a fallback rolls back the transaction, a DELETE issued for OVERWRITE /
                // RANGE_OVERWRITE in the same transaction must be replayed before inserting
                // the buffered rows, or old rows would survive alongside the new ones.
                boolean reDeleteOnFallback = task.getWriteMode() == EtlWriteMode.OVERWRITE
                        || (task.getWriteMode() == EtlWriteMode.RANGE_OVERWRITE
                                && checkpoint == null);
                // Once the first segment commits, the DELETE is durable and a later segment's
                // rollback no longer undoes it: re-running DELETE then would wipe the rows
                // earlier segments already loaded. Only true while the DELETE is still in
                // the uncommitted first segment.
                boolean deleteCommitted = false;
                boolean mysqlUpsertStaging = mysqlBulkAvailable
                        && task.getWriteMode() == EtlWriteMode.UPSERT
                        && nativeUpsertSql != null;
                List<Object[]> mysqlBuffered = new ArrayList<>();
                // IoTDB's table model takes an unrestricted multi-row INSERT, while its
                // 2.0.10 driver executes a JDBC batch as N separate statements. Buffer APPEND
                // rows and send one prepared multi-row statement per segment instead.
                boolean iotdbMultiRow = targetConfig.effectiveType() == DatabaseType.IOTDB
                        && task.getWriteMode() == EtlWriteMode.APPEND
                        && !emulatedUpsert;
                List<Object[]> iotdbBuffered = new ArrayList<>();
                boolean mysqlLoadBroken = false;
                int mysqlLoadFailures = 0;
                String mysqlStagingTable = null;
                boolean mysqlStagingCreated = false;
                if (mysqlUpsertStaging) {
                    mysqlStagingTable = EtlMySqlLoadData.newStagingName(task.getId());
                }
                EtlPathStats.Path selectedPath;
                EtlPathStats.Reason selectedReason = null;
                if (emulatedUpsert) {
                    selectedPath = EtlPathStats.Path.EMULATED_UPSERT;
                } else if (pgCopyEtl) {
                    selectedPath = EtlPathStats.Path.PG_COPY;
                } else if (mssqlBulkEtl) {
                    selectedPath = EtlPathStats.Path.MSSQL_BULK_COPY;
                } else if (mysqlLoadDirect) {
                    selectedPath = EtlPathStats.Path.MYSQL_LOAD_DATA;
                } else if (mysqlUpsertStaging) {
                    selectedPath = EtlPathStats.Path.MYSQL_STAGING_UPSERT;
                } else if (iotdbMultiRow) {
                    selectedPath = EtlPathStats.Path.IOTDB_MULTI_ROW;
                } else if (nativeUpsertSql != null) {
                    selectedPath = EtlPathStats.Path.NATIVE_UPSERT;
                } else {
                    selectedPath = EtlPathStats.Path.BATCH_INSERT;
                    if (task.getWriteMode() == EtlWriteMode.APPEND) {
                        if (resumable) {
                            selectedReason = EtlPathStats.Reason.RESUMABLE;
                        } else if (PgCopyBridge.hasStreamLobType(writeTypes)) {
                            selectedReason = EtlPathStats.Reason.STREAM_LOB;
                        } else if (targetConfig.effectiveType() != null
                                && targetConfig.effectiveType().getFamily()
                                        == DatabaseType.DialectFamily.POSTGRES
                                && targetConfig.effectiveType() != DatabaseType.POSTGRESQL
                                && PgCopyBridge.hasBinaryType(writeTypes)) {
                            selectedReason = EtlPathStats.Reason.BINARY_COLUMNS;
                        } else if (targetConfig.effectiveType() == DatabaseType.SQLSERVER
                                && !properties.isMssqlBulkBaseline()) {
                            selectedReason = EtlPathStats.Reason.BULK_DISABLED;
                        } else {
                            selectedReason = EtlPathStats.Reason.STANDARD_PATH;
                        }
                    } else if (task.getWriteMode() == EtlWriteMode.UPSERT) {
                        selectedReason = EtlPathStats.Reason.STANDARD_PATH;
                    } else {
                        selectedReason = EtlPathStats.Reason.WRITE_MODE;
                    }
                }
                pathSelection.select(selectedPath, selectedReason);
                // Every target metadata probe (column plan, pre-SQL re-read, blob/unique-index
                // checks, binary COPY layout) has now run. Only delete after all of them: a
                // metadata query that fails on PostgreSQL aborts the transaction and
                // safeRollback() would silently undo an already-issued DELETE, letting the run
                // commit new rows beside the old ones.
                deleteForWriteMode(target, task, targetName, checkpoint);
                // Bulk paths use the larger segment budget; the historical batch size otherwise.
                int flushLimit = iotdbMultiRow
                        ? IotdbTargetAdapter.segmentRowLimit(bulkBatchLimit(),
                                writeColumns.size())
                        : (pgCopyEtl || mssqlBulkEtl || mysqlLoadDirect || mysqlUpsertStaging)
                                ? bulkBatchLimit() : properties.getBatchSize();

                stage = Side.TARGET;
                // Temporary LOBs bound into a batch stay alive until it executes, then are
                // freed; the finally below also covers the error paths.
                LobBinder.Tracker lobTracker = LobBinder.newTracker();
                // The IoTDB APPEND writer binds its own multi-row statement and quotes the
                // result column names; preparing the generic single-row SQL here would reject
                // reserved/special column names before the writer ever sees the segment.
                try (PreparedStatement insert = iotdbMultiRow ? null
                        : target.prepareStatement(writeSql);
                     PreparedStatement update = updateSql == null ? null
                             : target.prepareStatement(updateSql);
                     PreparedStatement probe = emulatedUpsert
                             ? target.prepareStatement(
                                     EtlUpsertSql.selectByKey(targetName, upsertKeys))
                             : null) {
                    if (mysqlUpsertStaging) {
                        try (Statement staging = target.createStatement()) {
                            staging.execute(EtlMySqlLoadData.stagingCreateSql(
                                    mysqlStagingTable, writeColumns, targetName));
                            mysqlStagingCreated = true;
                        } catch (SQLException e) {
                            // A target account without CREATE TEMPORARY TABLES (or a fork
                            // refusing the syntax) keeps the existing per-row native upsert.
                            log.warn("ETL task {}: could not create MySQL staging table; "
                                    + "using native upsert instead: {}",
                                    task.getId(), e.getMessage());
                            safeRollback(target);
                            mysqlUpsertStaging = false;
                            mysqlStagingTable = null;
                            pathSelection.fallback(nativeUpsertSql != null
                                    ? EtlPathStats.Path.NATIVE_UPSERT
                                    : EtlPathStats.Path.BATCH_INSERT,
                                    EtlPathStats.Reason.STAGING_UNAVAILABLE);
                        }
                    }
                    if (mssqlBulkEtl) {
                        // Precision/scale come from the TARGET column types via the prepared
                        // statement; when the driver cannot answer, the bulk path is turned
                        // off rather than sending decimal 0/0 and truncating values.
                        try {
                            java.sql.ParameterMetaData pmd = insert.getParameterMetaData();
                            bulkPrecisionScale = new java.util.HashMap<>();
                            for (int i = 0; i < writeColumns.size(); i++) {
                                bulkPrecisionScale.put(writeColumns.get(i),
                                        new int[]{pmd.getPrecision(i + 1), pmd.getScale(i + 1)});
                            }
                        } catch (Exception e) {
                            log.debug("Parameter metadata unavailable; keeping ETL on batched "
                                    + "inserts: {}", e.getMessage());
                            mssqlBulkEtl = false;
                            bulkPrecisionScale = null;
                            pathSelection.fallback(EtlPathStats.Path.BATCH_INSERT,
                                    EtlPathStats.Reason.FALLBACK);
                        }
                    }
                    int pending = 0;
                    int keyType = Types.NULL;
                    String keyValue = null;
                    Integer timeout = task.getTimeoutSeconds();
                    if (timeout != null && timeout > 0) {
                        // A statement property, not a per-row one: setting it inside the batch
                        // loop repeats the same driver call once per row.
                        if (insert != null) {
                            insert.setQueryTimeout(timeout);
                        }
                        if (update != null) {
                            update.setQueryTimeout(timeout);
                        }
                        if (probe != null) {
                            probe.setQueryTimeout(timeout);
                        }
                    }

                    while (true) {
                        if (leaseAlive != null && !leaseAlive.getAsBoolean()) {
                            safeRollback(target);
                            return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead,
                                    rowsWritten, EtlRunResult.failure(rowsRead, rowsWritten,
                                            Side.PROGRAM, "error.etl.leaseLost"));
                        }
                        if (control != null && control.isCancelled()) {
                            safeRollback(target);
                            return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead,
                                    rowsWritten, EtlRunResult.canceled(rowsRead, rowsWritten,
                                            control.cancelReason()));
                        }
                        // Set before the fetch: the loop leaves the stage at TARGET after each
                        // row's insert, so a next() that throws was blamed on the target.
                        stage = Side.SOURCE;
                        if (!cursor.next()) {
                            break;
                        }
                        rowsRead++;
                        // The full result row is still read: the resume key may be a
                        // source-only column the target does not have.
                        Object[] values = new Object[columns.size()];
                        for (int i = 1; i <= columns.size(); i++) {
                            values[i - 1] = cursor.getObject(i);
                        }
                        Object[] row = keptIndexes == null ? values : pick(values, keptIndexes);
                        for (int c = 0; c < convertPositions.length; c++) {
                            int index = convertPositions[c];
                            Object value = row[index];
                            if (value != null) {
                                Object converted = EtlColumnTypes.convert(value,
                                        convertKindsArray[c], convertTemporalsArray[c]);
                                if (converted != value) {
                                    row[index] = converted;
                                } else if (convertKindsArray[c]
                                        == EtlColumnTypes.Kind.BOOLEAN
                                        && value instanceof Number) {
                                    // A numeric value other than 0/1 cannot become a Boolean;
                                    // the target BOOLEAN bind type would otherwise coerce any
                                    // non-zero number to TRUE in the binder.
                                    throw new EtlProgramException(
                                            "error.etl.target.booleanNot01:"
                                                    + writeColumns.get(index) + "=" + value);
                                }
                            }
                        }
                        for (int index : keyIndexes) {
                            if (row[index] == null) {
                                // An upsert matches a row by its key; a NULL key matches
                                // nothing, so the row would be inserted again on every run.
                                // The index is a position in the written row, which is pruned;
                                // naming the full result's column there would blame an
                                // unrelated source-only column.
                                throw new EtlProgramException(
                                        "error.etl.upsertKey.null:" + writeColumns.get(index));
                            }
                        }
                        if (keyIndex > 0) {
                            keyType = columns.get(keyIndex - 1).jdbcType();
                            // The driver's own text unless it cannot be read back — Oracle
                            // renders temporal columns through NLS formats, which the resume
                            // binder cannot parse (see JdbcEtlSource.resumeKeyText). A native
                            // Mongo cursor is not a driver: its text is already
                            // MongoResumeKeyCodec's canonical encoding (an ISO instant for a
                            // date), and rewriting it to a wall clock would make decode()
                            // reject every continuation as "error.etl.mongo.resume.invalid".
                            Object rawKey = values[keyIndex - 1];
                            // A String key already holds the driver text; only types whose
                            // getString rendering differs (temporal, numeric, binary) need
                            // the second getter call.
                            String driverText = rawKey instanceof String text
                                    ? text : cursor.getString(keyIndex);
                            boolean keyParsable = true;
                            if (sourceType == DatabaseType.MONGODB_NATIVE) {
                                keyValue = driverText;
                            } else {
                                JdbcEtlSource.ResumeKey resume = JdbcEtlSource.resumeKey(
                                        keyType, rawKey, driverText);
                                keyValue = resume.text();
                                keyParsable = resume.parsable();
                            }
                            if (resumable && keyValue != null
                                    && sourceType != DatabaseType.MONGODB_NATIVE
                                    && !keyParsable) {
                                // A checkpoint text the binder cannot read makes EVERY later
                                // run fail before it copies a row (e.g. a MySQL TIME beyond
                                // 24h: the cursor keeps the server literal, which no JDBC
                                // Time can carry). Refuse now, name the column, and let the
                                // operator pick another resume key.
                                checkpointStore.clear(task.getId());
                                throw new EtlProgramException(
                                        "error.etl.resumeKey.unbindable:"
                                                + columnNames.get(keyIndex - 1));
                            }
                            if (resumable && keyValue == null) {
                                // The continuation query filters with `key > ?`, which never
                                // matches NULL. Copying this row now and then excluding it from
                                // every continuation is silent row loss that still reports
                                // SUCCESS — fail the full run while the NULL is still visible.
                                // Clear whatever an earlier batch saved: a checkpoint would let
                                // the retry resume past this row and report success again.
                                checkpointStore.clear(task.getId());
                                throw new EtlProgramException("error.etl.resumeKey.null:"
                                        + columnNames.get(keyIndex - 1));
                            }
                            if (resumable && keyValue.length() > MAX_CHECKPOINT_KEY_LENGTH) {
                                // The checkpoint column cannot store it. Detecting this at the
                                // row keeps the run from committing a batch it can never record,
                                // which would replay (and duplicate) that batch on every retry.
                                throw new EtlProgramException("error.etl.resumeKey.tooLong:"
                                        + columnNames.get(keyIndex - 1));
                            }
                        }
                        stage = Side.TARGET;
                        if (emulatedUpsert) {
                            queueUpsertRow(update, updateTypes, updateIndexes,
                                    row, targetDialect, lobTracker, pendingUpsertRows,
                                    updateBlobFlags);
                        } else if (pgCopyEtl) {
                            copyBuffered.add(row);
                            copyBytes += etlCopyRowBytes(row);
                        } else if (mssqlBulkEtl) {
                            bulkBuffered.add(row);
                        } else if (mysqlLoadDirect || mysqlUpsertStaging) {
                            mysqlBuffered.add(row);
                        } else if (iotdbMultiRow) {
                            iotdbBuffered.add(row);
                        } else if (typeRisk) {
                            batchRows.add(row);
                        } else {
                            bindRow(insert, writeTypes, row, targetDialect, lobTracker,
                                    writeBlobFlags);
                            insert.addBatch();
                        }
                        pending++;

                        if (pending >= flushLimit
                                || (pgCopyEtl && copySegmentBytes > 0 && pending > 0
                                    && copyBytes >= copySegmentBytes)) {
                            stage = Side.TARGET;
                            if (emulatedUpsert) {
                                // One round trip for the transaction's UPDATEs, then the
                                // insert path only for the keys the batch could not update.
                                try {
                                    flushUpsertRows(target, upsertInsertSavepoint, update,
                                            insert, probe, writeTypes, keyTypes, keyIndexes,
                                            updateTypes, updateIndexes, pendingUpsertRows,
                                            targetDialect, lobTracker, writeBlobFlags,
                                            keyBlobFlags, updateBlobFlags);
                                } catch (SQLException e) {
                                    throw describeBufferedFailure(writeContext,
                                            rowsRead - pending + 1, pending,
                                            pendingUpsertRows, e);
                                }
                            } else if (pgCopyEtl) {
                                boolean attempted = !etlCopyBroken;
                                boolean ok = flushEtlCopySegment(target, etlCopySql, targetName,
                                        insert, writeTypes, writeTypeNames, binaryTypes,
                                        binaryTypeNames, writeBlobFlags,
                                        targetDialect, lobTracker, copyBuffered, task,
                                        etlCopyBroken, etlBinaryCopy,
                                        reDeleteOnFallback && !deleteCommitted,
                                        rowsRead - pending + 1, writeContext);
                                if (attempted) {
                                    if (ok) {
                                        etlCopyFailures = 0;
                                    } else if (++etlCopyFailures >= 2) {
                                        etlCopyBroken = true;
                                        pathSelection.fallback(EtlPathStats.Path.BATCH_INSERT,
                                                EtlPathStats.Reason.FALLBACK);
                                        log.warn("ETL task {}: PG COPY failed twice; keeping "
                                                + "the batched insert for the rest of the run",
                                                task.getId());
                                    }
                                }
                            } else if (mssqlBulkEtl) {
                                boolean attempted = !mssqlBulkBroken;
                                boolean ok = flushEtlBulkSegment(target, targetName,
                                        writeColumns, bulkTypeByColumn, bulkPrecisionScale,
                                        insert, writeTypes, writeBlobFlags, targetDialect,
                                        lobTracker, bulkBuffered, task, mssqlBulkBroken,
                                        reDeleteOnFallback && !deleteCommitted,
                                        rowsRead - pending + 1, writeContext);
                                if (attempted) {
                                    if (ok) {
                                        mssqlBulkFailures = 0;
                                    } else if (++mssqlBulkFailures >= 2) {
                                        mssqlBulkBroken = true;
                                        pathSelection.fallback(EtlPathStats.Path.BATCH_INSERT,
                                                EtlPathStats.Reason.FALLBACK);
                                        log.warn("ETL task {}: SQL Server bulk copy failed twice; "
                                                + "keeping the batched insert for the rest of the "
                                                + "run", task.getId());
                                    }
                                }
                            } else if (mysqlLoadDirect || mysqlUpsertStaging) {
                                boolean attempted = !mysqlLoadBroken;
                                boolean ok = flushEtlMySqlSegment(target, task, targetName,
                                        writeColumns, writeTypes, writeBlobFlags, targetDialect,
                                        lobTracker, mysqlBuffered, insert,
                                        mysqlUpsertStaging ? mysqlStagingTable : null,
                                        upsertKeys, mysqlLoadBroken,
                                        reDeleteOnFallback && !deleteCommitted,
                                        rowsRead - pending + 1, writeContext);
                                if (attempted) {
                                    if (ok) {
                                        mysqlLoadFailures = 0;
                                    } else if (++mysqlLoadFailures >= 2) {
                                        mysqlLoadBroken = true;
                                        pathSelection.fallback(mysqlUpsertStaging
                                                        ? EtlPathStats.Path.NATIVE_UPSERT
                                                        : EtlPathStats.Path.BATCH_INSERT,
                                                EtlPathStats.Reason.FALLBACK);
                                        log.warn("ETL task {}: MySQL LOAD DATA failed twice; "
                                                + "using batched INSERT for the rest of the run",
                                                task.getId());
                                    }
                                }
                            } else if (iotdbMultiRow) {
                                IotdbTargetAdapter.insertSegment(target, targetName,
                                        writeColumns, writeTypes, writeBlobFlags, targetDialect,
                                        lobTracker, iotdbBuffered, timeout);
                            } else if (typeRisk) {
                                executeInsertBatch(target, insert, batchRows,
                                        rowsRead - pending + 1, writeTypes, targetDialect,
                                        lobTracker, writeBlobFlags, writeContext);
                            } else {
                                insert.executeBatch();
                            }
                            // A slow batch can outlive its lease: another node may already
                            // have claimed the task and be copying from the same checkpoint.
                            // Committing now would duplicate the batch (and a checkpoint
                            // saved after it would move the shared resume position twice),
                            // so give up the transaction instead.
                            if (leaseAlive != null && !leaseAlive.getAsBoolean()) {
                                safeRollback(target);
                                return recordEtlPath(task, pathSelection, runStartedNanos,
                                        rowsRead, rowsWritten, EtlRunResult.failure(rowsRead,
                                                rowsWritten, Side.PROGRAM,
                                                "error.etl.leaseLost"));
                            }
                            if (control != null && control.isCancelled()) {
                                safeRollback(target);
                                return recordEtlPath(task, pathSelection, runStartedNanos,
                                        rowsRead, rowsWritten, EtlRunResult.canceled(rowsRead,
                                                rowsWritten, control.cancelReason()));
                            }
                            target.commit();
                            deleteCommitted = true;
                            lobTracker.releaseAll();
                            batchRows.clear();
                            rowsWritten += pending;
                            pending = 0;
                            copyBytes = 0L;
                            long nowMs = System.currentTimeMillis();
                            if (nowMs - lastProgressAt >= 1000L) {
                                lastProgressAt = nowMs;
                                progress.onProgress(rowsRead, rowsWritten);
                            }
                            stage = Side.PROGRAM;
                            // Only after the commit: a checkpoint written for an uncommitted
                            // batch would skip those rows on restart (at-least-once, not
                            // at-most-once). keyType/keyValue hold the last row of the batch.
                            saveCheckpoint(task, resumable, keyType, keyValue);
                        }
                    }

                    if (pending > 0) {
                        stage = Side.TARGET;
                        if (emulatedUpsert) {
                            try {
                                flushUpsertRows(target, upsertInsertSavepoint, update, insert,
                                        probe, writeTypes, keyTypes, keyIndexes, updateTypes,
                                        updateIndexes, pendingUpsertRows, targetDialect,
                                        lobTracker, writeBlobFlags, keyBlobFlags,
                                        updateBlobFlags);
                            } catch (SQLException e) {
                                throw describeBufferedFailure(writeContext,
                                        rowsRead - pending + 1, pending,
                                        pendingUpsertRows, e);
                            }
                        } else if (pgCopyEtl) {
                            flushEtlCopySegment(target, etlCopySql, targetName, insert,
                                    writeTypes, writeTypeNames, binaryTypes, binaryTypeNames,
                                    writeBlobFlags, targetDialect,
                                    lobTracker, copyBuffered, task, etlCopyBroken,
                                    etlBinaryCopy, reDeleteOnFallback && !deleteCommitted,
                                    rowsRead - pending + 1, writeContext);
                        } else if (mssqlBulkEtl) {
                            flushEtlBulkSegment(target, targetName, writeColumns,
                                    bulkTypeByColumn, bulkPrecisionScale, insert, writeTypes,
                                    writeBlobFlags, targetDialect, lobTracker, bulkBuffered,
                                    task, mssqlBulkBroken,
                                    reDeleteOnFallback && !deleteCommitted,
                                    rowsRead - pending + 1, writeContext);
                        } else if (mysqlLoadDirect || mysqlUpsertStaging) {
                            flushEtlMySqlSegment(target, task, targetName, writeColumns,
                                    writeTypes, writeBlobFlags, targetDialect, lobTracker,
                                    mysqlBuffered, insert,
                                    mysqlUpsertStaging ? mysqlStagingTable : null,
                                    upsertKeys, mysqlLoadBroken,
                                    reDeleteOnFallback && !deleteCommitted,
                                    rowsRead - pending + 1, writeContext);
                        } else if (iotdbMultiRow) {
                            IotdbTargetAdapter.insertSegment(target, targetName, writeColumns,
                                    writeTypes, writeBlobFlags, targetDialect, lobTracker,
                                    iotdbBuffered, timeout);
                        } else if (typeRisk) {
                            executeInsertBatch(target, insert, batchRows,
                                    rowsRead - pending + 1, writeTypes, targetDialect,
                                    lobTracker, writeBlobFlags, writeContext);
                        } else {
                            insert.executeBatch();
                        }
                        // Same lease/cancel recheck as the inline flush: never commit a
                        // trailing batch after ownership was lost or cancellation arrived.
                        if (leaseAlive != null && !leaseAlive.getAsBoolean()) {
                            safeRollback(target);
                            return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead,
                                    rowsWritten, EtlRunResult.failure(rowsRead, rowsWritten,
                                            Side.PROGRAM, "error.etl.leaseLost"));
                        }
                        if (control != null && control.isCancelled()) {
                            safeRollback(target);
                            return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead,
                                    rowsWritten, EtlRunResult.canceled(rowsRead, rowsWritten,
                                            control.cancelReason()));
                        }
                        target.commit();
                        deleteCommitted = true;
                        lobTracker.releaseAll();
                        batchRows.clear();
                        rowsWritten += pending;
                        progress.onProgress(rowsRead, rowsWritten);
                        stage = Side.PROGRAM;
                        saveCheckpoint(task, resumable, keyType, keyValue);
                    }
                } finally {
                    lobTracker.releaseAll();
                    if (mysqlStagingCreated && mysqlStagingTable != null) {
                        try (Statement drop = target.createStatement()) {
                            drop.execute("DROP TEMPORARY TABLE IF EXISTS " + mysqlStagingTable);
                        } catch (SQLException | RuntimeException ignored) {
                            // The temp table dies with its session; drop is best effort.
                        }
                    }
                    if (control != null) {
                        control.detach(cursor);
                    }
                }
            }

            if (rowsWritten == 0) {
                // The write-mode DELETE is deliberately part of the first data transaction
                // (see deleteForWriteMode). With an empty extraction there is no batch
                // commit, so commit the DELETE here; otherwise OVERWRITE of an empty
                // source would leave the old rows in place after the connection closes.
                stage = Side.TARGET;
                if (leaseAlive != null && !leaseAlive.getAsBoolean()) {
                    safeRollback(target);
                    return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead,
                            rowsWritten, EtlRunResult.failure(rowsRead, rowsWritten,
                                    Side.PROGRAM, "error.etl.leaseLost"));
                }
                if (control != null && control.isCancelled()) {
                    safeRollback(target);
                    return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead,
                            rowsWritten, EtlRunResult.canceled(rowsRead, rowsWritten,
                                    control.cancelReason()));
                }
                target.commit();
            }
            log.info("ETL task {} copied {} rows into {} ({} read)",
                    task.getId(), rowsWritten, targetName, rowsRead);

            // Execute post-sql (updates, calculations, post-processing). Like pre-sql it runs
            // on the target connection — including after an empty source, where the copy loop
            // never set the stage.
            stage = Side.TARGET;
            if (task.getPostSql() != null && !task.getPostSql().isBlank()) {
                executePreOrPost(target, task, task.getPostSql());
            }

            // A finished range refresh is one generation, not a high-water mark: the next
            // run must delete its range again and re-read it from the start, otherwise a
            // source-side update or delete inside the range would never reach the target.
            // Only a failed run keeps the checkpoint, which is what lets it continue.
            // APPEND keeps its checkpoint on purpose; OVERWRITE already cleared its own
            // before the copy.
            if (task.getWriteMode() == EtlWriteMode.RANGE_OVERWRITE && resumable) {
                clearCompletedRangeCheckpoint(task);
            }

            return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead, rowsWritten,
                    EtlRunResult.success(rowsRead, rowsWritten, skippedColumns));
        } catch (EtlProgramException e) {
            safeRollback(target);
            if (control != null && control.isCancelled()) {
                return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead, rowsWritten,
                        EtlRunResult.canceled(rowsRead, rowsWritten, control.cancelReason()));
            }
            return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead, rowsWritten,
                    EtlRunResult.failure(rowsRead, rowsWritten, Side.PROGRAM, e.getMessage(),
                            skippedColumns));
        } catch (EtlSourceException e) {
            if (control != null && control.isCancelled()) {
                safeRollback(target);
                return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead, rowsWritten,
                        EtlRunResult.canceled(rowsRead, rowsWritten, control.cancelReason()));
            }
            String sourceError = e.messageKey() == null || e.messageKey().isBlank()
                    ? String.valueOf(e.getMessage())
                    : (e.detail() == null || e.detail().isBlank()
                            ? e.messageKey() : e.messageKey() + ":" + e.detail());
            log.warn("ETL task {} failed on the source side: {}", task.getId(), sourceError);
            safeRollback(target);
            return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead, rowsWritten,
                    EtlRunResult.failure(rowsRead, rowsWritten, Side.SOURCE, sourceError,
                            skippedColumns));
        } catch (SQLException e) {
            if (control != null && control.isCancelled()) {
                safeRollback(target);
                return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead, rowsWritten,
                        EtlRunResult.canceled(rowsRead, rowsWritten, control.cancelReason()));
            }
            log.warn("ETL task {} failed on the {} side: {}", task.getId(), stage, e.getMessage());
            safeRollback(target);
            // The same GaussDB batch-mode remedy the sync and CDC paths attach: an operator
            // who hits "incorrect binary data format in bind parameter N" here needs the URL
            // change, and the raw driver message does not imply it.
            String raw = e.getMessage();
            boolean upsert = task != null
                    && task.getWriteModeOrDefault() == EtlWriteMode.UPSERT;
            String message = stage != Side.TARGET || raw == null ? raw
                    : raw + com.qqmu.jync.util.JdbcErrorAdvice.etlHintFor(
                            raw, targetConfig == null ? null : targetConfig.effectiveType(),
                            upsert);
            return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead, rowsWritten,
                    EtlRunResult.failure(rowsRead, rowsWritten, stage, message,
                            skippedColumns));
        } catch (RuntimeException e) {
            if (control != null && control.isCancelled()) {
                safeRollback(target);
                return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead, rowsWritten,
                        EtlRunResult.canceled(rowsRead, rowsWritten, control.cancelReason()));
            }
            String programError = e.getMessage() == null || e.getMessage().isBlank()
                    ? "error.unexpected" : e.getMessage();
            log.warn("ETL task {} failed in the program: {}", task.getId(), programError);
            safeRollback(target);
            return recordEtlPath(task, pathSelection, runStartedNanos, rowsRead, rowsWritten,
                    EtlRunResult.failure(rowsRead, rowsWritten, Side.PROGRAM,
                            programError, skippedColumns));
        } finally {
            // A driver that fails while closing must not replace the result the caller is
            // about to record; the run already happened.
            closeQuietly(source);
            closeQuietly(target);
        }
    }

    private static EtlRunResult recordEtlPath(EtlTask task, EtlPathStats.Selection selection,
                                                long startedNanos, long rowsRead,
                                                long rowsWritten, EtlRunResult result) {
        if (task != null && task.getId() != null && selection != null
                && selection.path() != null) {
            EtlPathStats.record(task.getId(), selection.path(), selection.reason(), rowsRead,
                    rowsWritten, System.nanoTime() - startedNanos);
        }
        return result;
    }

    // --- preparation --------------------------------------------------------------------

    /** Shared with the precheck: both must judge the same resolved SQL the run will use. */
    static void validate(EtlTask task, DatabaseConfig sourceConfig,
                         DatabaseConfig targetConfig) {
        validateTargetAndWrite(task, targetConfig);
        validateSource(task, sourceConfig, targetConfig);
    }

    /** Source-side half of {@link #validate}, callable even when target validation failed. */
    static void validateSource(EtlTask task, DatabaseConfig sourceConfig,
                               DatabaseConfig targetConfig) {
        try {
            // Connection rows can be edited after save or installed by a config import, so
            // re-check identity on every run. OVERWRITE would otherwise delete the rows the
            // extraction is about to read.
            EtlTaskValidation.rejectSelfRead(task, sourceConfig, targetConfig, false);
        } catch (IllegalArgumentException e) {
            throw new EtlProgramException(e.getMessage());
        }
        if (sourceConfig != null
                && sourceConfig.effectiveType() == DatabaseType.MONGODB_NATIVE) {
            validateMongoSource(task);
        } else if (!notBlank(task.getSourceSql())) {
            throw new EtlProgramException("error.etl.sql.required");
        } else {
            // Refuse a script that cannot run before any connection opens; the refusal is a
            // program error whose message is the i18n key.
            try {
                EtlSqlScript.validate(task.getSourceSql(), scriptFamily(sourceConfig));
                EtlTaskValidation.validateResumableWrapper(task, sourceConfig);
            } catch (IllegalArgumentException e) {
                throw new EtlProgramException(e.getMessage());
            }
        }
    }

    /**
     * Everything the runner requires of the target and write mode, without touching the
     * source. Native MongoDB precheck calls this after resolving variables while its probe
     * reports source-side issues, so a resolved target/range/upsert-key error is still caught.
     */
    static void validateTargetAndWrite(EtlTask task, DatabaseConfig targetConfig) {
        if (task == null) {
            throw new EtlProgramException("error.etl.task.missing");
        }
        // Only a resumable mode reads the key, so only it judges the value: the form hides
        // the field for the others but still submits what was typed there, and a run must
        // agree with the save that accepted it.
        if (task.getWriteMode() != null && task.getWriteMode().supportsResume()
                && notBlank(task.getResumeKeyColumn())
                && !EtlSqlSupport.RESUME_KEY.matcher(task.getResumeKeyColumn().trim()).matches()) {
            throw new EtlProgramException(
                    "error.etl.resumeKey.invalidDetail:" + task.getResumeKeyColumn());
        }
        String table = task.getTargetTable();
        if (!notBlank(table)) {
            throw new EtlProgramException("error.etl.targetTable.required");
        }
        for (String part : table.trim().split("\\.")) {
            if (!EtlSqlSupport.PLAIN_IDENTIFIER.matcher(part).matches()) {
                throw new EtlProgramException("error.etl.targetTable.invalidDetail:" + table);
            }
        }
        if (task.getWriteMode() == EtlWriteMode.RANGE_OVERWRITE
                && !notBlank(task.getRangeCondition())) {
            throw new EtlProgramException("error.etl.range.required");
        }
        if (targetConfig != null && targetConfig.effectiveType() == DatabaseType.IOTDB
                && !IotdbTargetAdapter.supportsWriteMode(task.getWriteModeOrDefault())) {
            // Refuse UPSERT before asking for the keys it would never use.
            throw new EtlProgramException("error.etl.iotdb.writeMode");
        }
        if (targetConfig != null && targetConfig.effectiveType() == DatabaseType.TDENGINE
                && task.getWriteMode() == EtlWriteMode.UPSERT) {
            throw new EtlProgramException("error.etl.tdengine.upsert");
        }
        if (task.getWriteMode() == EtlWriteMode.UPSERT) {
            List<String> keys = EtlUpsertSql.parse(task.getUpsertKeyColumns());
            if (keys.isEmpty()) {
                throw new EtlProgramException("error.etl.upsertKey.required");
            }
            for (String key : keys) {
                if (!EtlSqlSupport.RESUME_KEY.matcher(key).matches()) {
                    throw new EtlProgramException("error.etl.upsertKey.invalid");
                }
            }
        }
        if (targetConfig == null || !targetConfig.supportsEtlTarget()) {
            // Defends the paths that bypass the form: a SQL-endpoint read-only type and the
            // native Mongo preset can never be the target of a copy.
            throw new EtlProgramException("error.etl.target.readOnly");
        }
        try {
            // Re-check on every run: a connection edited or imported after the task was saved
            // must not reach SQL construction with quotes or semicolons in its schema name.
            EtlTaskValidation.validateTargetSchema(targetConfig);
        } catch (IllegalArgumentException e) {
            throw new EtlProgramException(e.getMessage());
        }
    }

    /** The source's lexical family; a missing configuration keeps the historic MySQL reading. */
    private static DatabaseType.DialectFamily scriptFamily(DatabaseConfig sourceConfig) {
        return sourceConfig == null
                ? DatabaseType.DialectFamily.MYSQL : sourceConfig.resolvedFamily();
    }

    private static void validateMongoSource(EtlTask task) {
        String collection = task.getSourceCollection();
        if (!notBlank(collection)) {
            throw new EtlProgramException("error.etl.collection.required");
        }
        String trimmed = collection.trim();
        if (trimmed.startsWith("$") || trimmed.indexOf('\0') >= 0
                || trimmed.length() > 255) {
            throw new EtlProgramException("error.etl.collection.invalid");
        }
        // Parse before opening the source so a bad filter costs no connection.
        MongoFilterParser.parse(task.getSourceFilter());
    }

    private static List<String> columnNames(List<EtlSourceColumn> columns) {
        return columns.stream().map(EtlSourceColumn::name).toList();
    }

    /**
     * Positions of the result columns the existing target also has, or {@code null} when the
     * run writes every result column (the table is created by this run, or its own column list
     * cannot be read).
     *
     * <p>Matching is case-insensitive: the runner writes unquoted identifiers, so the target's
     * folding rules decide how the two names meet, and a driver that reports labels upper-cased
     * must still match a lower-case alias.
     */
    private record ColumnPlan(int[] keptIndexes, List<String> columns,
                              List<Integer> types, List<String> skipped,
                              Map<String, EtlTargetColumn> targetColumns) {
    }

    private ColumnPlan resolveColumnPlan(Connection target, EtlTask task, String targetName,
                                         List<String> columnNames, List<Integer> targetTypes,
                                         boolean targetExists, DatabaseType targetType) {
        TargetColumns inspected = targetExists
                ? targetColumns(target, targetName, targetType, taskTimeout(task)) : null;
        int[] kept = keptColumnIndexes(task, targetName, columnNames, inspected);
        Map<String, EtlTargetColumn> targetInfo = inspected == null
                ? Map.of() : inspected.columns();
        return new ColumnPlan(kept,
                kept == null ? columnNames : pick(columnNames, kept),
                kept == null ? targetTypes : pick(targetTypes, kept),
                kept == null ? List.of() : skipped(columnNames, kept),
                targetInfo);
    }

    private void validateColumnPlan(ColumnPlan plan, EtlTask task, String targetName,
                                    List<String> columnNames, List<String> upsertKeys) {
        if (plan.columns().isEmpty()) {
            throw new EtlProgramException("error.etl.target.noColumns");
        }
        if (!plan.skipped().isEmpty()) {
            log.warn("ETL task {}: target table {} has no column for result column(s) {};"
                            + " writing {} of {} result columns",
                    task.getId(), targetName, String.join(", ", plan.skipped()),
                    plan.columns().size(), columnNames.size());
        }
        if (task.getWriteMode() == EtlWriteMode.UPSERT) {
            // Pruning a key column would make the upsert insert another copy on every run
            // instead of matching the existing row; refuse instead of guessing.
            List<String> missingKeys = EtlUpsertSql.unresolved(plan.columns(), upsertKeys);
            if (!missingKeys.isEmpty()) {
                throw new EtlProgramException("error.etl.upsertKey.targetMissing:"
                        + String.join(", ", missingKeys));
            }
        }
    }

    private int[] keptColumnIndexes(EtlTask task, String targetName,
                                    List<String> columnNames, TargetColumns targetColumns) {
        if (targetColumns == null) {
            // Missing table, or an INSERT-only account that may not describe the table:
            // keep the previous write-every-result-column behaviour.
            return null;
        }
        if (targetColumns.names().isEmpty()) {
            // Metadata could not be read: keep the previous behaviour instead of refusing
            // a run that may work.
            log.warn("ETL task {}: could not read the columns of target table {}; "
                    + "writing every result column", task.getId(), targetName);
            return null;
        }
        int[] kept = new int[columnNames.size()];
        int count = 0;
        for (int i = 0; i < columnNames.size(); i++) {
            String folded = columnNames.get(i).toLowerCase(Locale.ROOT);
            // An identity/calculated column cannot be inserted explicitly. Omitting it lets
            // the target generate the value; including it made every run against a
            // pre-existing SQL Server IDENTITY / PostgreSQL GENERATED ALWAYS target fail.
            if (targetColumns.columns().containsKey(folded)
                    && !targetColumns.generated().contains(folded)) {
                kept[count++] = i;
            }
        }
        return Arrays.copyOf(kept, count);
    }

    /** The target's writable columns, lower-cased; {@code null} when they cannot be read. */
    private record TargetColumns(Map<String, EtlTargetColumn> columns,
                                 Set<String> names, Set<String> generated) {
    }

    private static TargetColumns targetColumns(Connection target, String targetName,
                                               DatabaseType targetType, int timeoutSeconds) {
        String sql = "SELECT * FROM " + targetName + " WHERE 1 = 0";
        try (Statement statement = target.createStatement()) {
            if (timeoutSeconds > 0) {
                statement.setQueryTimeout(timeoutSeconds);
            }
            try (ResultSet rows = statement.executeQuery(sql)) {
                ResultSetMetaData meta = rows.getMetaData();
                if (meta == null) {
                    return null;
                }
                Map<String, EtlTargetColumn> columns = new java.util.LinkedHashMap<>();
                Set<String> names = new HashSet<>();
                Set<String> generated = new HashSet<>();
                for (int i = 1; i <= meta.getColumnCount(); i++) {
                    String label = meta.getColumnLabel(i);
                    if (label == null) {
                        continue;
                    }
                    String folded = label.toLowerCase(Locale.ROOT);
                    names.add(folded);
                    columns.putIfAbsent(folded, new EtlTargetColumn(label, meta.getColumnType(i),
                            meta.getColumnTypeName(i), meta.getPrecision(i), meta.getScale(i)));
                    // isWritable=false also covers computed/generated columns that some drivers
                    // do not flag as auto-increment.
                    if (IotdbTargetAdapter.trustsColumnWritableFlag(targetType)
                            && (meta.isAutoIncrement(i) || !meta.isWritable(i))) {
                        generated.add(folded);
                    }
                }
                return new TargetColumns(columns, names, generated);
            }
        } catch (SQLException e) {
            // PostgreSQL-family drivers abort their transaction on any failed statement; the
            // run continues with the old write-everything behaviour, so clear that state.
            safeRollback(target);
            log.warn("Could not read the columns of target table {}: {}", targetName,
                    e.getMessage());
            return null;
        }
    }

    private static List<String> skipped(List<String> columnNames, int[] keptIndexes) {
        boolean[] kept = new boolean[columnNames.size()];
        for (int index : keptIndexes) {
            kept[index] = true;
        }
        List<String> skipped = new ArrayList<>();
        for (int i = 0; i < columnNames.size(); i++) {
            if (!kept[i]) {
                skipped.add(columnNames.get(i));
            }
        }
        return skipped;
    }

    private static <T> List<T> pick(List<T> values, int[] indexes) {
        List<T> picked = new ArrayList<>(indexes.length);
        for (int index : indexes) {
            picked.add(values.get(index));
        }
        return picked;
    }

    private static Object[] pick(Object[] values, int[] indexes) {
        Object[] picked = new Object[indexes.length];
        for (int i = 0; i < indexes.length; i++) {
            picked[i] = values[indexes[i]];
        }
        return picked;
    }

    /** The source column as the metadata shape the dialects map from. */
    private static ColumnMeta columnMeta(EtlSourceColumn source, int ordinalPosition) {
        ColumnMeta column = new ColumnMeta();
        column.setName(source.name());
        column.setJdbcType(source.jdbcType());
        column.setTypeName(source.typeName());
        column.setSize(source.size());
        column.setDecimalDigits(source.decimalDigits());
        column.setNullable(source.nullable());
        column.setOrdinalPosition(ordinalPosition);
        return column;
    }

    /**
     * The JDBC type each result column's values are bound with on the target — the mapped
     * target type, not the source's. Oracle creates a CLOB for a wide VARCHAR or any
     * LONGVARCHAR/CLOB source column (and a BLOB for wide binary), and the placeholder must
     * carry that type or {@link LobBinder} never diverts a value that outgrows the driver's
     * inline ceiling.
     */
    static List<Integer> targetBindTypes(List<EtlSourceColumn> columns,
                                         DatabaseType sourceType, SqlDialect dialect) {
        List<Integer> types = new ArrayList<>(columns.size());
        for (EtlSourceColumn source : columns) {
            // Canonicalize vendor codes first: a SQL Server -157 or an Oracle code outside
            // getInternalType's table would make setNull throw.
            int canonical = VendorTypeMap.bindType(sourceType, source.jdbcType(),
                    source.typeName());
            types.add(dialect.bindJdbcType(columnMeta(source, 0), sourceType, canonical));
        }
        return types;
    }

    /**
     * Binds one extracted row to the statement through the sync writer's own value binder:
     * a value the target cannot take inline goes through {@link LobBinder} (Oracle's driver
     * binds a placeholder as a LONG once it outgrows VARCHAR2's 4000 bytes — 2000 for RAW —
     * and a CLOB column rejects that with ORA-01461; an empty string would become NULL), and
     * the vendor-specific values keep the conversions the copy path would otherwise miss:
     * a MySQL {@code BIT(n>1)} byte array decodes onto the integer column it was mapped to,
     * a Boolean becomes 1/0 for an integer target, and {@code java.time} values are
     * normalized for the target driver. A bare {@code setObject} here was the same drift the
     * read side had.
     */
    static void bindRow(PreparedStatement insert, List<Integer> targetTypes, Object[] values,
                        SqlDialect dialect, LobBinder.Tracker tracker) throws SQLException {
        bindRow(insert, targetTypes, values, dialect, tracker, null);
    }

    /** As the 5-arg form, with one A-compatibility blob marker per bound value. */
    static void bindRow(PreparedStatement insert, List<Integer> targetTypes, Object[] values,
                        SqlDialect dialect, LobBinder.Tracker tracker,
                        boolean[] blobFlags) throws SQLException {
        bindRow(insert, 1, targetTypes, values, dialect, tracker, blobFlags);
    }

    /**
     * As the 6-arg form, with {@code firstParameter} the 1-based position of the row's first
     * placeholder. Used by the IoTDB target writer to bind every row of one multi-row INSERT.
     */
    static void bindRow(PreparedStatement insert, int firstParameter,
                        List<Integer> targetTypes, Object[] values,
                        SqlDialect dialect, LobBinder.Tracker tracker,
                        boolean[] blobFlags) throws SQLException {
        for (int i = 1; i <= targetTypes.size(); i++) {
            int parameter = firstParameter + i - 1;
            Object value = values[i - 1];
            int type = targetTypes.get(i - 1);
            boolean blob = blobFlags != null && i - 1 < blobFlags.length && blobFlags[i - 1];
            if (value == null) {
                JdbcRowMapper.bindNull(insert, parameter, type, dialect, blob);
            } else {
                JdbcRowMapper.bindTargetValue(insert, parameter, value, type, dialect, tracker,
                        blob);
            }
        }
    }

    /**
     * Target columns declared as the A-compatibility {@code blob} type, upper-cased; empty
     * when the target dialect does not split blob from bytea, when no written column is
     * binary, or when the catalog cannot be read (the bytea bind then stays in place).
     *
     * <p>The task's target table may be written schema-qualified, so the configured name is
     * split before the catalog lookup; unqualified names use the connection's schema.
     */
    private static Set<String> blobColumns(Connection target, SqlDialect dialect,
                                           DatabaseConfig targetConfig, String configuredTable,
                                           List<Integer> targetTypes) {
        if (dialect == null || !dialect.bindsACompatibilityBlobColumns()
                || !targetTypes.stream().anyMatch(EtlRunner::isBinaryType)) {
            return Set.of();
        }
        if (configuredTable == null || configuredTable.isBlank()) {
            return Set.of();
        }
        String schema = targetConfig.getSchemaName();
        String table = configuredTable.trim();
        int dot = table.lastIndexOf('.');
        if (dot >= 0) {
            schema = table.substring(0, dot).trim();
            table = table.substring(dot + 1).trim();
        }
        try {
            return TargetTableVerifier.aCompatibilityBlobColumns(target, schema, table,
                    targetConfig.effectiveType(), false);
        } catch (SQLException | RuntimeException e) {
            // A failed catalog query can abort the PostgreSQL target transaction; clear it
            // before the write path continues with the bytea bind.
            safeRollback(target);
            log.debug("ETL could not read the target column types of {} ({}); binary values"
                    + " keep the bytea bind", table, e.toString());
            return Set.of();
        }
    }

    private static boolean isBinaryType(Integer type) {
        return type != null && (type == Types.BLOB || type == Types.BINARY
                || type == Types.VARBINARY || type == Types.LONGVARBINARY);
    }

    /** One flag per written column; null when the table has no blob column to divert. */
    private static boolean[] blobFlags(List<String> columns, Set<String> blobColumns) {
        if (blobColumns.isEmpty()) {
            return null;
        }
        boolean[] flags = new boolean[columns.size()];
        for (int i = 0; i < flags.length; i++) {
            String name = columns.get(i);
            flags[i] = name != null && blobColumns.contains(name);
        }
        return flags;
    }

    /** The written-column flags aligned with a statement's own bind order. */
    private static boolean[] pickFlags(boolean[] flags, List<Integer> indexes) {
        if (flags == null) {
            return null;
        }
        boolean[] picked = new boolean[indexes.size()];
        for (int i = 0; i < picked.length; i++) {
            int index = indexes.get(i);
            picked[i] = index >= 0 && index < flags.length && flags[index];
        }
        return picked;
    }

    /**
     * Queues one row's UPDATE for the emulated upsert and keeps the row's values.
     *
     * <p>The values are kept because an update count of zero is not proof that the key is
     * missing (see {@link #flushUpsertRows}), so the decision is made after the batch reports.
     *
     * <p>A key-only table has no non-key column to update; every row goes straight to the
     * probe-and-insert path.
     */
    private static void queueUpsertRow(PreparedStatement update, List<Integer> updateTypes,
                                       List<Integer> updateIndexes, Object[] values,
                                       SqlDialect dialect, LobBinder.Tracker tracker,
                                       List<Object[]> rows, boolean[] updateBlobFlags)
            throws SQLException {
        if (update != null) {
            Object[] updateValues = new Object[updateIndexes.size()];
            for (int i = 0; i < updateValues.length; i++) {
                updateValues[i] = values[updateIndexes.get(i)];
            }
            bindRow(update, updateTypes, updateValues, dialect, tracker, updateBlobFlags);
            update.addBatch();
        }
        rows.add(values);
    }

    /**
     * Completes one transaction's emulated upsert: send the queued UPDATEs, then insert the
     * keys they did not reach.
     *
     * <p>A positive count means the row was updated. Anything else — zero, or
     * {@code SUCCESS_NO_INFO} from a driver that does not report counts — is decided by the
     * probe: some drivers count <em>changed</em> rows, so an UPDATE that matched an identical
     * row answers zero, and inserting then would create a second copy.
     *
     * <p>The rows are visited from the last to the first on purpose. When the source returns
     * the same key twice, sequential writes ended with the last row's values; inserting the
     * last occurrence first and letting the earlier ones find it in the probe keeps that,
     * without comparing keys in memory — Java's equality need not agree with the target's
     * (case-insensitive collations, padded CHARs, DECIMAL scales).
     */
    private static void flushUpsertRows(Connection connection, boolean savepointOnInsert,
                                        PreparedStatement update, PreparedStatement insert,
                                        PreparedStatement probe, List<Integer> insertTypes,
                                        List<Integer> keyTypes, List<Integer> keyIndexes,
                                        List<Integer> updateTypes, List<Integer> updateIndexes,
                                        List<Object[]> rows, SqlDialect dialect,
                                        LobBinder.Tracker tracker, boolean[] insertBlobFlags,
                                        boolean[] keyBlobFlags, boolean[] updateBlobFlags)
            throws SQLException {
        int[] counts = null;
        if (update != null && !rows.isEmpty()) {
            counts = update.executeBatch();
            update.clearBatch();
        }
        for (int i = rows.size() - 1; i >= 0; i--) {
            int count = counts == null || i >= counts.length ? -1 : counts[i];
            if (count == Statement.EXECUTE_FAILED) {
                // Never reported without an exception by the drivers used here, but a
                // failed UPDATE must not fall through to a silent insert.
                throw new SQLException("error.etl.upsert.batchUpdateFailed:" + (i + 1));
            }
            if (count > 0) {
                continue;
            }
            Object[] values = rows.get(i);
            if (exists(probe, keyTypes, values, keyIndexes, dialect, tracker, keyBlobFlags)) {
                continue;
            }
            Savepoint insertSavepoint = null;
            SQLException insertFailure = null;
            try {
                if (savepointOnInsert) {
                    insertSavepoint = connection.setSavepoint();
                }
                bindRow(insert, insertTypes, values, dialect, tracker, insertBlobFlags);
                insert.executeUpdate();
                if (insertSavepoint != null) {
                    try {
                        connection.releaseSavepoint(insertSavepoint);
                    } catch (SQLException releaseError) {
                        log.debug("Could not release the upsert INSERT savepoint: {}",
                                releaseError.getMessage());
                    }
                    insertSavepoint = null;
                }
            } catch (SQLException e) {
                insertFailure = e;
            }
            if (insertFailure != null) {
                SQLException e = insertFailure;
                if (insertSavepoint != null) {
                    // PostgreSQL has aborted the transaction at this point; restore it
                    // before the probe/UPDATE below can read the winning row.
                    try {
                        connection.rollback(insertSavepoint);
                    } catch (SQLException rollbackError) {
                        rollbackError.addSuppressed(e);
                        throw rollbackError;
                    }
                    try {
                        connection.releaseSavepoint(insertSavepoint);
                    } catch (SQLException releaseError) {
                        log.debug("Could not release the upsert INSERT savepoint: {}",
                                releaseError.getMessage());
                    }
                }
                // A concurrent writer may have inserted this key between our probe and
                // the INSERT. Only a collision on a key the target now holds is absorbed;
                // any other integrity violation must surface instead of dropping the row.
                if (!UniqueViolations.isUniqueViolation(e)
                        || !exists(probe, keyTypes, values, keyIndexes, dialect, tracker,
                                keyBlobFlags)) {
                    throw e;
                }
                if (update != null) {
                    // Our earlier batched UPDATE saw no row (the winner had not inserted yet).
                    // Re-apply this row's values now that the row exists, otherwise the run
                    // would report success with the winner's stale values.
                    Object[] updateValues = new Object[updateIndexes.size()];
                    for (int j = 0; j < updateValues.length; j++) {
                        updateValues[j] = values[updateIndexes.get(j)];
                    }
                    bindRow(update, updateTypes, updateValues, dialect, tracker,
                            updateBlobFlags);
                    int retried = update.executeUpdate();
                    if (retried == 0 && !exists(probe, keyTypes, values, keyIndexes, dialect,
                            tracker, keyBlobFlags)) {
                        throw e;
                    }
                }
            }
        }
        rows.clear();
    }

    private static boolean exists(PreparedStatement probe, List<Integer> keyTypes,
                                  Object[] values, List<Integer> keyIndexes, SqlDialect dialect,
                                  LobBinder.Tracker tracker, boolean[] keyBlobFlags)
            throws SQLException {
        Object[] keyValues = new Object[keyIndexes.size()];
        for (int i = 0; i < keyValues.length; i++) {
            keyValues[i] = values[keyIndexes.get(i)];
        }
        bindRow(probe, keyTypes, keyValues, dialect, tracker, keyBlobFlags);
        try (ResultSet rs = probe.executeQuery()) {
            return rs.next();
        }
    }

    /**
     * Bind order of the emulated UPDATE: every non-key column (SET clause, in result order),
     * then every key (WHERE clause, in the order the operator configured).
     */
    private static List<Integer> upsertBindingIndexes(List<String> columnNames,
                                                      List<String> keyColumns) {
        List<Integer> indexes = new ArrayList<>();
        for (int i = 0; i < columnNames.size(); i++) {
            if (!keyColumns.contains(columnNames.get(i))) {
                indexes.add(i);
            }
        }
        for (String key : keyColumns) {
            indexes.add(columnNames.indexOf(key));
        }
        return indexes;
    }

    // --- target -------------------------------------------------------------------------

    /** Creates the target table when it is missing; true when it did. */
    private boolean ensureTargetTable(Connection target, SqlDialect dialect,
                                      DatabaseType sourceType,
                                      DatabaseConfig targetConfig, String configuredTable,
                                      String targetName, List<EtlSourceColumn> columns,
                                      List<String> primaryKeyColumns, boolean exists,
                                      int timeoutSeconds)
            throws SQLException {
        if (exists) {
            return false;
        }
        if (targetConfig.effectiveType() == DatabaseType.TDENGINE
                || targetConfig.effectiveType() == DatabaseType.IOTDB) {
            // TDengine rejects the generated NOT NULL / PRIMARY KEY DDL; IoTDB's table model
            // DDL (TIME / TAG / FIELD) is not relational and is not emitted by Jync. In both
            // cases the caller re-checks after the pre-SQL (which may carry the operator's own
            // CREATE TABLE) and fails before any row write.
            return false;
        }
        TableMeta table = new TableMeta();
        table.setName(configuredTable);
        for (int i = 1; i <= columns.size(); i++) {
            table.getColumns().add(columnMeta(columns.get(i - 1), i));
        }

        // Deliberately assembled here instead of via getCreateTableSql: the target table name
        // and the result labels are customer-facing identifiers, and the dialect quotes what
        // it is given. Quoting would create a case-sensitive table that the customer's own
        // unquoted SQL (and our unquoted INSERT) could no longer reach on products that fold
        // identifiers to upper case.
        StringBuilder ddl = new StringBuilder("CREATE TABLE ").append(targetName).append(" (");
        for (int i = 0; i < table.getColumns().size(); i++) {
            ColumnMeta column = table.getColumns().get(i);
            if (i > 0) {
                ddl.append(", ");
            }
            ddl.append(column.getName()).append(' ')
                    .append(dialect.mapType(column, sourceType));
            if (!column.isNullable()) {
                ddl.append(" NOT NULL");
            }
        }
        if (!primaryKeyColumns.isEmpty()) {
            // An upsert table created by Jync must enforce the key it matches on; otherwise
            // a second run would insert the "existing" row again instead of updating it.
            ddl.append(", PRIMARY KEY (").append(String.join(", ", primaryKeyColumns)).append(')');
        }
        ddl.append(')');

        try (Statement statement = target.createStatement()) {
            if (timeoutSeconds > 0) {
                statement.setQueryTimeout(timeoutSeconds);
            }
            statement.execute(ddl.toString());
            target.commit();
            log.info("ETL created target table {} from the extraction result metadata", targetName);
        }
        return true;
    }

    private void deleteForWriteMode(Connection target, EtlTask task, String targetName,
                                    EtlCheckpointValue checkpoint) throws SQLException {
        if (task.getWriteMode() == EtlWriteMode.OVERWRITE) {
            executeWithinLoad(target, "DELETE FROM " + targetName, taskTimeout(task));
        } else if (task.getWriteMode() == EtlWriteMode.RANGE_OVERWRITE && checkpoint == null) {
            // A continuation run must not delete: the first run already removed the range and
            // committed part of its replacement.
            executeWithinLoad(target, "DELETE FROM " + targetName
                    + " WHERE " + task.getRangeCondition().trim(), taskTimeout(task));
        }
    }

    /**
     * The write-mode DELETE must commit together with the first data batch, not before it.
     * Committing here made a deterministic insert failure (bad column name, NOT NULL column
     * the extraction does not supply) leave a durable, empty target. The batch commits at
     * line ~383; an empty extraction commits explicitly at the end of the load.
     */
    private static void executeWithinLoad(Connection target, String sql, int timeoutSeconds)
            throws SQLException {
        try (Statement statement = target.createStatement()) {
            if (timeoutSeconds > 0) {
                statement.setQueryTimeout(timeoutSeconds);
            }
            statement.executeUpdate(sql);
        }
    }

    /** Execute arbitrary SQL in the target connection, within the current transaction. */
    private void executePreOrPost(Connection target, EtlTask task, String sql) throws SQLException {
        try (Statement statement = target.createStatement()) {
            int timeoutSeconds = taskTimeout(task);
            if (timeoutSeconds > 0) {
                statement.setQueryTimeout(timeoutSeconds);
            }
            statement.execute(sql);
            // Commit immediately for pre/post SQL to take effect; they are not part of the
            // batch insert transaction, but must succeed before we commit the data load.
            target.commit();
            log.info("Executed custom SQL in ETL task {}", task.getId());
        } catch (SQLException e) {
            log.warn("ETL task {} failed to execute custom SQL: {}", task.getId(), e.getMessage());
            target.rollback();
            throw e;
        }
    }

    /**
     * One COPY segment; on failure the segment was never committed, so roll back and replay
     * the buffered rows through the already-prepared batch statement — per-row error
     * granularity preserved exactly as on the sync path.
     *
     * @param copyBroken the run already decided this driver cannot take COPY: skip the
     *     attempt and replay the buffered rows through the prepared insert
     * @return true when the segment was copied; false when it fell back (or COPY was skipped)
     */
    private boolean flushEtlCopySegment(Connection target, String copySql, String targetName,
                                        PreparedStatement insert,
                                        List<Integer> writeTypes, List<String> writeTypeNames,
                                        List<Integer> binaryTypes, List<String> binaryTypeNames,
                                        boolean[] writeBlobFlags,
                                        SqlDialect targetDialect, LobBinder.Tracker lobTracker,
                                        List<Object[]> buffered,
                                        com.qqmu.jync.model.EtlTask task, boolean copyBroken,
                                        boolean binaryCopy, boolean reDeleteOnFallback,
                                        long batchStartRow, WriteFailureContext writeContext)
            throws SQLException {
        // The clears must cover BOTH exits: a successful COPY that kept its segment would
        // make the next flush re-copy the previous segment on top of the new one (duplicate
        // rows, and O(n^2) buffering up to the heap ceiling), and the replay path would
        // re-insert already-copied rows.
        try {
            if (!copyBroken) {
                int copyTimeout = properties.getCopyTimeoutSeconds();
                int taskTimeout = taskTimeout(task);
                int effectiveCopyTimeout = taskTimeout > 0 && copyTimeout > 0
                        ? Math.min(taskTimeout, copyTimeout)
                        : (taskTimeout > 0 ? taskTimeout : copyTimeout);
                try (PgCopyBridge.CopyStream copy = PgCopyBridge.openCsv(target, copySql,
                        effectiveCopyTimeout)) {
                    if (binaryCopy) {
                        copy.write(PgCopyBinaryRenderer.HEADER, 0,
                                PgCopyBinaryRenderer.HEADER.length);
                        for (Object[] row : buffered) {
                            byte[] line = PgCopyBinaryRenderer.renderRow(row, binaryTypes,
                                    binaryTypeNames);
                            copy.write(line, 0, line.length);
                        }
                        copy.write(PgCopyBinaryRenderer.TRAILER, 0,
                                PgCopyBinaryRenderer.TRAILER.length);
                    } else {
                        java.io.ByteArrayOutputStream rendered =
                                new java.io.ByteArrayOutputStream(
                                        Math.max(4096, buffered.size() * 64));
                        java.io.OutputStreamWriter writer =
                                new java.io.OutputStreamWriter(rendered,
                                        java.nio.charset.StandardCharsets.UTF_8);
                        StringBuilder line = new StringBuilder(256);
                        char[] chars = new char[512];
                        for (Object[] row : buffered) {
                            PgCopyRenderer.renderRow(row, writeTypes, line);
                            int length = line.length();
                            if (chars.length < length) {
                                chars = new char[Math.max(length, chars.length * 2)];
                            }
                            line.getChars(0, length, chars, 0);
                            writer.write(chars, 0, length);
                        }
                        writer.flush();
                        byte[] segment = rendered.toByteArray();
                        copy.write(segment, 0, segment.length);
                    }
                    copy.end();
                    return true;
                } catch (Exception e) {
                    log.warn("ETL task {} PG COPY segment failed; replaying {} buffered row(s) "
                            + "through the batched insert: {}", task.getId(), buffered.size(),
                            e.toString());
                    // The COPY may have failed because the connection died; a raw rollback()
                    // would then throw from inside this catch and mask the batched replay's
                    // own failure.
                    safeRollback(target);
                    if (reDeleteOnFallback) {
                        // The initial OVERWRITE/RANGE_OVERWRITE DELETE shared this
                        // transaction and was rolled back with the failed COPY; replay it
                        // before the batched insert or old rows survive beside the new ones.
                        deleteForWriteMode(target, task, targetName, null);
                    }
                }
            }
            executeInsertBatch(target, insert, buffered, batchStartRow, writeTypes,
                    targetDialect, lobTracker, writeBlobFlags, writeContext);
            return false;
        } finally {
            buffered.clear();
        }
    }

    /** Rough heap estimate of one buffered ETL row, used only to bound a COPY segment. */
    private static long etlCopyRowBytes(Object[] row) {
        long bytes = 16L;
        for (Object value : row) {
            if (value instanceof byte[] binary) {
                bytes += binary.length;
            } else if (value instanceof CharSequence text) {
                bytes += 2L * text.length();
            } else if (value != null) {
                bytes += 8L;
            }
        }
        return bytes;
    }

    /**
     * One SQL Server bulk segment; on failure the transaction is rolled back and the buffered
     * rows replay through the prepared insert, same fallback shape as the PG COPY path.
     *
     * @return true when the segment was bulk-copied; false when it fell back (or was already
     *     marked broken and replayed through the batched insert)
     */
    private boolean flushEtlBulkSegment(Connection target, String qualifiedTable,
                                        List<String> columns, Map<String, Integer> types,
                                        Map<String, int[]> precisionScale,
                                        PreparedStatement insert, List<Integer> writeTypes,
                                        boolean[] writeBlobFlags, SqlDialect targetDialect,
                                        LobBinder.Tracker lobTracker, List<Object[]> buffered,
                                        com.qqmu.jync.model.EtlTask task, boolean bulkBroken,
                                        boolean reDeleteOnFallback, long batchStartRow,
                                        WriteFailureContext writeContext)
            throws SQLException {
        if (buffered.isEmpty()) {
            return true;
        }
        try {
            if (!bulkBroken) {
                List<Map<String, Object>> rows = new ArrayList<>(buffered.size());
                for (Object[] values : buffered) {
                    Map<String, Object> row = new java.util.LinkedHashMap<>(columns.size() * 2);
                    for (int i = 0; i < columns.size(); i++) {
                        row.put(columns.get(i), values[i]);
                    }
                    rows.add(row);
                }
                try {
                    int copyTimeout = properties.getCopyTimeoutSeconds();
                    int taskTimeout = taskTimeout(task);
                    int bulkTimeout = taskTimeout > 0 && copyTimeout > 0
                            ? Math.min(taskTimeout, copyTimeout)
                            : (taskTimeout > 0 ? taskTimeout : copyTimeout);
                    SqlServerBulkCopyBridge.bulkCopyRows(target, qualifiedTable, columns, types,
                            precisionScale, rows, bulkTimeout, false, false);
                    return true;
                } catch (Exception e) {
                    log.warn("ETL task {} SQL Server bulk-copy segment failed; replaying {} "
                            + "buffered row(s) through the batched insert: {}", task.getId(),
                            buffered.size(), e.toString());
                    safeRollback(target);
                    if (reDeleteOnFallback) {
                        deleteForWriteMode(target, task, qualifiedTable, null);
                    }
                }
            }
            executeInsertBatch(target, insert, buffered, batchStartRow, writeTypes,
                    targetDialect, lobTracker, writeBlobFlags, writeContext);
            return false;
        } finally {
            buffered.clear();
        }
    }

    /**
     * One MySQL LOAD DATA segment. Direct loads target the real table; UPSERT loads into a
     * key-less staging table and merges with one ON DUPLICATE KEY UPDATE. Any failure rolls
     * the transaction back and replays the buffered rows through the prepared statement
     * (INSERT or native upsert), so correctness never depends on the fast path.
     */
    private boolean flushEtlMySqlSegment(Connection target, EtlTask task, String targetName,
                                         List<String> columns, List<Integer> writeTypes,
                                         boolean[] writeBlobFlags, SqlDialect targetDialect,
                                         LobBinder.Tracker lobTracker, List<Object[]> buffered,
                                         PreparedStatement insert, String stagingTable,
                                         List<String> upsertKeys, boolean broken,
                                         boolean reDeleteOnFallback, long batchStartRow,
                                         WriteFailureContext writeContext)
            throws SQLException {
        if (buffered.isEmpty()) {
            return true;
        }
        try {
            if (!broken) {
                try {
                    if (stagingTable != null) {
                        try (Statement clear = target.createStatement()) {
                            if (taskTimeout(task) > 0) {
                                clear.setQueryTimeout(taskTimeout(task));
                            }
                            // DELETE stays inside this transaction (unlike TRUNCATE, which
                            // implicitly commits on non-temporary tables and has version
                            // quirks); the staging table only holds one segment anyway.
                            clear.executeUpdate("DELETE FROM " + stagingTable);
                        }
                    }
                    EtlMySqlLoadData.loadSegment(target, targetDialect,
                            stagingTable != null ? stagingTable : targetName,
                            columns, buffered, writeTypes, properties, taskTimeout(task));
                    if (stagingTable != null) {
                        String merge = EtlMySqlLoadData.mergeSql(targetName, stagingTable,
                                columns, upsertKeys);
                        try (Statement st = target.createStatement()) {
                            if (taskTimeout(task) > 0) {
                                st.setQueryTimeout(taskTimeout(task));
                            }
                            st.executeUpdate(merge);
                        }
                    }
                    return true;
                } catch (Exception e) {
                    log.warn("ETL task {} MySQL LOAD DATA segment failed; replaying {} "
                            + "buffered row(s) through the batched path: {}",
                            task.getId(), buffered.size(), e.toString());
                    safeRollback(target);
                    if (reDeleteOnFallback) {
                        deleteForWriteMode(target, task, targetName, null);
                    }
                }
            }
            executeInsertBatch(target, insert, buffered, batchStartRow, writeTypes,
                    targetDialect, lobTracker, writeBlobFlags, writeContext);
            return false;
        } finally {
            buffered.clear();
        }
    }

    private static String insertSql(String targetName, List<String> columns) {
        String names = String.join(", ", columns);
        String placeholders = String.join(", ",
                java.util.Collections.nCopies(columns.size(), "?"));
        return "INSERT INTO " + targetName + " (" + names + ") VALUES (" + placeholders + ")";
    }

    // --- checkpoint ---------------------------------------------------------------------

    /** Whether the previous run ended because its range checkpoint could not be cleared. */
    private static boolean previousRunFailedCheckpointClear(String lastRunResult) {
        return lastRunResult != null && lastRunResult.contains("error.etl.checkpoint.clear");
    }

    /** Rows per flush on the APPEND fast paths; the historical 500 when unset. */
    private int bulkBatchLimit() {
        int configured = properties.getEtl() == null ? 0 : properties.getEtl().getBulkBatchSize();
        return configured > 0 ? configured : properties.getBatchSize();
    }

    private void saveCheckpoint(EtlTask task, boolean resumable, int keyType, String keyValue) {
        if (!resumable || keyValue == null) {
            return;
        }
        // Only APPEND / RANGE_OVERWRITE are resumable, and both are plain INSERTs: replaying
        // a committed batch after losing its marker duplicates rows (and a successful-looking
        // run with a stale marker would do so silently on the next resume). Try once more for
        // a transient metadata blip, then stop the run instead of reporting a false success.
        RuntimeException lastFailure = null;
        for (int attempt = 1; attempt <= 2; attempt++) {
            try {
                checkpointStore.save(task.getId(), keyType, keyValue);
                return;
            } catch (RuntimeException e) {
                lastFailure = e;
                if (attempt == 1) {
                    log.debug("ETL task {} checkpoint save failed; retrying: {}",
                            task.getId(), e.toString());
                }
            }
        }
        log.warn("ETL task {} checkpoint save failed after the batch was committed; "
                + "stopping the run instead of reporting success: {}",
                task.getId(), lastFailure.toString());
        throw new EtlProgramException("error.etl.checkpoint.save");
    }

    /**
     * Ends a completed range generation: its high-water mark must not survive into the next
     * run. If the delete fails transiently, retry, then replace it with a completion marker
     * so the next run starts a fresh delete-and-reload generation instead of resuming past
     * the last key and missing source-side updates inside the range.
     */
    private void clearCompletedRangeCheckpoint(EtlTask task) {
        RuntimeException lastFailure = null;
        for (int attempt = 1; attempt <= 2; attempt++) {
            try {
                checkpointStore.clear(task.getId());
                return;
            } catch (RuntimeException e) {
                lastFailure = e;
                if (attempt == 1) {
                    log.debug("ETL task {} range checkpoint clear failed; retrying: {}",
                            task.getId(), e.toString());
                }
            }
        }
        for (int attempt = 1; attempt <= 2; attempt++) {
            try {
                checkpointStore.save(task.getId(), EtlCheckpointValue.COMPLETED,
                        EtlCheckpointValue.COMPLETED_VALUE);
                log.warn("ETL task {} range refresh finished but checkpoint clear failed; "
                        + "saved a completion marker so the next run starts fresh: {}",
                        task.getId(), lastFailure.toString());
                return;
            } catch (RuntimeException e) {
                lastFailure = e;
            }
        }
        log.warn("ETL task {} range refresh finished but its checkpoint could not be "
                + "cleared or marked: {}", task.getId(), lastFailure.toString());
        throw new EtlProgramException("error.etl.checkpoint.clear");
    }

    // --- target write diagnostics -------------------------------------------------------

    /**
     * Binds and sends one prepared-statement batch. The normal path stays a single
     * {@code executeBatch}; when it fails and the columns carry a type risk, a savepoint
     * made before the batch lets the rows be replayed one by one to name the exact row.
     */
    private void executeInsertBatch(Connection target, PreparedStatement insert,
                                    List<Object[]> rows, long startRow,
                                    List<Integer> writeTypes, SqlDialect dialect,
                                    LobBinder.Tracker tracker, boolean[] blobFlags,
                                    WriteFailureContext context) throws SQLException {
        if (rows.isEmpty()) {
            return;
        }
        Savepoint savepoint = null;
        if (context.risk()) {
            try {
                savepoint = target.setSavepoint();
            } catch (SQLException | RuntimeException e) {
                log.debug("Could not create a diagnostic savepoint for {}: {}",
                        context.targetName(), e.toString());
            }
        }
        for (int i = 0; i < rows.size(); i++) {
            Object[] row = rows.get(i);
            try {
                bindRow(insert, writeTypes, row, dialect, tracker, blobFlags);
                insert.addBatch();
            } catch (SQLException e) {
                throw describeWriteFailure(context, i, startRow, rows.size(), row, e);
            }
        }
        try {
            insert.executeBatch();
        } catch (SQLException e) {
            throw diagnoseBatchFailure(target, insert, rows, startRow, writeTypes, dialect,
                    tracker, blobFlags, context, savepoint, e);
        }
        releaseSavepointQuietly(target, savepoint);
    }

    private SQLException diagnoseBatchFailure(Connection target, PreparedStatement insert,
                                              List<Object[]> rows, long startRow,
                                              List<Integer> writeTypes, SqlDialect dialect,
                                              LobBinder.Tracker tracker, boolean[] blobFlags,
                                              WriteFailureContext context, Savepoint savepoint,
                                              SQLException original) {
        SQLException rowError = null;
        int failedIndex = -1;
        if (savepoint != null) {
            boolean rolledBack = false;
            try {
                target.rollback(savepoint);
                rolledBack = true;
            } catch (SQLException | RuntimeException e) {
                log.debug("Could not roll back to the diagnostic savepoint: {}", e.toString());
            }
            if (rolledBack) {
                try {
                    insert.clearBatch();
                } catch (SQLException | RuntimeException ignored) {
                    // Some drivers clear the batch themselves; replay can still proceed.
                }
                for (int i = 0; i < rows.size(); i++) {
                    try {
                        bindRow(insert, writeTypes, rows.get(i), dialect, tracker, blobFlags);
                        insert.executeUpdate();
                    } catch (SQLException e) {
                        failedIndex = i;
                        rowError = e;
                        break;
                    } catch (RuntimeException e) {
                        log.debug("Diagnostic row replay stopped: {}", e.toString());
                        break;
                    }
                }
            }
        }
        if (failedIndex < 0) {
            failedIndex = firstProblemRowIndex(context, rows);
        }
        SQLException primary = rowError != null ? rowError : original;
        if (rowError != null && rowError != original) {
            rowError.addSuppressed(original);
        }
        Object[] row = failedIndex >= 0 && failedIndex < rows.size()
                ? rows.get(failedIndex) : null;
        return describeWriteFailure(context, failedIndex, startRow, rows.size(), row,
                primary);
    }

    private static int firstProblemRowIndex(WriteFailureContext context,
                                            List<Object[]> rows) {
        for (int i = 0; i < rows.size(); i++) {
            if (!context.columnProblems(rows.get(i)).isEmpty()) {
                return i;
            }
        }
        return -1;
    }

    private SQLException describeBufferedFailure(WriteFailureContext context, long startRow,
                                                 int batchSize, List<Object[]> rows,
                                                 SQLException error) {
        int failedIndex = firstProblemRowIndex(context, rows);
        if (failedIndex < 0 && rows.size() == 1) {
            failedIndex = 0;
        }
        Object[] row = failedIndex >= 0 && failedIndex < rows.size()
                ? rows.get(failedIndex) : null;
        return describeWriteFailure(context, failedIndex, startRow, batchSize, row, error);
    }

    private SQLException describeWriteFailure(WriteFailureContext context, int failedIndex,
                                              long startRow, int batchSize, Object[] row,
                                              SQLException error) {
        String detail = context.describe(failedIndex, startRow, batchSize, row, error);
        return new SQLException("error.etl.target.write:" + detail,
                error.getSQLState(), error.getErrorCode(), error);
    }

    private static void releaseSavepointQuietly(Connection target, Savepoint savepoint) {
        if (savepoint == null) {
            return;
        }
        try {
            target.releaseSavepoint(savepoint);
        } catch (SQLException | RuntimeException ignored) {
            // The following commit releases it anyway.
        }
    }

    private static java.util.Locale diagnosticLocale() {
        java.util.Locale locale = LocaleContextHolder.getLocale();
        return locale == null || locale.getLanguage().isEmpty()
                ? java.util.Locale.getDefault() : locale;
    }

    /**
     * Localizes target-write diagnostics through Spring's message bundle; hand-built test
     * runners without a MessageSource use the Chinese fallback so their expected wording is
     * stable. Every phrase is a message key so English and Chinese pages never mix languages.
     */
    private static final class DiagnosticText {
        private static final Map<String, String> FALLBACK = Map.ofEntries(
                Map.entry("etl.diag.notNumber", "不是有效数字"),
                Map.entry("etl.diag.notFinite", "不是有限数字"),
                Map.entry("etl.diag.notNumericValue", "值类型无法写入数值列"),
                Map.entry("etl.diag.integerDigits", "整数位超过目标列精度（精度 {0}，标度 {1}）"),
                Map.entry("etl.diag.scale", "小数位超过目标列标度 {0}"),
                Map.entry("etl.diag.integerRange", "超出目标整数列范围：{0}"),
                Map.entry("etl.diag.dateFormat", "不是标准日期/时间格式"),
                Map.entry("etl.diag.notTemporalValue", "值类型无法写入日期时间列"),
                Map.entry("etl.diag.booleanOnly01", "布尔列只接受 0/1"),
                Map.entry("etl.diag.notBoolean", "不是标准布尔值"),
                Map.entry("etl.diag.binaryToText", "二进制值无法写入字符列"),
                Map.entry("etl.diag.textTooLong", "长度超过目标列上限 {0}"),
                Map.entry("etl.diag.textToBinary", "字符值无法写入二进制列"),
                Map.entry("etl.diag.write.row",
                        "表 {0}，第 {1} 行，疑似 {2}；原始错误：{3}"),
                Map.entry("etl.diag.write.rowBatch",
                        "表 {0}，第 {1} 行（本批 {2} 行），疑似 {3}；原始错误：{4}"),
                Map.entry("etl.diag.write.batchRange",
                        "表 {0}，本批 {1} 行（第 {2}-{3} 行）；{4}；原始错误：{5}"),
                Map.entry("etl.diag.write.noBatch", "表 {0}；{1}；原始错误：{2}"),
                Map.entry("etl.diag.write.problem", "列 {0}{1}，值 {2}，{3}"),
                Map.entry("etl.diag.write.problemMapping", "（取数 {0} -> 目标 {1}）"),
                Map.entry("etl.diag.write.problemSep", "；"),
                Map.entry("etl.diag.write.columns", "列映射：{0}"),
                Map.entry("etl.diag.write.column", "{0}({1} -> {2})"),
                Map.entry("etl.diag.write.columnSep", ", "),
                Map.entry("etl.diag.write.unknownError", "未知"),
                Map.entry("etl.diag.write.none", "无"));

        private final MessageSource source;
        private final java.util.Locale locale;

        private DiagnosticText(MessageSource source, java.util.Locale locale) {
            this.source = source;
            this.locale = locale;
        }

        String text(String key, Object... args) {
            Object[] values = args == null || args.length == 0 ? null : args;
            if (source != null) {
                try {
                    return source.getMessage(key, values, locale);
                } catch (RuntimeException e) {
                    // Fall through to the bundled default below.
                }
            }
            String fallback = FALLBACK.getOrDefault(key, key);
            return values == null ? fallback : MessageFormat.format(fallback, values);
        }
    }

    private record WriteFailureContext(String targetName, List<String> columns,
                                       List<EtlSourceColumn> sources,
                                       Map<String, EtlTargetColumn> targetColumns,
                                       boolean risk, DiagnosticText text) {

        EtlTargetColumn target(int index) {
            if (index < 0 || index >= columns.size()) {
                return null;
            }
            return targetColumns.get(columns.get(index).toLowerCase(Locale.ROOT));
        }

        List<String> columnProblems(Object[] row) {
            if (row == null) {
                return List.of();
            }
            List<String> problems = new ArrayList<>();
            int limit = Math.min(row.length, columns.size());
            for (int i = 0; i < limit; i++) {
                Object value = row[i];
                if (value == null) {
                    continue;
                }
                EtlTargetColumn target = target(i);
                if (target == null) {
                    continue;
                }
                EtlColumnTypes.Problem problem = EtlColumnTypes.problem(value, target);
                if (problem == null) {
                    continue;
                }
                EtlSourceColumn source = i < sources.size() ? sources.get(i) : null;
                String mapping = source == null ? ""
                        : text.text("etl.diag.write.problemMapping",
                                EtlColumnTypes.label(source.jdbcType(), source.typeName()),
                                EtlColumnTypes.label(target.jdbcType(), target.typeName()));
                String reason;
                if (problem.arg() == null) {
                    reason = text.text(problem.key());
                } else if (problem.arg2() == null) {
                    reason = text.text(problem.key(), problem.arg());
                } else {
                    reason = text.text(problem.key(), problem.arg(), problem.arg2());
                }
                problems.add(text.text("etl.diag.write.problem", columns.get(i), mapping,
                        preview(value), reason));
                if (problems.size() >= 4) {
                    break;
                }
            }
            return problems;
        }

        String describe(int failedIndex, long startRow, int batchSize, Object[] row,
                        SQLException error) {
            String raw = error == null ? null : error.getMessage();
            String rawError = raw == null || raw.isBlank()
                    ? text.text("etl.diag.write.unknownError") : raw;
            String summary = columnSummary();
            if (failedIndex >= 0 && row != null) {
                List<String> problems = columnProblems(row);
                String detail = problems.isEmpty() ? summary
                        : String.join(text.text("etl.diag.write.problemSep"), problems);
                if (batchSize > 1) {
                    return text.text("etl.diag.write.rowBatch", targetName,
                            startRow + failedIndex, batchSize, detail, rawError);
                }
                return text.text("etl.diag.write.row", targetName, startRow + failedIndex,
                        detail, rawError);
            }
            if (batchSize > 0) {
                return text.text("etl.diag.write.batchRange", targetName, batchSize, startRow,
                        startRow + batchSize - 1, summary, rawError);
            }
            return text.text("etl.diag.write.noBatch", targetName, summary, rawError);
        }

        private String columnSummary() {
            List<String> mismatched = new ArrayList<>();
            List<String> all = new ArrayList<>();
            for (int i = 0; i < columns.size(); i++) {
                EtlTargetColumn target = target(i);
                EtlSourceColumn source = i < sources.size() ? sources.get(i) : null;
                String sourceLabel = source == null ? "?"
                        : EtlColumnTypes.label(source.jdbcType(), source.typeName());
                String targetLabel = target == null ? "?"
                        : EtlColumnTypes.label(target.jdbcType(), target.typeName());
                String item = text.text("etl.diag.write.column", columns.get(i),
                        sourceLabel, targetLabel);
                if (all.size() < 12) {
                    all.add(item);
                }
                if (source != null && target != null
                        && !EtlColumnTypes.compatible(source, target)) {
                    mismatched.add(item);
                }
            }
            List<String> shown = mismatched.isEmpty() ? all : mismatched;
            String joined = shown.isEmpty()
                    ? text.text("etl.diag.write.none")
                    : String.join(text.text("etl.diag.write.columnSep"), shown);
            if (mismatched.isEmpty() && columns.size() > all.size()) {
                joined += " ...";
            }
            return text.text("etl.diag.write.columns", joined);
        }

        private static String preview(Object value) {
            if (value instanceof byte[] bytes) {
                return "byte[" + bytes.length + "]";
            }
            String text = String.valueOf(value);
            if (text.length() > 80) {
                text = text.substring(0, 80) + "...";
            }
            return "\"" + text.replace("\\", "\\\\").replace("\"", "\\\"")
                    .replace("\n", "\\n").replace("\r", "\\r") + "\"";
        }
    }

    // --- helpers ------------------------------------------------------------------------

    private static int taskTimeout(EtlTask task) {
        return task == null || task.getTimeoutSeconds() == null
                ? 0 : Math.max(0, task.getTimeoutSeconds());
    }

    private static boolean notBlank(String value) {
        return value != null && !value.isBlank();
    }

    private static void safeRollback(Connection connection) {
        if (connection == null) {
            return;
        }
        try {
            connection.rollback();
        } catch (SQLException ignored) {
            // The connection may already be broken; closing it is the only remaining step.
        }
    }

    private static void closeQuietly(Connection connection) {
        if (connection == null) {
            return;
        }
        try {
            connection.close();
        } catch (SQLException ignored) {
            // Nothing useful can be done at this point.
        }
    }

    private static void closeQuietly(EtlSource source) {
        if (source == null) {
            return;
        }
        try {
            source.close();
        } catch (RuntimeException e) {
            log.warn("ETL source did not close cleanly: {}", e.getMessage());
        }
    }
}
