package com.qqmu.jync.service.etl;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.springframework.stereotype.Service;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.auth.Ownership;
import com.qqmu.jync.service.connection.DataSourceManager;

/**
 * Answers "would this ETL run get past its first row?" without writing anything to either side.
 *
 * <p>It reuses the runner's SQL-shape rules ({@link EtlSqlSupport}) and configuration checks
 * ({@link EtlTaskValidation}) on purpose. A precheck that accepts what the runner rejects — or
 * the reverse — teaches the operator the wrong lesson, which is worse than having no precheck.
 *
 * <p>Checks are data, not exceptions: every SQL or connection problem becomes a
 * {@link EtlPrecheckResult.Check} so the page can show all of them at once. Only an invalid task
 * definition (same database, bad table name, missing range condition) throws, exactly as save does.
 */
@Service
public class EtlPrecheckService {

    private static final int DEFAULT_TIMEOUT_SECONDS = 15;
    private static final int MAX_TIMEOUT_SECONDS = 60;

    private final DatabaseConfigService databaseConfigService;
    private final DataSourceManager dataSourceManager;
    private final EtlSourceFactory sourceFactory;
    private final Clock clock;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.KafkaTargetService kafkaTargets;

    /** Test-friendly constructor: every source is probed through JDBC, as before. */
    public EtlPrecheckService(DatabaseConfigService databaseConfigService,
                              DataSourceManager dataSourceManager) {
        this(databaseConfigService, dataSourceManager, (config, connections) ->
                new JdbcEtlSource(connections.open(config), config), Clock.systemDefaultZone());
    }

    @org.springframework.beans.factory.annotation.Autowired
    public EtlPrecheckService(DatabaseConfigService databaseConfigService,
                              DataSourceManager dataSourceManager,
                              EtlSourceFactory sourceFactory) {
        this(databaseConfigService, dataSourceManager, sourceFactory, Clock.systemDefaultZone());
    }

    EtlPrecheckService(DatabaseConfigService databaseConfigService,
                       DataSourceManager dataSourceManager, EtlSourceFactory sourceFactory,
                       Clock clock) {
        this.databaseConfigService = databaseConfigService;
        this.dataSourceManager = dataSourceManager;
        this.sourceFactory = sourceFactory;
        this.clock = clock;
    }

    /** Prechecks a form that has not been saved yet. */
    public EtlPrecheckResult check(EtlTask form, AccessGuard actor) {
        try (EtlConnections connections = new EtlConnections(dataSourceManager)) {
            return check(form, actor, connections);
        }
    }

    /**
     * Same precheck using caller-owned transient pools. A batch precheck reuses one
     * {@link EtlConnections} across all its members instead of creating and tearing down a
     * pool per table; the caller closes it.
     */
    public EtlPrecheckResult check(EtlTask form, AccessGuard actor, EtlConnections connections) {
        if (form.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
            return checkKafka(form, actor, connections);
        }
        // Resolve each configuration once; validateExtraction used to look both up a second
        // time before the connection probe did it again.
        Long sourceId = form.getSourceDbId();
        Long targetId = form.getTargetDbId();
        if (sourceId == null || targetId == null) {
            throw new IllegalArgumentException("error.etl.connection.required");
        }
        DatabaseConfig source = databaseConfigService.findById(sourceId).orElse(null);
        DatabaseConfig target = source == null ? null
                : databaseConfigService.findById(targetId).orElse(null);
        EtlTaskValidation.validateExtraction(form, source, target);
        // A rehearsal opens both connections and runs the caller's SQL against the source, so
        // the same reference rule as save applies before anything is dialed.
        Ownership.requireReferenceable(source.getOwnerUsername(), source.getName(), actor);
        Ownership.requireReferenceable(target.getOwnerUsername(), target.getName(), actor);
        return check(form, source, target, connections);
    }

    /**
     * Batch precheck overload with the batch's shared source/target configurations already
     * loaded: validation and ownership still run per member, but the metadata store is not
     * read twice for every table in a large batch.
     */
    EtlPrecheckResult checkKnownConnections(EtlTask form, AccessGuard actor,
                                            EtlConnections connections,
                                            DatabaseConfig source, DatabaseConfig target) {
        if (form.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
            return checkKafka(form, actor, connections);
        }
        EtlTaskValidation.validateExtraction(form, source, target);
        Ownership.requireReferenceable(source.getOwnerUsername(), source.getName(), actor);
        Ownership.requireReferenceable(target.getOwnerUsername(), target.getName(), actor);
        return check(form, source, target, connections);
    }

    /** Kafka target: no target database or table; probe the source query and the broker. */
    private EtlPrecheckResult checkKafka(EtlTask form, AccessGuard actor,
                                         EtlConnections connections) {
        // Hidden database-only fields still submit their old values; a Kafka task does not
        // read them, so validate a detached copy with those fields cleared instead of
        // mutating the form the controller renders back on a failure.
        EtlTask probeForm = kafkaProbeForm(form);
        EtlTaskValidation.validateKafkaExtraction(probeForm, databaseConfigService, true);
        DatabaseConfig source = databaseConfigService.findById(probeForm.getSourceDbId())
                .orElseThrow(() -> new IllegalArgumentException("error.etl.source.missing"));
        KafkaTarget target = kafkaTargets == null || probeForm.getTargetDbId() == null
                ? null : kafkaTargets.find(probeForm.getTargetDbId()).orElse(null);
        if (target == null) {
            throw new IllegalArgumentException("error.etl.kafka.target.missing");
        }
        Ownership.requireReferenceable(source.getOwnerUsername(), source.getName(), actor);
        Ownership.requireReferenceable(target.getOwnerUsername(), target.getName(), actor);
        List<EtlPrecheckResult.Check> checks = new ArrayList<>();
        List<EtlPrecheckResult.ColumnInfo> columns = new ArrayList<>();
        boolean sqlSource = !EtlTaskValidation.isNativeMongo(source);
        if ((EtlSqlVariables.references(probeForm, sqlSource, "lastSuccessStart")
                || EtlSqlVariables.references(probeForm, sqlSource, "lastSuccessDate"))
                && probeForm.getWriteModeOrDefault() == EtlWriteMode.APPEND) {
            checks.add(warn("etl.precheck.lastSuccessStart.append", null));
        }
        EtlTask task = EtlSqlVariables.resolve(probeForm, sqlSource, clock, null);
        try {
            Long topicProjectId = task.getBatchId() != null ? task.getBatchId() : task.getId();
            String topicTemplate = target.getTopicTemplate();
            boolean needsProjectId = topicTemplate != null
                    && topicTemplate.contains("{projectId}");
            if (topicProjectId == null && needsProjectId) {
                // A brand-new standalone task has no id yet; {projectId} would resolve to 0
                // here while the run (after save) uses the real id. Defer only when the
                // template actually needs the id; a fixed topic can be checked right now.
                checks.add(warn("precheck.kafka.topicBeforeSave", topicTemplate));
            } else {
                String topic = target.getMqTypeOrDefault()
                        == com.qqmu.jync.model.MqType.ROCKETMQ
                        ? com.qqmu.jync.service.kafka.RocketMqTopics.resolve(
                                target.getTopicTemplate(), topicProjectId,
                                source.getSchemaName(), task.getTargetTable())
                        : com.qqmu.jync.service.kafka.KafkaTopics.resolve(
                                target.getTopicTemplate(), topicProjectId,
                                source.getSchemaName(), task.getTargetTable());
                if (!kafkaTargets.topicExists(target, topic)) {
                    // The run deletes/inserts into a missing topic only when the broker's
                    // auto-create policy allows it; say so before reading the source.
                    checks.add(warn("precheck.kafka.topicMissing", topic));
                } else {
                    checks.add(ok("precheck.kafka.topicOk", topic));
                }
            }
        } catch (RuntimeException e) {
            checks.add(error("precheck.kafka.topicFailed", message(e)));
        }
        try {
            Map<String, String> resultColumns = null;
            try (EtlSource probeSource = sourceFactory.open(source, connections)) {
                EtlSourceProbe probe = probeSource.probe(task, timeout(task.getTimeoutSeconds()));
                resultColumns = new LinkedHashMap<>();
                for (EtlSourceColumn column : probe.columns()) {
                    resultColumns.putIfAbsent(column.name().toLowerCase(Locale.ROOT),
                            column.name());
                    columns.add(new EtlPrecheckResult.ColumnInfo(column.name(),
                            column.typeName() == null ? "" : column.typeName()));
                }
                for (EtlSourceIssue issue : probe.issues()) {
                    checks.add(new EtlPrecheckResult.Check(issue.level(), issue.code(),
                            issue.detail()));
                }
            } catch (EtlSourceException e) {
                checks.add(error(e.messageKey(), e.detail()));
            } catch (SQLException e) {
                checks.add(error("etl.precheck.source.error", message(e)));
            } catch (IllegalArgumentException e) {
                String msg = e.getMessage();
                String code = msg != null && msg.startsWith("error.")
                        ? msg : "etl.precheck.source.error";
                if (checks.stream().noneMatch(check -> code.equals(check.code()))) {
                    checks.add(error(code, code.equals(msg) ? null : message(e)));
                }
            }
            if (resultColumns != null) {
                List<String> keys = EtlUpsertSql.parse(task.getUpsertKeyColumns());
                List<String> missing = EtlUpsertSql.unresolved(
                        List.copyOf(resultColumns.values()), keys);
                checks.add(missing.isEmpty()
                        ? ok("etl.precheck.upsert.ok", String.join(", ", keys))
                        : error("etl.precheck.upsert.keys.missing", String.join(", ", missing)));
            }
        } catch (RuntimeException e) {
            checks.add(error("etl.precheck.connection.error", message(e)));
        }
        try {
            kafkaTargets.probe(target);
            checks.add(ok("precheck.kafka.clusterOk", target.getName()));
        } catch (RuntimeException e) {
            checks.add(error("precheck.kafka.clusterFailed", message(e)));
        }
        return new EtlPrecheckResult(checks, columns);
    }

    /** Detached Kafka probe input: database-target fields cleared, nothing else mutated. */
    private static EtlTask kafkaProbeForm(EtlTask form) {
        EtlTask copy = new EtlTask();
        copy.setId(form.getId());
        copy.setName(form.getName());
        copy.setBatchId(form.getBatchId());
        copy.setSourceDbId(form.getSourceDbId());
        copy.setTargetDbId(form.getTargetDbId());
        copy.setTargetKind(form.getTargetKindOrDefault());
        copy.setSourceSql(form.getSourceSql());
        copy.setSourceCollection(form.getSourceCollection());
        copy.setSourceFilter(form.getSourceFilter());
        copy.setVariables(form.getVariables());
        copy.setTargetTable(form.getTargetTable());
        copy.setWriteMode(form.getWriteMode());
        copy.setUpsertKeyColumns(form.getUpsertKeyColumns());
        copy.setTimeoutSeconds(form.getTimeoutSeconds());
        copy.setRunIndex(form.getRunIndex());
        copy.setLastSuccessStart(form.getLastSuccessStart());
        return copy;
    }

    EtlPrecheckResult check(EtlTask task, DatabaseConfig sourceConfig,
                            DatabaseConfig targetConfig, EtlConnectionProvider connections) {
        boolean sqlSource = !EtlTaskValidation.isNativeMongo(sourceConfig);
        boolean usesLastSuccessStart = EtlSqlVariables.references(task, sqlSource,
                "lastSuccessStart")
                || EtlSqlVariables.references(task, sqlSource, "lastSuccessDate");
        // The probe must execute the SQL the run would execute, with the same clock instant
        // the run would see in its own zone. The caller's form keeps its placeholders.
        task = EtlSqlVariables.resolve(task, sqlSource, clock, targetConfig);
        List<EtlPrecheckResult.Check> checks = new ArrayList<>();
        List<EtlPrecheckResult.ColumnInfo> columns = new ArrayList<>();
        if (usesLastSuccessStart) {
            EtlWriteMode mode = task.getWriteModeOrDefault();
            if (mode == EtlWriteMode.APPEND) {
                checks.add(warn("etl.precheck.lastSuccessStart.append", null));
            } else if (mode == EtlWriteMode.OVERWRITE) {
                checks.add(warn("etl.precheck.lastSuccessStart.overwrite", null));
            }
        }
        // The run judges the SQL AFTER variable resolution (a variable can complete a shape
        // the raw form did not show, e.g. "1 LIMIT 10"). Re-run the same validation here so
        // the precheck cannot report green for a task the run will refuse.
        // Mongo's source-side rules (collection, filter shape) are reported by the probe as
        // localized checks; the runner's Mongo branch would throw before it, hiding them.
        boolean targetValidationFailed = false;
        try {
            EtlRunner.validateTargetAndWrite(task, targetConfig);
        } catch (EtlProgramException e) {
            targetValidationFailed = true;
            String message = e.getMessage();
            String key = message != null && message.startsWith("error.")
                    ? message : "etl.precheck.program";
            checks.add(error(key, key.equals(message) ? null : message));
        }
        if (!EtlTaskValidation.isNativeMongo(sourceConfig)) {
            try {
                EtlRunner.validateSource(task, sourceConfig, targetConfig);
            } catch (EtlProgramException e) {
                String message = e.getMessage();
                String key = message != null && message.startsWith("error.")
                        ? message : "etl.precheck.program";
                checks.add(error(key, key.equals(message) ? null : message));
            }
        }
        int timeout = timeout(task.getTimeoutSeconds());

        Map<String, String> resultColumns = null;
        Map<String, EtlSourceColumn> resultTypes = new LinkedHashMap<>();
        EtlSource source = null;
        boolean opened = false;
        try {
            source = sourceFactory.open(sourceConfig, connections);
            opened = true;
            EtlSourceProbe probe = source.probe(task, timeout);
            resultColumns = new LinkedHashMap<>();
            for (EtlSourceColumn column : probe.columns()) {
                String key = column.name().toLowerCase(Locale.ROOT);
                resultColumns.putIfAbsent(key, column.name());
                resultTypes.putIfAbsent(key, column);
                columns.add(new EtlPrecheckResult.ColumnInfo(column.name(),
                        column.typeName() == null ? "" : column.typeName()));
            }
            for (EtlSourceIssue issue : probe.issues()) {
                checks.add(new EtlPrecheckResult.Check(
                        issue.level(), issue.code(), issue.detail()));
            }
        } catch (EtlSourceException e) {
            checks.add(error(e.messageKey(), e.detail()));
        } catch (SQLException e) {
            // Opening the connection and running the probe fail under different check codes:
            // an operator fixes "the database is unreachable" differently from "the SQL is bad".
            checks.add(error(opened ? "etl.precheck.source.error"
                    : "etl.precheck.connection.error", message(e)));
        } catch (IllegalArgumentException e) {
            // E.g. the SQL splitter refuses an unterminated quote before JDBC runs; the
            // validation check may already name the same key, so do not duplicate it.
            String msg = e.getMessage();
            String code = msg != null && msg.startsWith("error.")
                    ? msg : "etl.precheck.source.error";
            if (checks.stream().noneMatch(check -> code.equals(check.code()))) {
                checks.add(error(code, code.equals(msg) ? null : message(e)));
            }
        } finally {
            if (source != null) {
                source.close();
            }
        }

        if (task.getWriteMode() == EtlWriteMode.UPSERT && resultColumns != null) {
            List<String> keys = EtlUpsertSql.parse(task.getUpsertKeyColumns());
            if (!keys.isEmpty()) {
                List<String> missing = EtlUpsertSql.unresolved(
                        List.copyOf(resultColumns.values()), keys);
                checks.add(missing.isEmpty()
                        ? ok("etl.precheck.upsert.ok", String.join(", ", keys))
                        : error("etl.precheck.upsert.keys.missing", String.join(", ", missing)));
            }
        }

        // Do not send an unvalidated target table name or range predicate to the target:
        // validation has already named the error, and probing could execute side effects on
        // drivers that allow multi-statements.
        if (!targetValidationFailed && targetConfig != null
                && task.getTargetTable() != null) {
            Connection target = null;
            try {
                target = connections.open(targetConfig);
                probeTarget(target, task, targetConfig, timeout, checks, resultColumns,
                        resultTypes);
            } catch (SQLException e) {
                checks.add(error("etl.precheck.connection.error", message(e)));
            } finally {
                closeQuietly(target);
            }
        }

        return new EtlPrecheckResult(checks, columns);
    }

    // --- target ---------------------------------------------------------------------------

    private void probeTarget(Connection target, EtlTask task, DatabaseConfig targetConfig,
                             int timeout, List<EtlPrecheckResult.Check> checks,
                             Map<String, String> resultColumns,
                             Map<String, EtlSourceColumn> resultTypes) throws SQLException {
        String name = EtlSqlSupport.qualified(targetConfig, task.getTargetTable());
        boolean tdengine = targetConfig.effectiveType() == DatabaseType.TDENGINE;
        boolean iotdb = targetConfig.effectiveType() == DatabaseType.IOTDB;
        if (iotdb) {
            try {
                IotdbTargetAdapter.requireMillisecondPrecision(target);
            } catch (SQLException e) {
                checks.add(error("etl.precheck.iotdb.precision", message(e)));
                return;
            }
        }
        boolean oracleAmbiguous = targetConfig.resolvedFamily()
                == DatabaseType.DialectFamily.ORACLE;
        boolean targetExists;
        try {
            targetExists = EtlSqlSupport.exists(target, name, timeout, oracleAmbiguous);
        } catch (SQLException e) {
            if (oracleAmbiguous && EtlSqlSupport.hasErrorCode(e, 942)) {
                // ORA-00942 is both "no such table" and "no privilege to see it". Claiming
                // the table is missing turned this into a green precheck that failed only
                // when the run reached CREATE TABLE over an object that already existed.
                checks.add(warn("etl.precheck.target.ambiguous", name));
                if (task.getWriteMode() == EtlWriteMode.RANGE_OVERWRITE) {
                    checks.add(rangeConditionBlank(task)
                            ? error("error.etl.range.required", null)
                            : ok("etl.precheck.range.skipped", null));
                }
                return;
            }
            throw e;
        }
        if (!targetExists) {
            // Creating the table is the runner's first step for ordinary targets, so a missing
            // one is information. TDengine's generated DDL is rejected by the server and
            // IoTDB's TIME/TAG/FIELD DDL is never generated by Jync; in both cases a missing
            // table is a fault the run will refuse unless the task has a pre-SQL that may
            // create it. The precheck cannot execute DDL, so that case is a warning; the run
            // re-checks after the pre-SQL and fails there if the table still does not exist.
            boolean preSqlMayCreate = task.getPreSql() != null && !task.getPreSql().isBlank();
            checks.add(tdengine
                    ? (preSqlMayCreate
                            ? warn("etl.precheck.target.missing.tdengine.presql", name)
                            : error("etl.precheck.target.missing.tdengine", name))
                    : (iotdb
                            ? (preSqlMayCreate
                                    ? warn("etl.precheck.target.missing.iotdb.presql", name)
                                    : error("etl.precheck.target.missing.iotdb", name))
                            : ok("etl.precheck.target.missing", name)));
            if (task.getWriteMode() == EtlWriteMode.RANGE_OVERWRITE) {
                // Resolution can leave the condition empty even though save saw a non-blank
                // placeholder; the run refuses that, so the precheck must not stay green.
                checks.add(rangeConditionBlank(task)
                        ? error("error.etl.range.required", null)
                        : ok("etl.precheck.range.skipped", null));
            }
            return;
        }
        checks.add(ok("etl.precheck.target.ok", name));
        if (tdengine && TdengineTargetCheck.isSuperTable(target, name)) {
            // A super table accepts SELECT but refuses an INSERT without tbname; reporting it
            // here keeps the run from reaching its pre-SQL and write-mode DELETE first.
            checks.add(error("etl.precheck.target.stable", name));
            return;
        }

        if (resultColumns != null) {
            Map<String, TargetColumn> targetColumns = targetColumns(target, name, timeout, checks,
                    targetConfig.effectiveType());
            if (targetColumns != null) {
                compareColumns(resultColumns, resultTypes, targetColumns, checks);
                checkUpsertKeysAgainstTarget(target, name, targetConfig.effectiveType(), task,
                        targetColumns, checks);
            }
        }
        // The range condition only needs an existing target table; a broken source query
        // must not hide an invalid range condition in the same precheck.
        checkRangeCondition(target, name, task, timeout, checks);
    }

    /**
     * The runner writes the intersection of the result and the target, so an upsert key the
     * target lacks is pruned, and a pruned key makes every run insert another copy. That is a
     * failure, not a warning.
     *
     * <p>An existing target also has to have a primary key/unique index covering exactly the
     * configured upsert keys: without one the runner falls back to UPDATE + probe + INSERT but
     * can still hit another unique/PK constraint (for example a pre-existing Dameng primary key
     * on different columns). Report that mismatch before a scheduled run reaches it.
     */
    private static void checkUpsertKeysAgainstTarget(Connection target, String targetName,
                                                     DatabaseType targetType, EtlTask task,
                                                     Map<String, TargetColumn> targetColumns,
                                                     List<EtlPrecheckResult.Check> checks) {
        if (task.getWriteMode() != EtlWriteMode.UPSERT) {
            return;
        }
        List<String> keys = EtlUpsertSql.parse(task.getUpsertKeyColumns());
        List<String> missing = new ArrayList<>();
        List<String> generated = new ArrayList<>();
        for (String key : keys) {
            TargetColumn column = targetColumns.get(key.toLowerCase(Locale.ROOT));
            if (column == null) {
                missing.add(key);
            } else if (column.generated()) {
                generated.add(key);
            }
        }
        if (!missing.isEmpty()) {
            checks.add(error("etl.precheck.upsert.target.missing", String.join(", ", missing)));
            return;
        }
        if (!generated.isEmpty()) {
            checks.add(error("etl.precheck.upsert.target.generated",
                    String.join(", ", generated)));
            return;
        }
        if (keys.isEmpty()) {
            return;
        }
        EtlUpsertIndexes.KeyCoverage coverage = EtlUpsertIndexes.coverage(target, targetName,
                keys, targetType);
        if (coverage == EtlUpsertIndexes.KeyCoverage.COVERED) {
            checks.add(ok("etl.precheck.upsert.unique.ok", String.join(", ", keys)));
            return;
        }
        checks.add(warn(coverage == EtlUpsertIndexes.KeyCoverage.DEFERRABLE
                ? "etl.precheck.upsert.unique.deferrable"
                : "etl.precheck.upsert.unique.missing", String.join(", ", keys)));
        List<String> targetPk = EtlUpsertIndexes.primaryKeyColumns(target, targetName, targetType);
        if (!targetPk.isEmpty() && !sameColumns(targetPk, keys)) {
            checks.add(warn("etl.precheck.upsert.unique.pk", String.join(", ", targetPk)));
        }
    }

    private static boolean sameColumns(List<String> left, List<String> right) {
        if (left.size() != right.size()) {
            return false;
        }
        java.util.Set<String> normalized = new java.util.HashSet<>();
        for (String column : left) {
            normalized.add(column.toUpperCase(Locale.ROOT));
        }
        for (String column : right) {
            if (!normalized.contains(column.toUpperCase(Locale.ROOT))) {
                return false;
            }
        }
        return true;
    }

    private Map<String, TargetColumn> targetColumns(Connection target, String name, int timeout,
                                                    List<EtlPrecheckResult.Check> checks,
                                                    DatabaseType targetType) {
        try (Statement statement = target.createStatement()) {
            statement.setQueryTimeout(timeout);
            try (ResultSet rs = statement.executeQuery(
                    "SELECT * FROM " + name + " WHERE 1 = 0")) {
                ResultSetMetaData meta = rs.getMetaData();
                Map<String, TargetColumn> columns = new LinkedHashMap<>();
                boolean trustsWritable = IotdbTargetAdapter.trustsColumnWritableFlag(targetType);
                for (int i = 1; i <= meta.getColumnCount(); i++) {
                    String label = meta.getColumnLabel(i);
                    boolean generated = trustsWritable
                            && (meta.isAutoIncrement(i) || !meta.isWritable(i));
                    columns.put(label.toLowerCase(Locale.ROOT),
                            new TargetColumn(new EtlTargetColumn(label, meta.getColumnType(i),
                                    meta.getColumnTypeName(i), meta.getPrecision(i),
                                    meta.getScale(i)),
                                    meta.isNullable(i) != ResultSetMetaData.columnNoNulls,
                                    generated));
                }
                return columns;
            }
        } catch (SQLException e) {
            checks.add(error("etl.precheck.target.columns.error", message(e)));
            return null;
        }
    }

    private static void compareColumns(Map<String, String> resultColumns,
                                       Map<String, EtlSourceColumn> resultTypes,
                                       Map<String, TargetColumn> targetColumns,
                                       List<EtlPrecheckResult.Check> checks) {
        List<String> missing = new ArrayList<>();
        for (Map.Entry<String, String> entry : resultColumns.entrySet()) {
            TargetColumn targetCol = targetColumns.get(entry.getKey());
            // Generated/identity target columns satisfy the target metadata but are pruned
            // from the write plan (the target fills them), so they cannot receive a source
            // value. Treat them like absent columns so the precheck reports the same
            // no-writable-columns failure the runner would raise.
            if (targetCol == null || targetCol.generated()) {
                missing.add(entry.getValue());
            }
        }
        if (resultColumns.isEmpty()) {
            // An empty probe result says nothing about the target; the source check already
            // reported why there are no columns.
        } else if (missing.size() == resultColumns.size()) {
            // The runner would have nothing to write and refuses before touching the target.
            checks.add(error("etl.precheck.target.columns.none", String.join(", ", missing)));
        } else if (!missing.isEmpty()) {
            // The run writes the intersection and reports the rest; not a failure.
            checks.add(warn("etl.precheck.target.columns.skipped", String.join(", ", missing)));
        }

        // Not an error: the customer may fill these with defaults or in a later step, but the
        // first row will be rejected unless they are nullable or defaulted.
        List<String> notNull = new ArrayList<>();
        for (Map.Entry<String, TargetColumn> entry : targetColumns.entrySet()) {
            if (!resultColumns.containsKey(entry.getKey())
                    && !entry.getValue().nullable()
                    && !entry.getValue().generated()) {
                notNull.add(entry.getValue().label());
            }
        }
        if (!notNull.isEmpty()) {
            checks.add(warn("etl.precheck.target.notNull", String.join(", ", notNull)));
        }

        // The runner binds values from the source result metadata; an existing target column
        // of another family can still reject them with a raw "Data conversion error". Warn
        // early with the exact column mapping so the operator can CAST in the source SQL.
        List<String> mismatched = new ArrayList<>();
        for (Map.Entry<String, String> entry : resultColumns.entrySet()) {
            TargetColumn targetCol = targetColumns.get(entry.getKey());
            EtlSourceColumn sourceCol = resultTypes.get(entry.getKey());
            if (targetCol == null || targetCol.generated() || sourceCol == null) {
                continue;
            }
            EtlTargetColumn targetInfo = targetCol.info();
            if (EtlColumnTypes.compatible(sourceCol, targetInfo)) {
                continue;
            }
            String sourceLabel = EtlColumnTypes.label(sourceCol.jdbcType(),
                    sourceCol.typeName());
            String targetLabel = EtlColumnTypes.label(targetInfo.jdbcType(),
                    targetInfo.typeName());
            String targetName = targetCol.label();
            String name = targetName.equalsIgnoreCase(sourceCol.name())
                    ? sourceCol.name() : sourceCol.name() + "->" + targetName;
            mismatched.add(name + " " + sourceLabel + " -> " + targetLabel);
        }
        if (!mismatched.isEmpty()) {
            checks.add(warn("etl.precheck.target.typeMismatch",
                    String.join(", ", mismatched)));
        }
    }

    private static void checkRangeCondition(Connection target, String name, EtlTask task,
                                            int timeout, List<EtlPrecheckResult.Check> checks) {
        if (task.getWriteMode() != EtlWriteMode.RANGE_OVERWRITE) {
            return;
        }
        if (rangeConditionBlank(task)) {
            checks.add(error("error.etl.range.required", null));
            return;
        }
        String sql = "SELECT 1 FROM " + name
                + " WHERE (" + task.getRangeCondition().trim() + ") AND 1 = 0";
        try (Statement statement = target.createStatement()) {
            statement.setQueryTimeout(timeout);
            try (ResultSet rs = statement.executeQuery(sql)) {
                checks.add(ok("etl.precheck.range.ok", null));
            }
        } catch (SQLException e) {
            checks.add(error("etl.precheck.range.error", message(e)));
        }
    }

    // --- helpers --------------------------------------------------------------------------

    private static boolean rangeConditionBlank(EtlTask task) {
        return task.getRangeCondition() == null || task.getRangeCondition().isBlank();
    }

    private static int timeout(Integer configured) {
        if (configured == null || configured <= 0) {
            return DEFAULT_TIMEOUT_SECONDS;
        }
        return Math.min(configured, MAX_TIMEOUT_SECONDS);
    }

    private static String message(Throwable e) {
        String message = e.getMessage();
        return message == null || message.isBlank() ? e.getClass().getSimpleName() : message;
    }

    private static void closeQuietly(Connection connection) {
        if (connection == null) {
            return;
        }
        try {
            connection.close();
        } catch (SQLException ignored) {
            // A leak at most; nothing useful to do about it here.
        }
    }

    private static EtlPrecheckResult.Check ok(String code, String detail) {
        return new EtlPrecheckResult.Check(EtlPrecheckResult.Level.OK, code, detail);
    }

    private static EtlPrecheckResult.Check warn(String code, String detail) {
        return new EtlPrecheckResult.Check(EtlPrecheckResult.Level.WARN, code, detail);
    }

    private static EtlPrecheckResult.Check error(String code, String detail) {
        return new EtlPrecheckResult.Check(EtlPrecheckResult.Level.ERROR, code, detail);
    }

    private record TargetColumn(EtlTargetColumn info, boolean nullable, boolean generated) {

        String label() {
            return info.label();
        }
    }
}
