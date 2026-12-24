package com.qqmu.jync.service.etl;

import java.time.Instant;
import java.util.UUID;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.auth.Ownership;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlRunTrigger;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.converter.SqlDialectFactory;
import com.qqmu.jync.service.metadata.ConnectionCatalogService;

/**
 * CRUD and execution for ETL batches.
 *
 * <p>A batch owns the connection pair and the cron; its member tasks keep the per-table
 * extraction and load settings. Batch execution creates one {@link EtlConnections}; by default
 * members run sequentially, while {@code sync.etl.batch-parallelism} (1..8, default 1) can
 * opt into bounded parallel members with dedicated per-run connection pools.
 */
@Service
public class EtlBatchService {

    private static final Logger log = LoggerFactory.getLogger(EtlBatchService.class);

    private final EtlBatchRepository batchRepository;
    private final EtlBatchRunRepository batchRunRepository;
    private final EtlProgressStore progressStore;
    private final EtlRunControl runControl;
    private final EtlTaskRepository taskRepository;
    private final DatabaseConfigService databaseConfigService;
    private final EtlTaskService taskService;
    private final EtlCheckpointStore checkpointStore;
    private final DataSourceManager dataSourceManager;
    private final EtlExecutionGuard guard;
    /** Optional for hand-built service tests; Spring injects it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.KafkaTargetService kafkaTargets;
    /** Optional for hand-built service tests; Spring injects it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private SyncProperties properties;
    /** Optional for hand-built service tests; Spring injects it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private EtlPrecheckService precheckService;
    /**
     * Used only to detach a batch/member read before taking a mutation lease, so the
     * "reload inside the lease" calls really hit the database instead of returning the
     * first-level-cache snapshot loaded before the lease.
     */
    @jakarta.persistence.PersistenceContext
    private jakarta.persistence.EntityManager entityManager;
    private final ConnectionCatalogService catalogService;
    private final SqlDialectFactory dialectFactory;
    private final Executor executor;
    private final ApplicationEventPublisher events;

    public EtlBatchService(EtlBatchRepository batchRepository,
                           EtlBatchRunRepository batchRunRepository,
                           EtlProgressStore progressStore,
                           EtlRunControl runControl,
                           EtlTaskRepository taskRepository,
                           DatabaseConfigService databaseConfigService,
                           EtlTaskService taskService,
                           EtlCheckpointStore checkpointStore,
                           DataSourceManager dataSourceManager,
                           EtlExecutionGuard guard,
                           ConnectionCatalogService catalogService,
                           SqlDialectFactory dialectFactory,
                           @Qualifier("etlExecutor") Executor executor,
                           ApplicationEventPublisher events) {
        this.batchRepository = batchRepository;
        this.batchRunRepository = batchRunRepository;
        this.progressStore = progressStore;
        this.runControl = runControl;
        this.taskRepository = taskRepository;
        this.databaseConfigService = databaseConfigService;
        this.taskService = taskService;
        this.checkpointStore = checkpointStore;
        this.dataSourceManager = dataSourceManager;
        this.guard = guard;
        this.catalogService = catalogService;
        this.dialectFactory = dialectFactory;
        this.executor = executor;
        this.events = events;
    }

    /** Assistant list: newest ten, and the ten newest matching a name, without loading all. */
    public List<EtlBatch> findTop10() {
        return batchRepository.findTop10ByOrderByIdDesc();
    }

    public List<EtlBatch> findTop10ByName(String name) {
        return batchRepository.findTop10ByNameContainingIgnoreCaseOrderByIdDesc(name);
    }

    /** The ETL list's batch tab: optional name search and status filter, one page at a time. */
    public List<EtlBatch> searchBatches(String query, String status, List<Long> runningIds,
                                        org.springframework.data.domain.Pageable pageable) {
        return batchRepository.searchBatches(query, status, runningIds, pageable);
    }

    public long countBatches(String query, String status, List<Long> runningIds) {
        return batchRepository.countBatches(query, status, runningIds);
    }

    /** Batch ids this node is running right now (queued runs included). */
    public java.util.Set<Long> locallyRunningBatchIds() {
        return guard.runningBatchIds();
    }

    /** Global default member concurrency ({@code sync.etl.batch-parallelism}, 1..8). */
    public int globalBatchParallelism() {
        return properties == null ? 1 : properties.getEtl().getBatchParallelism();
    }

    /**
     * Effective member worker count: a per-batch override wins, otherwise the global default.
     * Both paths are clamped to 1..8 so pages report exactly what the run will use.
     */
    public int effectiveParallelism(EtlBatch batch) {
        int configured = batch != null && batch.getParallelism() != null
                ? batch.getParallelism() : globalBatchParallelism();
        return Math.min(8, Math.max(1, configured));
    }

    /** Member counts for the batch cards on the current page, in one grouped query. */
    public Map<Long, Long> memberCounts(List<Long> batchIds) {
        if (batchIds == null || batchIds.isEmpty()) {
            return Map.of();
        }
        Map<Long, Long> counts = new java.util.HashMap<>();
        for (EtlTaskRepository.BatchMemberCount row : taskRepository.countByBatchIds(batchIds)) {
            counts.put(row.getBatchId(), row.getTotal());
        }
        return counts;
    }

    public long countMembers(Long batchId) {
        return taskRepository.countByBatchId(batchId);
    }

    public long countMembers(Long batchId, String query) {
        return taskRepository.countMembers(batchId, blankToNull(query));
    }

    /** Filtered/sorted member page; the caller supplies the Pageable sort. */
    public List<com.qqmu.jync.repository.EtlTaskListRow> membersPage(
            Long batchId, String query, org.springframework.data.domain.Pageable pageable) {
        return taskRepository.searchMembers(batchId, blankToNull(query), pageable);
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    @Transactional(readOnly = true)
    public Optional<EtlBatch> findById(Long id) {
        return batchRepository.findById(id);
    }

    /** The batch detail's recent aggregate history, newest first. */
    public List<EtlBatchRun> recentRuns(Long batchId) {
        return batchRunRepository.findTop20ByBatchIdOrderByStartedAtDesc(batchId);
    }

    public java.util.Optional<EtlBatchRun> batchRun(String runId) {
        return batchRunRepository.findById(runId);
    }

    public List<EtlBatchRun> recentRuns(Long batchId, java.time.Instant since) {
        return since == null ? recentRuns(batchId)
                : batchRunRepository.findTop100ByBatchIdAndStartedAtAfterOrderByStartedAtDesc(
                        batchId, since);
    }

    /** Live progress for the batch detail page; empty while it is not executing. */
    public java.util.Optional<com.qqmu.jync.model.EtlProgress> progress(Long batchId) {
        return progressStore.batch(batchId);
    }

    /** Successful writes accumulated by this batch across its retained history. */
    public long totalRowsWritten(Long batchId) {
        return batchRunRepository.sumSuccessfulRowsWritten(batchId);
    }

    /** The detail page's "last 24 hours" tiles; one aggregate query, no run loading. */
    public com.qqmu.jync.repository.EtlBatchSummary summarySince(
            Long batchId, java.time.Instant since) {
        return batchRunRepository.summaryForBatch(batchId, since, java.time.Instant.now());
    }

    /** Requests a cooperative stop for the batch and its current member. */
    public boolean cancel(Long batchId) {
        boolean shared = progressStore.requestCancelBatch(batchId, "error.etl.cancelled");
        boolean local = runControl.cancelBatch(batchId);
        return shared || local;
    }

    @Transactional(readOnly = true)
    public List<EtlTask> members(Long batchId) {
        return taskRepository.findByBatchIdOrderByIdAsc(batchId);
    }

    /** Lightweight member rows for batch detail/edit pages and live polling. */
    @Transactional(readOnly = true)
    public List<com.qqmu.jync.repository.EtlBatchMemberRow> memberRows(Long batchId) {
        return taskRepository.findBatchMemberRows(batchId);
    }

    /**
     * Creates a batch and one member task per selected table. The catalog is re-read here so a
     * stale form cannot create members for tables that no longer exist; the whole selection is
     * refused rather than half-created.
     */
    @Transactional
    public int createWithTables(EtlBatch form, List<String> tables, AccessGuard actor) {
        return createWithTables(form, tables, EtlWriteMode.OVERWRITE, null, actor);
    }

    /**
     * Creates a batch whose generated members all start with the chosen write mode.
     *
     * <p>The create page offers the mode because "one schedule for fifty tables" usually comes
     * with one intended landing strategy; picking it here saves opening every generated member
     * afterwards. UPSERT keys follow the same rule as the edit page's bulk switch: a shared
     * column list, or each table's source primary key when none is named.
     */
    @Transactional
    public int createWithTables(EtlBatch form, List<String> tables, EtlWriteMode mode,
                                String upsertKeyColumns, AccessGuard actor) {
        validateSettings(form);
        EtlWriteMode writeMode = mode == null ? EtlWriteMode.OVERWRITE : mode;
        if (form.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
            return createKafkaBatch(form, tables, writeMode, upsertKeyColumns, actor);
        }
        if (writeMode == EtlWriteMode.RANGE_OVERWRITE) {
            throw new IllegalArgumentException("error.etl.batch.rangeMode");
        }
        List<String> chosen = requireSelection(tables);
        DatabaseConfig source = EtlTaskValidation.validateConnections(databaseConfigService,
                form.getSourceDbId(), form.getTargetDbId());
        requireJdbcBatchSource(source);
        DatabaseConfig target = targetConfig(form.getTargetDbId());
        EtlTaskValidation.rejectSameEndpointForBatch(source, target);
        if (target.effectiveType() == DatabaseType.IOTDB) {
            IotdbTargetAdapter.requireSupportedWriteMode(writeMode);
        }
        if (writeMode == EtlWriteMode.UPSERT
                && target.effectiveType() == DatabaseType.TDENGINE) {
            throw new IllegalArgumentException("error.etl.tdengine.upsert");
        }
        // Only the upsert mode reads the keys. The form hides the field for the other modes
        // but still submits it, so a stale value must not block an overwrite/append create.
        List<String> sharedKeys = writeMode == EtlWriteMode.UPSERT
                ? EtlUpsertSql.parse(upsertKeyColumns) : List.of();
        requireValidUpsertKeys(sharedKeys);
        // addTables and the settings save leave the connections alone: they were checked once,
        // here, when the batch was created. A new batch belongs to its creator, so only the
        // creator's own connections are a legal reference.
        Ownership.requireReferenceable(source.getOwnerUsername(), source.getName(), actor);
        Ownership.requireReferenceable(target.getOwnerUsername(), target.getName(), actor);
        ConnectionCatalogService.Tables catalog = catalogService.listTables(form.getSourceDbId());
        List<String> ordered = validateTables(chosen, catalog, Set.of(), target);
        Map<String, List<String>> derivedKeys = writeMode == EtlWriteMode.UPSERT
                ? requireDerivedUpsertKeys(form.getSourceDbId(), ordered, sharedKeys)
                : Map.of();

        EtlBatch batch = batchRepository.save(
                newBatch(form, form.getTargetKindOrDefault(), actor));

        List<EtlTask> created = buildMembers(batch, ordered, catalog.schema(), source,
                writeMode, sharedKeys, derivedKeys);
        taskRepository.saveAll(created);
        events.publishEvent(new EtlBatchChangedEvent(batch.getId(), false));
        return created.size();
    }

    /** A Kafka batch is a set of keyed UPSERT publishers; database write modes do not apply. */
    private int createKafkaBatch(EtlBatch form, List<String> tables, EtlWriteMode mode,
                                 String upsertKeyColumns, AccessGuard actor) {
        if (mode != EtlWriteMode.UPSERT) {
            throw new IllegalArgumentException("error.etl.kafka.batchMode");
        }
        if (form.getSourceDbId() == null) {
            throw new IllegalArgumentException("error.etl.source.missing");
        }
        DatabaseConfig source = databaseConfigService.findById(form.getSourceDbId())
                .orElseThrow(() -> new IllegalArgumentException("error.etl.source.missing"));
        requireJdbcBatchSource(source);
        KafkaTarget kafka = kafkaTargets == null || form.getTargetDbId() == null
                ? null : kafkaTargets.find(form.getTargetDbId()).orElse(null);
        if (kafka == null) {
            throw new IllegalArgumentException("error.etl.kafka.target.missing");
        }
        Ownership.requireReferenceable(source.getOwnerUsername(), source.getName(), actor);
        Ownership.requireReferenceable(kafka.getOwnerUsername(), kafka.getName(), actor);
        List<String> chosen = requireSelection(tables);
        List<String> sharedKeys = EtlUpsertSql.parse(upsertKeyColumns);
        requireValidUpsertKeys(sharedKeys);
        ConnectionCatalogService.Tables catalog = catalogService.listTables(form.getSourceDbId());
        List<String> ordered = validateSourceTables(chosen, catalog);
        requireDistinctKafkaTopics(kafka, null, catalog.schema(), ordered);
        Map<String, List<String>> derivedKeys = requireDerivedUpsertKeys(
                form.getSourceDbId(), ordered, sharedKeys);

        EtlBatch batch = batchRepository.save(newBatch(form, EtlTargetKind.KAFKA, actor));
        List<EtlTask> created = buildMembers(batch, ordered, catalog.schema(), source,
                EtlWriteMode.UPSERT, sharedKeys, derivedKeys);
        taskRepository.saveAll(created);
        events.publishEvent(new EtlBatchChangedEvent(batch.getId(), false));
        return created.size();
    }

    private static EtlBatch newBatch(EtlBatch form, EtlTargetKind targetKind,
                                     AccessGuard actor) {
        EtlBatch batch = new EtlBatch();
        batch.setName(form.getName().trim());
        batch.setDescription(trimToNull(form.getDescription()));
        batch.setCronExpression(trimToNull(form.getCronExpression()));
        batch.setTimeoutSeconds(form.getTimeoutSeconds());
        batch.setParallelism(form.getParallelism());
        batch.setEnabled(false);
        batch.setSourceDbId(form.getSourceDbId());
        batch.setTargetDbId(form.getTargetDbId());
        batch.setTargetKind(targetKind);
        batch.setOwnerUsername(actor.username());
        return batch;
    }

    /** Table selection for a target without tables: only the source catalog and duplicates. */
    private static List<String> validateSourceTables(List<String> chosen,
                                                     ConnectionCatalogService.Tables catalog) {
        Set<String> known = new LinkedHashSet<>(catalog.allNames());
        List<String> unknown = chosen.stream().filter(name -> !known.contains(name)).toList();
        if (!unknown.isEmpty()) {
            throw new EtlBatchTableException("error.etl.batch.tables.unknown", unknown);
        }
        List<String> invalid = chosen.stream().filter(name -> !isUsableTargetTable(name)).toList();
        if (!invalid.isEmpty()) {
            throw new EtlBatchTableException("error.etl.batch.tables.invalid", invalid);
        }
        Set<String> seen = new LinkedHashSet<>();
        List<String> duplicate = chosen.stream()
                .filter(name -> !seen.add(name.toUpperCase(java.util.Locale.ROOT))).toList();
        if (!duplicate.isEmpty()) {
            throw new EtlBatchTableException("error.etl.batch.tables.exists", duplicate);
        }
        return known.stream().filter(chosen::contains).toList();
    }

    /**
     * What an add-tables call created. {@code overwriteTables} holds the tables that could not
     * inherit the batch's upsert mode because they have no primary key; they were added as
     * overwrite instead, and the caller reports that to the operator.
     */
    public record AddedTables(int count, List<String> overwriteTables) {
    }

    /** Adds more tables to an existing batch, skipping nothing: a duplicate target is refused. */
    @Transactional
    public AddedTables addTables(Long batchId, List<String> tables, AccessGuard actor) {
        EtlBatch batch = batchRepository.findById(batchId)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.batch.not.found"));
        actor.requireEditable(batch.getOwnerUsername());
        try (EtlExecutionGuard.MutationLease batchLease = guard.lockForMutation(batchKey(batchId))) {
            if (!batchLease.acquired()) {
                throw new IllegalStateException("error.etl.batch.running");
            }
            // 租约内重读：并发的 delete 可能已经删掉批次，直接插入成员会留下孤儿行
            batch = reloadBatch(batchId);
            List<String> chosen = requireSelection(tables);
            if (batch.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
                return addKafkaTables(batch, chosen, actor);
            }
            DatabaseConfig source = EtlTaskValidation.validateConnections(databaseConfigService,
                    batch.getSourceDbId(), batch.getTargetDbId());
            requireJdbcBatchSource(source);
            DatabaseConfig target = targetConfig(batch.getTargetDbId());
            EtlTaskValidation.rejectSameEndpointForBatch(source, target);
            ConnectionCatalogService.Tables catalog = catalogService.listTables(batch.getSourceDbId());

            List<EtlTask> existing = taskRepository.findByBatchIdOrderByIdAsc(batchId);
            Set<String> taken = new LinkedHashSet<>();
            for (EtlTask member : existing) {
                if (member.getTargetTable() != null && !member.getTargetTable().isBlank()) {
                    taken.add(EtlSqlSupport.targetKey(target, member.getTargetTable()));
                }
            }
            List<String> ordered = validateTables(chosen, catalog, taken, target);

            // A new member follows the batch's intent when every existing member agrees on one
            // mode; overwriting is the only mode that never needs per-table input, so mixed
            // batches and range-overwrite batches keep it.
            EtlWriteMode mode = inheritedWriteMode(existing);
            if (target.effectiveType() == DatabaseType.IOTDB) {
                if (existing.isEmpty()) {
                    mode = EtlWriteMode.APPEND;
                } else {
                    IotdbTargetAdapter.requireSupportedWriteMode(mode);
                }
            }
            List<String> sharedKeys = mode == EtlWriteMode.UPSERT ? sharedUpsertKeys(existing) : List.of();
            Map<String, List<String>> derivedKeys = Map.of();
            List<String> overwriteTables = List.of();
            if (mode == EtlWriteMode.UPSERT && sharedKeys.isEmpty()) {
                derivedKeys = deriveUpsertKeys(batch.getSourceDbId(), ordered, Map.of());
                List<String> keyless = missingKeys(derivedKeys, ordered);
                if (!keyless.isEmpty()) {
                    // Do not block the whole selection over one table without a primary key: the
                    // rest inherit upsert, the keyless ones join as overwrite (the historical
                    // default) and the flash names them.
                    overwriteTables = keyless;
                    if (keyless.size() == ordered.size()) {
                        mode = EtlWriteMode.OVERWRITE;
                        derivedKeys = Map.of();
                    }
                }
            }

            List<EtlTask> created = buildMembers(batch, ordered, catalog.schema(), source,
                    mode, sharedKeys, derivedKeys);
            for (EtlTask task : created) {
                if (overwriteTables.contains(task.getTargetTable())) {
                    task.setWriteMode(EtlWriteMode.OVERWRITE);
                    task.setUpsertKeyColumns(null);
                }
            }
            taskRepository.saveAll(created);
            events.publishEvent(new EtlBatchChangedEvent(batchId, false));
            return new AddedTables(created.size(), overwriteTables);
        }
    }

    private AddedTables addKafkaTables(EtlBatch batch, List<String> chosen, AccessGuard actor) {
        if (batch.getSourceDbId() == null) {
            throw new IllegalArgumentException("error.etl.source.missing");
        }
        DatabaseConfig source = databaseConfigService.findById(batch.getSourceDbId())
                .orElseThrow(() -> new IllegalArgumentException("error.etl.source.missing"));
        requireJdbcBatchSource(source);
        KafkaTarget kafka = kafkaTargets == null || batch.getTargetDbId() == null
                ? null : kafkaTargets.find(batch.getTargetDbId()).orElse(null);
        if (kafka == null) {
            throw new IllegalArgumentException("error.etl.kafka.target.missing");
        }
        Ownership.requireReferenceable(source.getOwnerUsername(), source.getName(), actor);
        Ownership.requireReferenceable(kafka.getOwnerUsername(), kafka.getName(), actor);
        ConnectionCatalogService.Tables catalog = catalogService.listTables(batch.getSourceDbId());
        List<EtlTask> existing = taskRepository.findByBatchIdOrderByIdAsc(batch.getId());
        Set<String> taken = new LinkedHashSet<>();
        for (EtlTask member : existing) {
            if (member.getTargetTable() != null && !member.getTargetTable().isBlank()) {
                taken.add(member.getTargetTable().toUpperCase(java.util.Locale.ROOT));
            }
        }
        List<String> duplicate = chosen.stream()
                .filter(name -> taken.contains(name.toUpperCase(java.util.Locale.ROOT))).toList();
        java.util.LinkedHashSet<String> duplicates = new java.util.LinkedHashSet<>(duplicate);
        if (kafka.getTopicTemplate() != null
                && kafka.getTopicTemplate().contains("{table}")) {
            Set<String> takenTopics = new LinkedHashSet<>();
            for (EtlTask member : existing) {
                if (member.getTargetTable() != null && !member.getTargetTable().isBlank()) {
                    takenTopics.add(kafkaTopic(kafka, batch.getId(), catalog.schema(),
                            member.getTargetTable()));
                }
            }
            for (String name : chosen) {
                if (takenTopics.contains(kafkaTopic(kafka, batch.getId(), catalog.schema(),
                        name))) {
                    duplicates.add(name);
                }
            }
        }
        duplicate = new ArrayList<>(duplicates);
        if (!duplicate.isEmpty()) {
            throw new EtlBatchTableException("error.etl.batch.tables.exists", duplicate);
        }
        List<String> ordered = validateSourceTables(chosen, catalog);
        // The "already taken" check above covers existing members; two newly added tables can
        // still sanitize to one {table} value (spaces vs underscore), which would let their
        // events collide on the same topic. The create path enforces this; the add path must
        // too.
        requireDistinctKafkaTopics(kafka, batch.getId(), catalog.schema(), ordered);
        List<String> sharedKeys = sharedUpsertKeys(existing);
        Map<String, List<String>> derivedKeys = requireDerivedUpsertKeys(
                batch.getSourceDbId(), ordered, sharedKeys);
        List<EtlTask> created = buildMembers(batch, ordered, catalog.schema(), source,
                EtlWriteMode.UPSERT, sharedKeys, derivedKeys);
        taskRepository.saveAll(created);
        events.publishEvent(new EtlBatchChangedEvent(batch.getId(), false));
        return new AddedTables(created.size(), List.of());
    }

    /**
     * Adds one custom-SQL member to a batch. A blank extraction SQL or target table saves a
     * draft so the operator can add the member first and flesh it out on its edit page; a
     * complete form is validated with the same rules as a standalone task. Duplicate targets
     * are checked against every non-draft sibling, while drafts with a blank target do not
     * block one another.
     */
    @Transactional
    public EtlTask addCustomMember(Long batchId, EtlTask form, AccessGuard actor) {
        if (form == null) {
            throw new IllegalArgumentException("error.etl.name.required");
        }
        EtlBatch batch = batchRepository.findById(batchId)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.batch.not.found"));
        actor.requireEditable(batch.getOwnerUsername());
        try (EtlExecutionGuard.MutationLease batchLease = guard.lockForMutation(batchKey(batchId))) {
            if (!batchLease.acquired()) {
                throw new IllegalStateException("error.etl.batch.running");
            }
            batch = reloadBatch(batchId);
            List<EtlTask> existing = taskRepository.findByBatchIdOrderByIdAsc(batchId);
            EtlTask member = newMemberFromForm(batch, form, existing, null);
            if (member.isDraft() && Boolean.TRUE.equals(batch.getEnabled())) {
                throw new IllegalArgumentException("error.etl.batch.draftWhileEnabled");
            }
            taskRepository.save(member);
            events.publishEvent(new EtlTaskChangedEvent(member.getId(), false));
            events.publishEvent(new EtlBatchChangedEvent(batchId, false));
            return member;
        }
    }

    private EtlTask newMemberFromForm(EtlBatch batch, EtlTask form, List<EtlTask> existing,
                                      Long excludeTaskId) {
        EtlTask candidate = new EtlTask();
        candidate.setName(form.getName() == null ? null : form.getName().trim());
        candidate.setDescription(trimToNull(form.getDescription()));
        candidate.setBatchId(batch.getId());
        candidate.setSourceDbId(batch.getSourceDbId());
        candidate.setTargetDbId(batch.getTargetDbId());
        candidate.setTargetKind(batch.getTargetKindOrDefault());
        String sourceSql = trimToNull(form.getSourceSql());
        candidate.setSourceSql(sourceSql == null ? EtlTask.DRAFT_PLACEHOLDER : sourceSql);
        candidate.setSourceCollection(null);
        candidate.setSourceFilter(null);
        candidate.setVariables(trimToNull(form.getVariables()));
        candidate.setPreSql(trimToNull(form.getPreSql()));
        candidate.setPostSql(trimToNull(form.getPostSql()));
        String targetTable = trimToNull(form.getTargetTable());
        candidate.setTargetTable(targetTable == null ? EtlTask.DRAFT_PLACEHOLDER : targetTable);
        EtlWriteMode defaultMode = batch.getTargetKindOrDefault() == EtlTargetKind.KAFKA
                ? EtlWriteMode.UPSERT : EtlWriteMode.OVERWRITE;
        candidate.setWriteMode(form.getWriteMode() == null
                ? defaultMode : form.getWriteMode());
        candidate.setRangeCondition(trimToNull(form.getRangeCondition()));
        candidate.setResumeKeyColumn(trimToNull(form.getResumeKeyColumn()));
        candidate.setUpsertKeyColumns(trimToNull(form.getUpsertKeyColumns()));
        candidate.setTimeoutSeconds(form.getTimeoutSeconds() != null
                ? form.getTimeoutSeconds() : batch.getTimeoutSeconds());
        candidate.setCronExpression(null);
        candidate.setEnabled(false);
        candidate.setOwnerUsername(batch.getOwnerUsername());
        if (batch.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
            candidate.setPreSql(null);
            candidate.setPostSql(null);
            candidate.setResumeKeyColumn(null);
            candidate.setRangeCondition(null);
        }
        EtlTaskValidation.validateDraftMemberBasics(candidate);
        if (!candidate.isDraft()) {
            if (candidate.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
                EtlTaskValidation.validateKafkaExtraction(candidate, databaseConfigService);
            } else {
                EtlTaskValidation.validateExtraction(candidate, databaseConfigService);
            }
        }
        requireDistinctMemberTarget(batch, candidate, existing, excludeTaskId);
        return candidate;
    }

    /** Standalone tasks that share the batch's connection pair and are visible to the actor. */
    @Transactional(readOnly = true)
    public List<EtlTaskRepository.CopyOption> copyableTasks(Long batchId, AccessGuard actor) {
        EtlBatch batch = batchRepository.findById(batchId)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.batch.not.found"));
        actor.requireEditable(batch.getOwnerUsername());
        List<EtlTaskRepository.CopyOption> options = new ArrayList<>();
        if (batch.getTargetKindOrDefault() == EtlTargetKind.JDBC) {
            List<EtlTaskRepository.CopyOption> legacy =
                    taskRepository.findStandaloneCopyOptionsWithoutKind(
                            batch.getSourceDbId(), batch.getTargetDbId());
            if (legacy != null) {
                options.addAll(legacy);
            }
        }
        List<EtlTaskRepository.CopyOption> typed = taskRepository
                .findStandaloneCopyOptionsByKind(batch.getSourceDbId(), batch.getTargetDbId(),
                        batch.getTargetKindOrDefault());
        if (typed != null) {
            options.addAll(typed);
        }
        return options.stream()
                .filter(option -> actor.canEdit(option.getOwnerUsername()))
                .sorted(java.util.Comparator.comparing(
                        EtlTaskRepository.CopyOption::getName,
                        java.util.Comparator.nullsLast(String.CASE_INSENSITIVE_ORDER)))
                .toList();
    }

    /**
     * Copies one standalone task into a batch as a disabled member. The batch pair is fixed,
     * so only a task built for the same source/target (and target kind) can be copied verbatim;
     * checkpoints, schedule and last-run state are not copied.
     */
    @Transactional
    public EtlTask copyTaskIntoBatch(Long batchId, Long taskId, AccessGuard actor) {
        EtlBatch batch = batchRepository.findById(batchId)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.batch.not.found"));
        actor.requireEditable(batch.getOwnerUsername());
        try (EtlExecutionGuard.MutationLease batchLease = guard.lockForMutation(batchKey(batchId))) {
            if (!batchLease.acquired()) {
                throw new IllegalStateException("error.etl.batch.running");
            }
            batch = reloadBatch(batchId);
            EtlTask sourceTask = taskRepository.findById(taskId)
                    .orElseThrow(() -> new IllegalArgumentException("error.etl.not.found"));
            if (sourceTask.getBatchId() != null) {
                throw new IllegalArgumentException("error.etl.batch.copy.member");
            }
            actor.requireEditable(sourceTask.getOwnerUsername());
            if (!Objects.equals(sourceTask.getSourceDbId(), batch.getSourceDbId())
                    || !Objects.equals(sourceTask.getTargetDbId(), batch.getTargetDbId())
                    || sourceTask.getTargetKindOrDefault() != batch.getTargetKindOrDefault()) {
                throw new IllegalArgumentException("error.etl.batch.copy.connections");
            }
            List<EtlTask> existing = taskRepository.findByBatchIdOrderByIdAsc(batchId);
            EtlTask copy = newMemberFromForm(batch, sourceTask, existing, null);
            // A standalone task always has a complete definition; keep the copy complete and
            // reject a malformed legacy row instead of turning it into a silent draft.
            if (copy.isDraft()) {
                throw new IllegalArgumentException(copy.getSourceSql() == null
                        || copy.getSourceSql().isBlank()
                        ? "error.etl.sql.required" : "error.etl.targetTable.required");
            }
            taskRepository.save(copy);
            events.publishEvent(new EtlTaskChangedEvent(copy.getId(), false));
            events.publishEvent(new EtlBatchChangedEvent(batchId, false));
            return copy;
        }
    }

    /**
     * Prechecks every member without writing anything. Drafts are reported as errors instead
     * of being dialled; a connection failure on one member stays local to that member so the
     * operator sees the whole batch in one pass.
     */
    public List<MemberPrecheck> precheckMembers(Long batchId, AccessGuard actor) {
        EtlBatch batch = batchRepository.findById(batchId)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.batch.not.found"));
        actor.requireEditable(batch.getOwnerUsername());
        List<EtlTask> members = taskRepository.findByBatchIdOrderByIdAsc(batchId);
        List<MemberPrecheck> results = new ArrayList<>(members.size());
        // One transient pool pair for the whole batch check: every member shares the batch's
        // source/target pair, so creating a pool per member was the dominant cost of
        // prechecking a large batch and opened hundreds of pools serially on the request thread.
        try (EtlConnections connections = precheckService == null ? null
                : new EtlConnections(dataSourceManager)) {
            // Every database member shares the batch's connection pair; resolve it once rather
            // than querying both configurations again for every table in a large batch.
            DatabaseConfig sharedSource = null;
            DatabaseConfig sharedTarget = null;
            if (precheckService != null
                    && batch.getTargetKindOrDefault() != EtlTargetKind.KAFKA) {
                sharedSource = batch.getSourceDbId() == null ? null
                        : databaseConfigService.findById(batch.getSourceDbId()).orElse(null);
                sharedTarget = batch.getTargetDbId() == null ? null
                        : databaseConfigService.findById(batch.getTargetDbId()).orElse(null);
                if (sharedSource == null || sharedTarget == null) {
                    sharedSource = null;
                    sharedTarget = null;
                }
            }
            for (EtlTask member : members) {
                if (member.isDraft()) {
                    results.add(new MemberPrecheck(member.getId(), member.getName(),
                            new EtlPrecheckResult(List.of(new EtlPrecheckResult.Check(
                                    EtlPrecheckResult.Level.ERROR, "etl.precheck.draft", null)),
                                    List.of()),
                            null));
                    continue;
                }
                if (precheckService == null) {
                    throw new IllegalStateException("error.etl.precheck.unavailable");
                }
                try {
                    boolean sameBatchConnections = sharedSource != null
                            && java.util.Objects.equals(member.getSourceDbId(),
                                    batch.getSourceDbId())
                            && java.util.Objects.equals(member.getTargetDbId(),
                                    batch.getTargetDbId())
                            && member.getTargetKindOrDefault()
                                    == batch.getTargetKindOrDefault();
                    EtlPrecheckResult checked = sameBatchConnections
                            ? precheckService.checkKnownConnections(member, actor, connections,
                                    sharedSource, sharedTarget)
                            : precheckService.check(member, actor, connections);
                    results.add(new MemberPrecheck(member.getId(), member.getName(), checked,
                            null));
                } catch (RuntimeException e) {
                    results.add(new MemberPrecheck(member.getId(), member.getName(), null,
                            e.getMessage() == null ? e.toString() : e.getMessage()));
                }
            }
        }
        return results;
    }

    /** One member's precheck outcome for the batch precheck card. */
    public record MemberPrecheck(Long taskId, String name, EtlPrecheckResult result,
                                 String error) {
    }

    private void requireDistinctMemberTarget(EtlBatch batch, EtlTask candidate,
                                             List<EtlTask> siblings, Long excludeTaskId) {
        String target = trimToNull(candidate.getTargetTable());
        if (target == null) {
            return;
        }
        List<EtlTask> others = siblings == null ? List.of() : siblings.stream()
                .filter(sibling -> sibling != null
                        && !Objects.equals(sibling.getId(), excludeTaskId))
                .filter(sibling -> sibling.getTargetTable() != null
                        && !sibling.getTargetTable().isBlank())
                .toList();
        boolean duplicate;
        if (batch.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
            KafkaTarget kafka = kafkaTargets == null || batch.getTargetDbId() == null
                    ? null : kafkaTargets.find(batch.getTargetDbId()).orElse(null);
            String schema = databaseConfigService.findById(batch.getSourceDbId())
                    .map(DatabaseConfig::getSchemaName).orElse(null);
            boolean perTable = kafka != null && kafka.getTopicTemplate() != null
                    && kafka.getTopicTemplate().contains("{table}");
            String wantedTopic = kafka == null || !perTable ? null
                    : kafkaTopic(kafka, batch.getId(), schema, target);
            duplicate = others.stream().anyMatch(other -> {
                if (wantedTopic != null) {
                    try {
                        return wantedTopic.equals(kafkaTopic(kafka, batch.getId(), schema,
                                other.getTargetTable().trim()));
                    } catch (RuntimeException ignored) {
                        // An invalid template is reported by task validation before this.
                    }
                }
                return target.equalsIgnoreCase(other.getTargetTable().trim());
            });
        } else {
            DatabaseConfig dbTarget = targetConfig(batch.getTargetDbId());
            String wanted = EtlSqlSupport.targetKey(dbTarget, target);
            duplicate = others.stream().anyMatch(other -> wanted.equals(
                    EtlSqlSupport.targetKey(dbTarget, other.getTargetTable())));
        }
        if (duplicate) {
            throw new IllegalArgumentException("error.etl.batch.duplicateTarget");
        }
    }

    private int setKafkaMembersWriteMode(Long batchId, EtlWriteMode mode,
                                        String upsertKeyColumns, AccessGuard actor) {
        if (mode != EtlWriteMode.UPSERT) {
            throw new IllegalArgumentException("error.etl.kafka.batchMode");
        }
        try (EtlExecutionGuard.MutationLease batchLease =
                     guard.lockForMutation(batchKey(batchId))) {
            if (!batchLease.acquired()) {
                throw new IllegalStateException("error.etl.batch.running");
            }
            EtlBatch batch = reloadBatch(batchId);
            actor.requireEditable(batch.getOwnerUsername());
            List<EtlTask> members = taskRepository.findByBatchIdOrderByIdAsc(batchId);
            if (members.isEmpty()) {
                throw new IllegalStateException("error.etl.batch.empty");
            }
            List<String> sharedKeys = EtlUpsertSql.parse(upsertKeyColumns);
            requireValidUpsertKeys(sharedKeys);
            List<String> tables = new ArrayList<>(members.size());
            Map<String, String> fallbackNames = new LinkedHashMap<>();
            for (EtlTask member : members) {
                if (member.isDraft()) {
                    continue;
                }
                String table = sourceTableOf(member);
                tables.add(table);
                String label = trimToNull(member.getName());
                if (label != null && !label.equals(table)) {
                    fallbackNames.put(table, label);
                }
            }
            Map<String, List<String>> derivedKeys = tables.isEmpty() ? Map.of()
                    : requireDerivedUpsertKeys(batch.getSourceDbId(), tables, fallbackNames,
                            sharedKeys);
            int changed = 0;
            for (EtlTask member : members) {
                String keys = member.isDraft() && sharedKeys.isEmpty()
                        ? member.getUpsertKeyColumns()
                        : upsertKeysFor(sourceTableOf(member), sharedKeys, derivedKeys);
                if (member.getWriteMode() == EtlWriteMode.UPSERT
                        && sameKeys(EtlUpsertSql.parse(member.getUpsertKeyColumns()),
                                EtlUpsertSql.parse(keys))) {
                    continue;
                }
                EtlExecutionGuard.MutationLease lease = guard.lockForMutation(member.getId());
                if (!lease.acquired()) {
                    throw new IllegalStateException("error.etl.batch.memberRunning");
                }
                try {
                    member.setWriteMode(EtlWriteMode.UPSERT);
                    member.setUpsertKeyColumns(keys);
                    member.setRunIndex(0);
                    member.setLastSuccessStart(null);
                    taskRepository.save(member);
                    checkpointStore.clear(member.getId());
                    changed++;
                    // Members cannot own a schedule or be workflow nodes, so a per-member
                    // change event would only make the listeners re-read every task.
                } finally {
                    lease.close();
                }
            }
            return changed;
        }
    }

    /**
     * The write mode all existing members agree on. Mixed batches have no single intent, and
     * RANGE_OVERWRITE needs a condition only the member itself can define, so both fall back
     * to overwrite — the historical default for a newly added table.
     */
    private static EtlWriteMode inheritedWriteMode(List<EtlTask> members) {
        EtlWriteMode common = null;
        for (EtlTask member : members) {
            if (member.isDraft()) {
                continue;
            }
            EtlWriteMode mode = member.getWriteMode() == null
                    ? EtlWriteMode.OVERWRITE : member.getWriteMode();
            if (common == null) {
                common = mode;
            } else if (common != mode) {
                return EtlWriteMode.OVERWRITE;
            }
        }
        return common == null || common == EtlWriteMode.RANGE_OVERWRITE
                ? EtlWriteMode.OVERWRITE : common;
    }

    /**
     * The key list every existing member shares. Empty when they differ (members whose keys
     * were derived per table): the new member then derives its own source primary key.
     */
    private static List<String> sharedUpsertKeys(List<EtlTask> members) {
        List<String> common = null;
        for (EtlTask member : members) {
            if (member.isDraft()) {
                continue;
            }
            List<String> keys = EtlUpsertSql.parse(member.getUpsertKeyColumns());
            if (common == null) {
                common = keys;
            } else if (!sameKeys(common, keys)) {
                return List.of();
            }
        }
        return common == null ? List.of() : common;
    }

    /**
     * Same columns in the same order, ignoring case: key resolution at run time matches the
     * result labels case-insensitively, so "ID" and "id" are the same key list.
     */
    private static boolean sameKeys(List<String> left, List<String> right) {
        if (left.size() != right.size()) {
            return false;
        }
        for (int i = 0; i < left.size(); i++) {
            if (!left.get(i).equalsIgnoreCase(right.get(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Changes every member's write mode in one transaction.
     *
     * <p>UPSERT needs a key per table. The operator may name one shared column list (the usual
     * "every table is keyed by id"); otherwise each member's source primary key is used, read
     * from the batch's source connection. A table without a primary key cannot be upserted by
     * key and is named in the refusal. RANGE_OVERWRITE is refused here: its range condition
     * belongs to each table and is edited on the member itself.
     *
     * @return how many members actually changed
     * @throws IllegalArgumentException with a message-bundle key for validation failures
     * @throws IllegalStateException    when the batch or one of its members is running
     */
    @Transactional
    public int setMembersWriteMode(Long batchId, EtlWriteMode mode, String upsertKeyColumns,
                                   AccessGuard actor) {
        EtlBatch batch = batchRepository.findById(batchId)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.batch.not.found"));
        actor.requireEditable(batch.getOwnerUsername());
        if (mode == null) {
            throw new IllegalArgumentException("error.etl.mode.required");
        }
        if (mode == EtlWriteMode.RANGE_OVERWRITE) {
            throw new IllegalArgumentException("error.etl.batch.rangeMode");
        }
        if (batch.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
            return setKafkaMembersWriteMode(batchId, mode, upsertKeyColumns, actor);
        }
        DatabaseConfig target = targetConfig(batch.getTargetDbId());
        if (target.effectiveType() == DatabaseType.IOTDB) {
            IotdbTargetAdapter.requireSupportedWriteMode(mode);
        }
        if (mode == EtlWriteMode.UPSERT && target.effectiveType() == DatabaseType.TDENGINE) {
            throw new IllegalArgumentException("error.etl.tdengine.upsert");
        }
        try (EtlExecutionGuard.MutationLease batchLease =
                     guard.lockForMutation(batchKey(batchId))) {
            if (!batchLease.acquired()) {
                throw new IllegalStateException("error.etl.batch.running");
            }
            // Reload under the batch lease: a concurrent removeMember/delete may have
            // changed the member list after the first read.
            batch = reloadBatch(batchId);
            actor.requireEditable(batch.getOwnerUsername());
            List<EtlTask> members = taskRepository.findByBatchIdOrderByIdAsc(batchId);
            if (members.isEmpty()) {
                throw new IllegalStateException("error.etl.batch.empty");
            }
            // Same rule as the single-task form: keys are only read in upsert mode, so a stale
            // value left behind after switching to overwrite/append must not block the change.
            List<String> sharedKeys = mode == EtlWriteMode.UPSERT
                    ? EtlUpsertSql.parse(upsertKeyColumns) : List.of();
            requireValidUpsertKeys(sharedKeys);
            Map<String, List<String>> derivedKeys = Map.of();
            if (mode == EtlWriteMode.UPSERT) {
                List<String> tables = new ArrayList<>(members.size());
                Map<String, String> fallbackNames = new LinkedHashMap<>();
                for (EtlTask member : members) {
                    if (member.isDraft()) {
                        // A draft has no confirmed source table yet; it must not block the
                        // complete members' primary-key lookup or receive a guessed key.
                        continue;
                    }
                    String table = sourceTableOf(member);
                    tables.add(table);
                    String label = trimToNull(member.getName());
                    if (label != null && !label.equals(table)) {
                        fallbackNames.put(table, label);
                    }
                }
                if (!tables.isEmpty()) {
                    derivedKeys = requireDerivedUpsertKeys(batch.getSourceDbId(), tables,
                            fallbackNames, sharedKeys);
                }
            }
            int changed = 0;
            // Every member key is held until commit, exactly like delete: a member starting
            // between the check and the update would run the old mode and then checkpoint it.
            List<EtlExecutionGuard.MutationLease> memberLeases = new ArrayList<>();
            try {
                for (EtlTask member : members) {
                    EtlExecutionGuard.MutationLease lease = guard.lockForMutation(member.getId());
                    if (!lease.acquired()) {
                        throw new IllegalStateException("error.etl.batch.memberRunning");
                    }
                    memberLeases.add(lease);
                }
                for (EtlTask member : members) {
                    String keys;
                    if (mode == EtlWriteMode.UPSERT) {
                        keys = member.isDraft() && sharedKeys.isEmpty()
                                ? member.getUpsertKeyColumns()
                                : upsertKeysFor(sourceTableOf(member), sharedKeys, derivedKeys);
                    } else {
                        keys = member.getUpsertKeyColumns();
                    }
                    boolean modeChanged = member.getWriteModeOrDefault() != mode;
                    // Case/space-only differences are the same key list at run time, so they
                    // must not cost the table its checkpoint and run counter.
                    boolean keysChanged = mode == EtlWriteMode.UPSERT
                            && !sameKeys(EtlUpsertSql.parse(member.getUpsertKeyColumns()),
                                    EtlUpsertSql.parse(keys));
                    if (!modeChanged && !keysChanged) {
                        continue;
                    }
                    member.setWriteMode(mode);
                    if (mode == EtlWriteMode.UPSERT) {
                        member.setUpsertKeyColumns(keys);
                    }
                    // Mirrors EtlTaskService.save: a write-mode change is a new extraction
                    // series, so its resume position and run counter start over.
                    member.setRunIndex(0);
                    member.setLastSuccessStart(null);
                    taskRepository.save(member);
                    checkpointStore.clear(member.getId());
                    changed++;
                    // Bulk mode touches many members at once; member rows have no own
                    // schedule/workflow subscription, so avoid N listener wakeups.
                }
            } finally {
                for (EtlExecutionGuard.MutationLease lease : memberLeases) {
                    lease.close();
                }
            }
            return changed;
        }
    }

    /**
     * The source table a member reads. Batch-created members name it after the table; a rename
     * only changes the label, so the target table remains the stable table identity.
     */
    private static String sourceTableOf(EtlTask member) {
        String table = trimToNull(member.getTargetTable());
        return table != null ? table : member.getName();
    }

    private static void requireValidUpsertKeys(List<String> keys) {
        for (String key : keys) {
            if (!EtlSqlSupport.RESUME_KEY.matcher(key).matches()) {
                throw new IllegalArgumentException("error.etl.upsertKey.invalid");
            }
        }
    }

    /** Draft members keep a batch from running until their SQL and target are filled in. */
    private static void requireNoDraftMembers(List<EtlTask> members) {
        if (members == null || members.isEmpty()) {
            return;
        }
        List<String> drafts = new ArrayList<>();
        for (EtlTask member : members) {
            if (member != null && member.isDraft()) {
                String name = trimToNull(member.getName());
                drafts.add(name != null ? name
                        : member.getId() == null ? "?" : "#" + member.getId());
            }
        }
        if (!drafts.isEmpty()) {
            throw new IllegalArgumentException("error.etl.batch.memberDraft:"
                    + String.join(", ", drafts));
        }
    }

    /**
     * Each table's source primary key when the operator named no shared key. A table without a
     * primary key is named in the refusal: it cannot be upserted by key, and silently leaving it
     * on another mode would hide that.
     */
    private Map<String, List<String>> requireDerivedUpsertKeys(Long sourceDbId,
                                                               List<String> tables,
                                                               List<String> sharedKeys) {
        return requireDerivedUpsertKeys(sourceDbId, tables, Map.of(), sharedKeys);
    }

    /**
     * Same derivation, with one retry for members whose target table was renamed.
     *
     * <p>The table looked up is the member's target table — for a batch-created member that is
     * also its source. A member edited to write into another name keeps its original table as
     * the task label, so a lookup that finds no primary key for a target name is retried once
     * under that label before the whole change is refused. Both renamed (label and target)
     * still needs explicit key columns, which the form offers.
     */
    private Map<String, List<String>> requireDerivedUpsertKeys(Long sourceDbId,
                                                               List<String> tables,
                                                               Map<String, String> fallbackNames,
                                                               List<String> sharedKeys) {
        if (!sharedKeys.isEmpty()) {
            return Map.of();
        }
        Map<String, List<String>> derived = deriveUpsertKeys(sourceDbId, tables, fallbackNames);
        List<String> missing = missingKeys(derived, tables);
        if (!missing.isEmpty()) {
            // Suffix after ':' with no extra space: the layout translates the key prefix and
            // inserts the separator itself (same convention as error.ownership.reference:...).
            throw new IllegalArgumentException("error.etl.batch.upsertKeys.missing:"
                    + String.join(", ", missing));
        }
        return derived;
    }

    /** The primary key of every table that has one; keyless tables map to an empty list. */
    private Map<String, List<String>> deriveUpsertKeys(Long sourceDbId, List<String> tables,
                                                       Map<String, String> fallbackNames) {
        Map<String, List<String>> derived = new LinkedHashMap<>(
                catalogService.primaryKeys(sourceDbId, tables));
        List<String> missing = missingKeys(derived, tables);
        if (missing.isEmpty()) {
            return derived;
        }
        Map<String, String> retry = new LinkedHashMap<>();
        for (String table : missing) {
            String fallback = fallbackNames.get(table);
            if (fallback != null && !fallback.isBlank() && !fallback.equals(table)) {
                retry.put(table, fallback);
            }
        }
        if (retry.isEmpty()) {
            return derived;
        }
        Map<String, List<String>> second = catalogService.primaryKeys(sourceDbId,
                new ArrayList<>(new LinkedHashSet<>(retry.values())));
        for (Map.Entry<String, String> entry : retry.entrySet()) {
            List<String> keys = second.getOrDefault(entry.getValue(), List.of());
            if (!keys.isEmpty()) {
                derived.put(entry.getKey(), keys);
            }
        }
        return derived;
    }

    private static List<String> missingKeys(Map<String, List<String>> derived,
                                            List<String> tables) {
        List<String> missing = new ArrayList<>();
        for (String table : tables) {
            if (derived.getOrDefault(table, List.of()).isEmpty()) {
                missing.add(table);
            }
        }
        return missing;
    }

    private static String upsertKeysFor(String table, List<String> sharedKeys,
                                        Map<String, List<String>> derivedKeys) {
        return String.join(",", sharedKeys.isEmpty()
                ? derivedKeys.getOrDefault(table, List.of()) : sharedKeys);
    }

    /**
     * Copies a batch and every member into a new, disabled batch.
     *
     * <p>The copy may point at a different source (and target) connection: cloning a load into
     * another environment is the common case. Member SQL and per-table settings are copied
     * verbatim; checkpoints are not — the copy has never run. A copy never starts enabled: a
     * clone is something the operator inspects before scheduling it.
     */
    @Transactional
    public Long clone(Long batchId, String newName, Long sourceDbId, Long targetDbId,
                      AccessGuard actor) {
        EtlBatch original = batchRepository.findById(batchId)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.batch.not.found"));
        actor.requireEditable(original.getOwnerUsername());
        EtlExecutionGuard.MutationLease cloneLease = guard.lockForMutation(batchKey(batchId));
        if (!cloneLease.acquired()) {
            throw new IllegalStateException("error.etl.batch.running");
        }
        try {
        original = reloadBatch(batchId);
        actor.requireEditable(original.getOwnerUsername());
        String name = trimToNull(newName);
        if (name == null) {
            throw new IllegalArgumentException("error.etl.batch.name.required");
        }
        if (name.length() > 128) {
            throw new IllegalArgumentException("error.etl.batch.name.tooLong");
        }
        Long sourceId = sourceDbId != null ? sourceDbId : original.getSourceDbId();
        Long targetId = targetDbId != null ? targetDbId : original.getTargetDbId();
        EtlTargetKind kind = original.getTargetKindOrDefault();
        if (sourceId == null) {
            throw new IllegalArgumentException("error.etl.source.missing");
        }
        DatabaseConfig source = databaseConfigService.findById(sourceId)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.source.missing"));
        requireJdbcBatchSource(source);
        DatabaseConfig target = null;
        if (kind == EtlTargetKind.KAFKA) {
            KafkaTarget kafka = kafkaTargets == null || targetId == null ? null
                    : kafkaTargets.find(targetId).orElse(null);
            if (kafka == null) {
                throw new IllegalArgumentException("error.etl.kafka.target.missing");
            }
            Ownership.requireReferenceable(source.getOwnerUsername(), source.getName(), actor);
            Ownership.requireReferenceable(kafka.getOwnerUsername(), kafka.getName(), actor);
        } else {
            // Restore the same connection validation create() uses: a same-database or
            // read-only/unsupported target clone would otherwise save an un-runnable batch.
            DatabaseConfig cloneSource = EtlTaskValidation.validateConnections(
                    databaseConfigService, sourceId, targetId);
            target = targetConfig(targetId);
            EtlTaskValidation.rejectSameEndpointForBatch(cloneSource, target);
            // A clone is a standing instruction exactly like the original; the new pair must be
            // referenceable by whoever is making the copy.
            Ownership.requireReferenceable(source.getOwnerUsername(), source.getName(), actor);
            Ownership.requireReferenceable(target.getOwnerUsername(), target.getName(), actor);
        }
        List<EtlTask> originalMembers = taskRepository.findByBatchIdOrderByIdAsc(batchId);
        if (target != null) {
            // Member modes are copied verbatim; validate them against the new target's
            // supported modes before creating the batch row (otherwise the clone can be
            // saved but can never run).
            boolean iotdb = target.effectiveType() == DatabaseType.IOTDB;
            boolean tdengine = target.effectiveType() == DatabaseType.TDENGINE;
            for (EtlTask member : originalMembers) {
                if (member.isDraft()) {
                    continue;
                }
                EtlWriteMode memberMode = member.getWriteModeOrDefault();
                if (iotdb) {
                    IotdbTargetAdapter.requireSupportedWriteMode(memberMode);
                } else if (tdengine && memberMode == EtlWriteMode.UPSERT) {
                    throw new IllegalArgumentException("error.etl.tdengine.upsert");
                }
            }
        }

        EtlBatch copy = new EtlBatch();
        copy.setName(name);
        copy.setDescription(original.getDescription());
        copy.setCronExpression(original.getCronExpression());
        copy.setTimeoutSeconds(original.getTimeoutSeconds());
        copy.setParallelism(original.getParallelism());
        copy.setEnabled(false);
        copy.setSourceDbId(sourceId);
        copy.setTargetDbId(targetId);
        copy.setTargetKind(original.getTargetKindOrDefault());
        copy.setOwnerUsername(actor.username());
        copy = batchRepository.save(copy);

        List<EtlTask> copies = new ArrayList<>();
        for (EtlTask member : originalMembers) {
            EtlTask task = new EtlTask();
            task.setName(member.getName());
            task.setDescription(member.getDescription());
            task.setBatchId(copy.getId());
            task.setSourceDbId(sourceId);
            task.setTargetDbId(targetId);
            task.setTargetKind(original.getTargetKindOrDefault());
            task.setSourceSql(member.getSourceSql());
            task.setSourceCollection(member.getSourceCollection());
            task.setSourceFilter(member.getSourceFilter());
            task.setVariables(member.getVariables());
            task.setPreSql(member.getPreSql());
            task.setPostSql(member.getPostSql());
            task.setTargetTable(member.getTargetTable());
            task.setWriteMode(member.getWriteMode());
            task.setRangeCondition(member.getRangeCondition());
            task.setResumeKeyColumn(member.getResumeKeyColumn());
            task.setUpsertKeyColumns(member.getUpsertKeyColumns());
            task.setTimeoutSeconds(member.getTimeoutSeconds());
            task.setEnabled(false);
            task.setOwnerUsername(actor.username());
            copies.add(task);
        }
        taskRepository.saveAll(copies);
        events.publishEvent(new EtlBatchChangedEvent(copy.getId(), false));
        return copy.getId();
        } finally {
            cloneLease.close();
        }
    }

    @Transactional
    public void removeMember(Long batchId, Long taskId, AccessGuard actor) {
        EtlBatch batch = batchRepository.findById(batchId)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.batch.not.found"));
        actor.requireEditable(batch.getOwnerUsername());
        EtlTask member = taskRepository.findById(taskId)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.not.found"));
        if (!batchId.equals(member.getBatchId())) {
            throw new IllegalArgumentException("error.etl.not.found");
        }
        boolean disabled = false;
        // Both keys are held until commit: a run starting between a plain isLeased() check
        // and the delete would execute the deleted row and have its checkpoint cleared
        // underneath it. A start during the removal now fails instead.
        try (EtlExecutionGuard.MutationLease batchLease =
                     guard.lockForMutation(batchKey(batchId))) {
            if (!batchLease.acquired()) {
                // The batch run took its member list when it started; removing one now leaves
                // the runner executing a deleted row and clearing a checkpoint still written.
                throw new IllegalStateException("error.etl.batch.running");
            }
            try (EtlExecutionGuard.MutationLease memberLease = guard.lockForMutation(taskId)) {
                if (!memberLease.acquired()) {
                    throw new IllegalStateException("error.etl.batch.memberRunning");
                }
                // Reload inside the lease: an enable/settings edit may have committed between
                // the initial read and the lock, and saving the pre-lease snapshot would
                // either overwrite it or trip an optimistic-lock rollback on the delete.
                EtlBatch current = reloadBatch(batchId);
                actor.requireEditable(current.getOwnerUsername());
                // Reload the member inside the lease too: a concurrent remove/delete that
                // committed while this call waited must not leave us deleting a stale entity
                // (its optimistic-lock version would fail the whole request).
                EtlTask currentMember = reloadTask(taskId);
                if (!batchId.equals(currentMember.getBatchId())) {
                    throw new IllegalArgumentException("error.etl.not.found");
                }
                // The task row and its resume position go together; a checkpoint without
                // its source is noise.
                checkpointStore.clear(taskId);
                taskRepository.delete(currentMember);
                if (!taskRepository.existsByBatchId(batchId)
                        && Boolean.TRUE.equals(current.getEnabled())) {
                    // Nothing left to run: leaving the schedule enabled would fire an empty
                    // batch forever.
                    current.setEnabled(false);
                    batchRepository.save(current);
                    disabled = true;
                }
            }
        }
        EtlPathStats.evictTask(taskId);
        events.publishEvent(new EtlTaskChangedEvent(taskId, true));
        if (disabled) {
            events.publishEvent(new EtlBatchChangedEvent(batchId, false));
        }
    }

    /** Reloads a batch from the database, bypassing a pre-lease first-level-cache copy. */
    private EtlBatch reloadBatch(Long id) {
        detachCached(EtlBatch.class, id);
        return batchRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.batch.not.found"));
    }

    private EtlTask reloadTask(Long id) {
        detachCached(EtlTask.class, id);
        return taskRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.not.found"));
    }

    private <T> void detachCached(Class<T> type, Long id) {
        if (entityManager == null) {
            return;
        }
        try {
            T cached = entityManager.find(type, id);
            if (cached != null) {
                entityManager.detach(cached);
            }
        } catch (RuntimeException ignored) {
            // A row deleted concurrently: the repository lookup below reports not-found.
        }
    }

    /** Loads the batch and refuses it unless the caller may edit it. */
    public EtlBatch requireEditable(Long id, AccessGuard actor) {
        EtlBatch batch = batchRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.batch.not.found"));
        actor.requireEditable(batch.getOwnerUsername());
        return batch;
    }

    /**
     * Queues one batch run and returns immediately. Members execute sequentially on the etl
     * executor, so a batch of tables occupies one slot rather than one slot per table.
     */
    public boolean submit(Long batchId) {
        return submit(batchId, EtlRunTrigger.MANUAL);
    }

    public boolean submit(Long batchId, EtlRunTrigger trigger) {
        return submitSelected(batchId, trigger, null, null);
    }

    /**
     * Queues a retry of only the members that failed, were skipped, or were canceled in the
     * given earlier run. Member rows already successful in that run are not executed again;
     * each retried member keeps its existing checkpoints, so a partially loaded table resumes
     * from its saved position.
     */
    public boolean submitRetryFailed(Long batchId, String sourceRunId) {
        if (!batchRepository.existsById(batchId)) {
            throw new IllegalArgumentException("error.etl.batch.not.found");
        }
        EtlBatchRun source = sourceRunId == null ? null
                : batchRunRepository.findById(sourceRunId).orElse(null);
        if (source == null || !batchId.equals(source.getBatchId())) {
            throw new IllegalArgumentException("error.etl.batch.run.notFound");
        }
        List<Long> currentIds = taskRepository.findIdsByBatchId(batchId);
        if (currentIds.isEmpty()) {
            throw new IllegalStateException("error.etl.batch.empty");
        }
        Set<Long> failedIds = retryableTaskIds(currentIds, source,
                taskService.runsForBatchRun(sourceRunId));
        if (failedIds.isEmpty()) {
            throw new IllegalStateException("error.etl.batch.retry.none");
        }
        return submitSelected(batchId, EtlRunTrigger.RETRY,
                new ArrayList<>(failedIds), sourceRunId);
    }

    /**
     * Same selection as {@link #submitRetryFailed}, exposed so the run-detail page shows the
     * retry button exactly when the service would accept it (including queued members that
     * never got an {@link EtlRun} row because a canceled run stopped before starting them).
     */
    public int retryableMemberCount(Long batchId, EtlBatchRun source) {
        return retryableMemberCount(batchId, source, null);
    }

    /** Overload for the run-detail page, which has already loaded the member run rows. */
    public int retryableMemberCount(Long batchId, EtlBatchRun source, List<EtlRun> memberRuns) {
        if (batchId == null || source == null || source.getRunId() == null
                || !batchId.equals(source.getBatchId())) {
            return 0;
        }
        List<Long> currentIds = taskRepository.findIdsByBatchId(batchId);
        if (currentIds.isEmpty()) {
            return 0;
        }
        return retryableTaskIds(currentIds, source,
                memberRuns != null ? memberRuns
                        : taskService.runsForBatchRun(source.getRunId())).size();
    }

    private static Set<Long> retryableTaskIds(List<Long> currentIds, EtlBatchRun source,
                                              List<EtlRun> memberRuns) {
        Set<Long> currentSet = currentIds == null ? Set.of()
                : new LinkedHashSet<>(currentIds);
        Set<Long> failedIds = new LinkedHashSet<>();
        Set<Long> succeededIds = new LinkedHashSet<>();
        if (memberRuns != null) {
            for (EtlRun memberRun : memberRuns) {
                if (memberRun == null) {
                    continue;
                }
                Long taskId = memberRun.getEtlTaskId();
                if (taskId == null || !currentSet.contains(taskId)) {
                    continue;
                }
                if (Boolean.TRUE.equals(memberRun.getSuccess())) {
                    succeededIds.add(taskId);
                } else {
                    failedIds.add(taskId);
                }
            }
        }
        // A non-successful batch can stop before queued members start, whether it was
        // canceled, lost its lease, was interrupted, or the worker died; those members have
        // no EtlRun row at all. Include every current member that did not succeed whenever
        // the source run is not successful, otherwise a retry would silently skip the
        // queued tables.
        if (Boolean.TRUE.equals(source.getCanceled())
                || !Boolean.TRUE.equals(source.getSuccess())) {
            for (Long taskId : currentSet) {
                if (!succeededIds.contains(taskId)) {
                    failedIds.add(taskId);
                }
            }
        }
        return failedIds;
    }

    private boolean submitSelected(Long batchId, EtlRunTrigger trigger,
                                   List<Long> onlyTaskIds, String retryOfRunId) {
        if (!batchRepository.existsById(batchId)) {
            // A stale tab pressing Run: "no tables yet" would send the operator looking in the
            // wrong place.
            throw new IllegalArgumentException("error.etl.batch.not.found");
        }
        if (!guard.tryAcquire(batchKey(batchId))) {
            // Do not create a bogus SKIPPED batch history row on every other cluster node
            // when this node's cron firing loses the race to the lease winner.
            if (trigger == EtlRunTrigger.MANUAL || trigger == EtlRunTrigger.RETRY
                    || guard.isRunning(batchKey(batchId))) {
                recordSkipped(batchId, trigger, "already running");
            }
            return false;
        }
        EtlRunControl.Handle control = null;
        try {
            List<EtlTask> members = taskRepository.findByBatchIdOrderByIdAsc(batchId);
            if (onlyTaskIds != null) {
                Set<Long> selected = new LinkedHashSet<>(onlyTaskIds);
                members = members.stream()
                        .filter(member -> member.getId() != null
                                && selected.contains(member.getId()))
                        .toList();
                if (members.isEmpty()) {
                    throw new IllegalStateException("error.etl.batch.retry.none");
                }
            }
            if (members.isEmpty()) {
                throw new IllegalStateException("error.etl.batch.empty");
            }
            requireNoDraftMembers(members);
            final List<Long> selectedIds = onlyTaskIds == null ? null
                    : List.copyOf(onlyTaskIds);
            final int memberCount = members.size();
            // Registered before queueing, so "running" and "cancelable" become true together.
            control = runControl.registerBatch(batchId);
            // Shared row from submit time: a queued batch is visible and cancelable on
            // another node before a worker picks it up.
            progressStore.queueBatch(batchId, trigger, memberCount, Instant.now(),
                    control.runToken());
            EtlRunControl.Handle queued = control;
            java.util.concurrent.atomic.AtomicReference<String> batchRunIdRef =
                    new java.util.concurrent.atomic.AtomicReference<>();
            executor.execute(() -> {
                try {
                    execute(batchId, trigger, queued, selectedIds, retryOfRunId, batchRunIdRef);
                } catch (RuntimeException e) {
                    log.warn("ETL batch {} crashed outside the member loop: {}", batchId, e.getMessage());
                    // Otherwise the page keeps showing the previous run as if nothing ran.
                    recordCrash(batchId, "error.etl.batch.crashed:"
                            + (e.getMessage() == null ? e.toString() : e.getMessage()),
                            trigger, batchRunIdRef.get());
                } finally {
                    // Covers a crash before execute() reaches its own finally; token-scoped so
                    // a stale worker cannot delete a newer run's live progress row.
                    progressStore.finishBatch(batchId, queued.runToken());
                    runControl.release(queued);
                    guard.release(batchKey(batchId));
                }
            });
            return true;
        } catch (RejectedExecutionException e) {
            // Releasing matters more than the message: a held key would read as running forever.
            if (control != null) {
                runControl.release(control);
                progressStore.finishBatch(batchId, control.runToken());
            } else {
                progressStore.finishBatch(batchId);
            }
            recordSkipped(batchId, trigger, "queue full");
            guard.release(batchKey(batchId));
            throw new IllegalStateException("error.etl.queue.full");
        } catch (RuntimeException e) {
            if (control != null) {
                runControl.release(control);
                progressStore.finishBatch(batchId, control.runToken());
            } else {
                progressStore.finishBatch(batchId);
            }
            guard.release(batchKey(batchId));
            throw e;
        }
    }

    /** A trigger that could not start is visible in the batch history. */
    private void recordSkipped(Long batchId, EtlRunTrigger trigger, String reason) {
        try {
            if (!batchRepository.existsById(batchId)) {
                return;
            }
            Instant now = Instant.now();
            EtlBatchRun run = new EtlBatchRun();
            run.setRunId(UUID.randomUUID().toString());
            run.setBatchId(batchId);
            run.setStartedAt(now);
            run.setFinishedAt(now);
            run.setDurationMs(0L);
            run.setTriggerType((trigger == null ? EtlRunTrigger.MANUAL : trigger).name());
            run.setSuccess(false);
            run.setSkipped(true);
            run.setSkipReason(reason);
            run.setMembers(0);
            run.setOkCount(0);
            run.setFailedCount(0);
            run.setSkippedCount(0);
            run.setRowsRead(0L);
            run.setRowsWritten(0L);
            batchRunRepository.save(run);
            log.debug("ETL batch {} trigger skipped ({}); recorded in history", batchId, reason);
        } catch (RuntimeException e) {
            log.warn("Could not record the skipped ETL batch trigger for {}: {}",
                    batchId, e.getMessage());
        }
    }

    /**
     * Runs the members in id order on one connection pair. A busy member is skipped, and a
     * failure never stops the tables behind it; the summary records both.
     */
    public void execute(Long batchId) {
        execute(batchId, EtlRunTrigger.MANUAL);
    }

    public void execute(Long batchId, EtlRunTrigger trigger) {
        execute(batchId, trigger, null);
    }

    /** {@code provided} is the handle submit registered before queueing; null registers one. */
    void execute(Long batchId, EtlRunTrigger trigger, EtlRunControl.Handle provided) {
        execute(batchId, trigger, provided, null, null);
    }

    /**
     * Runs all members, or only {@code onlyTaskIds} when a failed-member retry selected a
     * subset. The member filter is applied to the freshly loaded member list so a task removed
     * after submit is never executed by a stale id.
     */
    void execute(Long batchId, EtlRunTrigger trigger, EtlRunControl.Handle provided,
                 List<Long> onlyTaskIds, String retryOfRunId) {
        execute(batchId, trigger, provided, onlyTaskIds, retryOfRunId, null);
    }

    void execute(Long batchId, EtlRunTrigger trigger, EtlRunControl.Handle provided,
                 List<Long> onlyTaskIds, String retryOfRunId,
                 java.util.concurrent.atomic.AtomicReference<String> batchRunIdOut) {
        EtlBatch batch = batchRepository.findById(batchId)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.batch.not.found"));
        List<EtlTask> allMembers = taskRepository.findByBatchIdOrderByIdAsc(batchId);
        List<EtlTask> members = allMembers;
        if (onlyTaskIds != null) {
            Set<Long> selected = new LinkedHashSet<>(onlyTaskIds);
            members = allMembers.stream()
                    .filter(member -> member.getId() != null && selected.contains(member.getId()))
                    .toList();
        }
        requireNoDraftMembers(members);
        Instant startedAt = Instant.now();
        String batchRunId = UUID.randomUUID().toString();
        if (batchRunIdOut != null) {
            batchRunIdOut.set(batchRunId);
        }
        EtlRunControl.Handle control = provided != null
                ? provided : runControl.registerBatch(batchId);

        int ok = 0;
        int failed = 0;
        int skipped = 0;
        int usedParallelism = 1;
        long rowsRead = 0;
        long rowsWritten = 0;
        boolean leaseLost = false;
        boolean memberCanceled = false;
        boolean interruptedRun = false;
        AtomicReference<String> workerCrash = new AtomicReference<>();
        try {
            // Canceled while queued: do not open the pools just to break out of the loop.
            if (!control.isCancelled()) {
                progressStore.startBatch(batchId, trigger, members.size(), startedAt,
                        control.runToken(), batchRunId);
                int parallelism = effectiveParallelism(batch);
                if (parallelism <= 1 || members.size() <= 1) {
                    usedParallelism = 1;
                    try (EtlConnections connections = new EtlConnections(dataSourceManager)) {
                        for (EtlTask member : members) {
                            if (guard.isLeaseLost(batchKey(batchId))) {
                                // Another node owns the batch now; stop before writing beside it.
                                leaseLost = true;
                                break;
                            }
                            if (control.isCancelled()
                                    || progressStore.isBatchCancelRequested(batchId, batchRunId)) {
                                break;
                            }
                            Long memberId = member.getId();
                            progressStore.updateBatch(batchId, memberId, ok + failed + skipped,
                                    rowsRead, rowsWritten);
                            if (!guard.tryAcquire(memberId)) {
                                skipped++;
                                taskService.recordBatchSkipped(memberId, "already running",
                                        trigger, batchRunId);
                                log.info("ETL batch {} skipped task {}: it is already running",
                                        batchId, memberId);
                                continue;
                            }
                            try {
                                if (guard.isTaskLeaseLost(memberId)) {
                                    failed++;
                                    log.warn("ETL task {} inside batch {} lost its lease; skipped",
                                            memberId, batchId);
                                    continue;
                                }
                                if (control.isCancelled()
                                        || progressStore.isBatchCancelRequested(batchId,
                                                batchRunId)) {
                                    break;
                                }
                                EtlRunResult result = taskService.executeWithin(
                                        memberId, connections, trigger, batchRunId);
                                rowsRead += result.rowsRead();
                                rowsWritten += result.rowsWritten();
                                if (result.canceled()) {
                                    memberCanceled = true;
                                    break;
                                } else if (result.success()) {
                                    ok++;
                                } else {
                                    failed++;
                                }
                            } catch (RuntimeException e) {
                                failed++;
                                taskService.recordFailure(memberId, e.getMessage(), trigger,
                                        batchRunId);
                                log.warn("ETL task {} failed inside batch {}: {}",
                                        memberId, batchId, e.getMessage());
                            } finally {
                                guard.release(memberId);
                            }
                        }
                    }
                } else {
                    usedParallelism = parallelism;
                    AtomicInteger okCount = new AtomicInteger();
                    AtomicInteger failedCount = new AtomicInteger();
                    AtomicInteger skippedCount = new AtomicInteger();
                    AtomicInteger completedCount = new AtomicInteger();
                    AtomicLong readCount = new AtomicLong();
                    AtomicLong writtenCount = new AtomicLong();
                    AtomicBoolean leaseLostFlag = new AtomicBoolean();
                    AtomicBoolean canceledFlag = new AtomicBoolean();
                    AtomicBoolean interruptedFlag = new AtomicBoolean();
                    java.util.Set<Long> activeMembers = java.util.concurrent.ConcurrentHashMap
                            .newKeySet();
                    int poolSize = Math.max(2, parallelism + 1);
                    EtlBatchParallelStats.recordRun(batchId, parallelism);
                    // A bounded in-flight window (2x workers) plus the adaptive gate gives the
                    // batch backpressure: large batches do not queue every member at once, and
                    // failures shrink the number of active members until successes restore it.
                    int maxInFlight = Math.max(1, Math.min(members.size(), parallelism * 2));
                    EtlBatchConcurrencyGate gate = new EtlBatchConcurrencyGate(parallelism);
                    try (EtlConnections connections = new EtlConnections(dataSourceManager,
                            poolSize)) {
                        ExecutorService memberPool = Executors.newFixedThreadPool(parallelism, r -> {
                            Thread thread = new Thread(r, "etl-batch-" + batchId);
                            thread.setDaemon(true);
                            return thread;
                        });
                        java.util.concurrent.ExecutorCompletionService<Void> completions =
                                new java.util.concurrent.ExecutorCompletionService<>(memberPool);
                        java.util.Iterator<EtlTask> pending = members.iterator();
                        int inFlight = 0;
                        try {
                            java.util.function.Function<EtlTask, java.util.concurrent.Callable<Void>>
                                    factory = member -> () -> {
                                long submittedAt = System.nanoTime();
                                boolean gateAcquired = false;
                                Boolean outcome = null;
                                try {
                                    if (leaseLostFlag.get() || canceledFlag.get()) {
                                        return null;
                                    }
                                    gate.acquire();
                                    gateAcquired = true;
                                    EtlBatchParallelStats.recordMemberQueueWait(batchId,
                                            System.nanoTime() - submittedAt);
                                    if (leaseLostFlag.get() || canceledFlag.get()) {
                                        return null;
                                    }
                                    if (guard.isLeaseLost(batchKey(batchId))) {
                                        leaseLostFlag.set(true);
                                        return null;
                                    }
                                    if (control.isCancelled()
                                            || progressStore.isBatchCancelRequested(batchId,
                                                    batchRunId)) {
                                        canceledFlag.set(true);
                                        return null;
                                    }
                                    Long memberId = member.getId();
                                    progressStore.updateBatch(batchId, memberId,
                                            completedCount.get(), readCount.get(),
                                            writtenCount.get());
                                    if (!guard.tryAcquire(memberId)) {
                                        skippedCount.incrementAndGet();
                                        completedCount.incrementAndGet();
                                        taskService.recordBatchSkipped(memberId,
                                                "already running", trigger, batchRunId);
                                        log.info("ETL batch {} skipped task {}: it is already"
                                                + " running", batchId, memberId);
                                        return null;
                                    }
                                    try {
                                        activeMembers.add(memberId);
                                        if (guard.isTaskLeaseLost(memberId)) {
                                            failedCount.incrementAndGet();
                                            outcome = true;
                                            log.warn("ETL task {} inside batch {} lost its lease;"
                                                    + " skipped", memberId, batchId);
                                            return null;
                                        }
                                        if (control.isCancelled()
                                                || progressStore.isBatchCancelRequested(batchId,
                                                        batchRunId)) {
                                            canceledFlag.set(true);
                                            return null;
                                        }
                                        EtlRunResult result = taskService.executeWithin(
                                                memberId, connections, trigger, batchRunId);
                                        readCount.addAndGet(result.rowsRead());
                                        writtenCount.addAndGet(result.rowsWritten());
                                        if (result.canceled()) {
                                            canceledFlag.set(true);
                                        } else if (result.success()) {
                                            okCount.incrementAndGet();
                                            outcome = false;
                                        } else {
                                            failedCount.incrementAndGet();
                                            outcome = true;
                                        }
                                    } catch (RuntimeException e) {
                                        failedCount.incrementAndGet();
                                        outcome = true;
                                        taskService.recordFailure(memberId, e.getMessage(),
                                                trigger, batchRunId);
                                        log.warn("ETL task {} failed inside batch {}: {}",
                                                memberId, batchId, e.getMessage());
                                    } finally {
                                        activeMembers.remove(memberId);
                                        guard.release(memberId);
                                        completedCount.incrementAndGet();
                                        progressStore.updateBatch(batchId, memberId,
                                                completedCount.get(), readCount.get(),
                                                writtenCount.get());
                                    }
                                } finally {
                                    if (gateAcquired) {
                                        gate.release(outcome);
                                    }
                                }
                                return null;
                            };
                            while (inFlight < maxInFlight && pending.hasNext()) {
                                completions.submit(factory.apply(pending.next()));
                                inFlight++;
                            }
                            while (inFlight > 0) {
                                Future<Void> done = completions.take();
                                inFlight--;
                                try {
                                    done.get();
                                } catch (ExecutionException e) {
                                    Throwable cause = e.getCause() == null ? e : e.getCause();
                                    String detail = "error.etl.batch.workerCrashed:"
                                            + (cause.getMessage() == null
                                                    ? cause.toString() : cause.getMessage());
                                    workerCrash.compareAndSet(null, detail);
                                    log.warn("ETL batch {} {}", batchId, detail);
                                }
                                while (inFlight < maxInFlight && pending.hasNext()
                                        && !leaseLostFlag.get() && !canceledFlag.get()) {
                                    completions.submit(factory.apply(pending.next()));
                                    inFlight++;
                                }
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            interruptedFlag.set(true);
                            for (Long active : activeMembers) {
                                taskService.cancel(active);
                            }
                        } finally {
                            memberPool.shutdownNow();
                            boolean interrupted = Thread.interrupted();
                            // Never close the target pools or release the batch lease while a
                            // member worker is still writing: a new run could start on the
                            // same targets. Query timeouts bound a stuck JDBC call.
                            boolean terminated = false;
                            while (!terminated) {
                                try {
                                    terminated = memberPool.awaitTermination(
                                            30, TimeUnit.SECONDS);
                                    if (!terminated) {
                                        log.warn("ETL batch {} member workers are still"
                                                + " running; keeping the batch lease and"
                                                + " pools open", batchId);
                                    }
                                } catch (InterruptedException e) {
                                    interrupted = true;
                                }
                            }
                            if (interrupted) {
                                Thread.currentThread().interrupt();
                            }
                        }
                    }
                    ok = okCount.get();
                    failed = failedCount.get();
                    skipped = skippedCount.get();
                    rowsRead = readCount.get();
                    rowsWritten = writtenCount.get();
                    leaseLost = leaseLostFlag.get();
                    memberCanceled = canceledFlag.get();
                    interruptedRun = interruptedFlag.get();
                }
            }

            if (leaseLost || workerCrash.get() != null || interruptedRun) {
                failed = Math.max(failed, members.size() - ok - skipped);
            }
            boolean canceled = control.isCancelled()
                    || progressStore.isBatchCancelRequested(batchId, batchRunId)
                    || memberCanceled;
            String failureDetail = leaseLost
                    ? "error.etl.batch.leaseLost"
                    : workerCrash.get() != null ? workerCrash.get()
                    : interruptedRun ? "error.etl.batch.interrupted" : null;
            recordRun(batch, batchRunId, startedAt, trigger, canceled,
                    canceled ? (control.isCancelled() ? control.cancelReason()
                            : "error.etl.cancelled") : null, members.size(), ok, failed,
                    skipped, rowsRead, rowsWritten, usedParallelism, retryOfRunId,
                    failureDetail);
        } finally {
            progressStore.finishBatch(batchId, control.runToken());
            runControl.release(control);
        }
    }

    @Transactional
    public EtlBatch saveSettings(EtlBatch form, AccessGuard actor) {
        validateSettings(form);
        EtlExecutionGuard.MutationLease batchLease = null;
        try {
        EtlBatch entity;
        if (form.getId() == null) {
            entity = new EtlBatch();
            entity.setEnabled(false);
            entity.setSourceDbId(form.getSourceDbId());
            entity.setTargetDbId(form.getTargetDbId());
            entity.setTargetKind(form.getTargetKindOrDefault());
            entity.setOwnerUsername(actor.username());
            if (form.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
                if (form.getSourceDbId() == null) {
                    throw new IllegalArgumentException("error.etl.source.missing");
                }
                DatabaseConfig source = databaseConfigService.findById(form.getSourceDbId())
                        .orElseThrow(() -> new IllegalArgumentException(
                                "error.etl.source.missing"));
                requireJdbcBatchSource(source);
                KafkaTarget kafka = kafkaTargets == null || form.getTargetDbId() == null
                        ? null : kafkaTargets.find(form.getTargetDbId()).orElse(null);
                if (kafka == null) {
                    throw new IllegalArgumentException("error.etl.kafka.target.missing");
                }
                Ownership.requireReferenceable(source.getOwnerUsername(), source.getName(),
                        actor);
                Ownership.requireReferenceable(kafka.getOwnerUsername(), kafka.getName(),
                        actor);
            } else {
                DatabaseConfig source = EtlTaskValidation.validateConnections(
                        databaseConfigService, form.getSourceDbId(), form.getTargetDbId());
                requireJdbcBatchSource(source);
                DatabaseConfig target = targetConfig(form.getTargetDbId());
                EtlTaskValidation.rejectSameEndpointForBatch(source, target);
                // The create branch is a second way into a new batch. A batch is a standing
                // instruction to read one side and write the other with the stored credentials,
                // so it obeys the same reference rule as createWithTables.
                Ownership.requireReferenceable(source.getOwnerUsername(), source.getName(), actor);
                Ownership.requireReferenceable(target.getOwnerUsername(), target.getName(), actor);
            }
        } else {
            // Serialize with member changes and runs, then reload inside the lease so a
            // concurrent delete/update is not overwritten by a stale entity.
            batchLease = guard.lockForMutation(batchKey(form.getId()));
            if (!batchLease.acquired()) {
                throw new IllegalStateException("error.etl.batch.running");
            }
            entity = batchRepository.findById(form.getId())
                    .orElseThrow(() -> new IllegalArgumentException("error.etl.batch.not.found"));
            actor.requireEditable(entity.getOwnerUsername());
            // The connection pair is fixed once members exist; the form's values are ignored.
        }
        if (Boolean.TRUE.equals(entity.getEnabled())
                && (form.getCronExpression() == null || form.getCronExpression().isBlank())) {
            // An enabled batch without a cron is cancelled by the scheduler but still shown as
            // enabled, and nothing re-registers it. setEnabled already refuses this state.
            throw new IllegalArgumentException("error.etl.cron.required");
        }
        entity.setName(form.getName().trim());
        entity.setDescription(trimToNull(form.getDescription()));
        entity.setCronExpression(trimToNull(form.getCronExpression()));
        entity.setTimeoutSeconds(form.getTimeoutSeconds());
        entity.setParallelism(form.getParallelism());

        EtlBatch saved = batchRepository.save(entity);
        events.publishEvent(new EtlBatchChangedEvent(saved.getId(), false));
        return saved;
        } finally {
            if (batchLease != null) {
                batchLease.close();
            }
        }
    }

    @Transactional
    public void setEnabled(Long id, boolean enabled, AccessGuard actor) {
        EtlBatch batch = batchRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.batch.not.found"));
        actor.requireEditable(batch.getOwnerUsername());
        if (enabled) {
            // Serialize with member removal and settings saves; re-read inside the lease so
            // removing the last member cannot race this enable check into an empty enabled
            // batch. A running batch holds the same key and is refused until it finishes.
            try (EtlExecutionGuard.MutationLease lease = guard.lockForMutation(batchKey(id))) {
                if (!lease.acquired()) {
                    throw new IllegalStateException("error.etl.batch.running");
                }
                batch = reloadBatch(id);
                actor.requireEditable(batch.getOwnerUsername());
                validateEnable(batch, id);
                batchRepository.updateEnabled(id, true, Instant.now());
                batch.setEnabled(true);
                events.publishEvent(new EtlBatchChangedEvent(id, false));
            }
            return;
        }
        batchRepository.updateEnabled(id, false, Instant.now());
        batch.setEnabled(false);
        events.publishEvent(new EtlBatchChangedEvent(id, false));
    }

    private void validateEnable(EtlBatch batch, Long id) {
        if (batch.getCronExpression() == null || batch.getCronExpression().isBlank()) {
            throw new IllegalArgumentException("error.etl.cron.required");
        }
        // A batch saved before save-time validation existed may carry a cron the scheduler
        // cannot parse; enabling it would only log a warning and leave the group marked as
        // scheduled while none of its tables ever runs.
        if (batch.getCronExpression().trim().length() > 128) {
            throw new IllegalArgumentException("error.etl.cron.tooLong");
        }
        if (!CronExpression.isValidExpression(batch.getCronExpression().trim())) {
            throw new IllegalArgumentException("error.etl.cron.invalid");
        }
        List<EtlTask> members = taskRepository.findByBatchIdOrderByIdAsc(id);
        if (members.isEmpty()) {
            throw new IllegalArgumentException("error.etl.batch.empty");
        }
        requireNoDraftMembers(members);
    }

    @Transactional
    public void delete(Long id, AccessGuard actor) {
        EtlBatch batch = batchRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.batch.not.found"));
        actor.requireEditable(batch.getOwnerUsername());
        // Every key is held until commit, so a run cannot start between the checks and the
        // delete (its checkpoint would be cleared and its lease row dropped under it).
        try (EtlExecutionGuard.MutationLease batchLease = guard.lockForMutation(batchKey(id))) {
            if (!batchLease.acquired()) {
                throw new IllegalStateException("error.etl.batch.running");
            }
            // Reload inside the lease: a settings save that committed while this call waited
            // would otherwise leave a stale version for delete(batch) and fail the request.
            EtlBatch current = reloadBatch(id);
            actor.requireEditable(current.getOwnerUsername());
            List<EtlTask> members = taskRepository.findByBatchIdOrderByIdAsc(id);
            List<EtlExecutionGuard.MutationLease> memberLeases = new ArrayList<>();
            try {
                for (EtlTask member : members) {
                    EtlExecutionGuard.MutationLease memberLease =
                            guard.lockForMutation(member.getId());
                    if (!memberLease.acquired()) {
                        throw new IllegalStateException("error.etl.batch.memberRunning");
                    }
                    memberLeases.add(memberLease);
                }
                for (EtlTask member : members) {
                    // The task rows go with the batch; a resume position without its source
                    // is noise.
                    checkpointStore.clear(member.getId());
                    EtlPathStats.evictTask(member.getId());
                }
                taskRepository.deleteAll(members);
                batchRepository.delete(current);
            } finally {
                // A refusal above leaves the already-taken member leases to the transaction's
                // afterCompletion (rollback); closing here also covers a hand-built caller.
                for (EtlExecutionGuard.MutationLease memberLease : memberLeases) {
                    memberLease.close();
                }
            }
        }
        EtlBatchParallelStats.evictBatch(id);
        events.publishEvent(new EtlBatchChangedEvent(id, true));
    }

    public boolean isRunning(Long batchId) {
        return guard.isRunning(batchKey(batchId));
    }

    static String batchKey(Long batchId) {
        return "batch:" + batchId;
    }

    private static void validateSettings(EtlBatch form) {
        if (form.getName() == null || form.getName().isBlank()) {
            throw new IllegalArgumentException("error.etl.batch.name.required");
        }
        if (form.getName().trim().length() > 128) {
            throw new IllegalArgumentException("error.etl.batch.name.tooLong");
        }
        if (form.getDescription() != null
                && form.getDescription().trim().length() > 512) {
            throw new IllegalArgumentException("error.etl.batch.description.tooLong");
        }
        if (form.getCronExpression() != null && !form.getCronExpression().isBlank()) {
            String cron = form.getCronExpression().trim();
            if (cron.length() > 128) {
                throw new IllegalArgumentException("error.etl.cron.tooLong");
            }
            if (!CronExpression.isValidExpression(cron)) {
                throw new IllegalArgumentException("error.etl.cron.invalid");
            }
        }
        if (form.getTimeoutSeconds() != null && form.getTimeoutSeconds() < 0) {
            throw new IllegalArgumentException("error.etl.timeout.invalid");
        }
        if (form.getParallelism() != null
                && (form.getParallelism() < 1 || form.getParallelism() > 8)) {
            throw new IllegalArgumentException("error.etl.batch.parallelism.invalid");
        }
    }

    private static String trimToNull(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    /** Batches build members from a JDBC table catalog; native MongoDB is standalone-only. */
    private static void requireJdbcBatchSource(DatabaseConfig source) {
        if (source == null) {
            throw new IllegalArgumentException("error.etl.source.missing");
        }
        DatabaseType type = source.effectiveType();
        if (type == null || !type.hasJdbcDriver()) {
            throw new IllegalArgumentException("error.etl.batch.sourceJdbcOnly");
        }
    }

    private static List<String> requireSelection(List<String> tables) {
        Set<String> chosen = new LinkedHashSet<>();
        if (tables != null) {
            for (String table : tables) {
                if (table != null && !table.isBlank()) {
                    chosen.add(table.trim());
                }
            }
        }
        if (chosen.isEmpty()) {
            throw new EtlBatchTableException("error.etl.batch.tables.none", List.of());
        }
        return List.copyOf(chosen);
    }

    /**
     * Checks the selection against the live catalog and returns the tables in catalog order, so
     * members are created in a stable order. Every problem is reported with the names that caused
     * it; nothing is skipped.
     */
    private static List<String> validateTables(List<String> chosen,
                                               ConnectionCatalogService.Tables catalog,
                                               Set<String> takenTargets,
                                               DatabaseConfig targetConfig) {
        List<String> known = catalog.allNames();
        Set<String> knownSet = new LinkedHashSet<>(known);

        List<String> unknown = chosen.stream().filter(name -> !knownSet.contains(name)).toList();
        if (!unknown.isEmpty()) {
            throw new EtlBatchTableException("error.etl.batch.tables.unknown", unknown);
        }

        List<String> invalid = chosen.stream().filter(name -> !isUsableTargetTable(name)).toList();
        if (!invalid.isEmpty()) {
            throw new EtlBatchTableException("error.etl.batch.tables.invalid", invalid);
        }

        // Resolve the target the same way the runner does. A member stored as "SCHEMA.a"
        // and a catalog name "a" are the same physical table; comparing raw text would let
        // both into the batch. The same resolution must also run INSIDE the selection: on a
        // case-sensitive source (PostgreSQL) "T1" and "t1" are two tables, but on a folding
        // target both become one — two OVERWRITE members would then take turns wiping each
        // other, reporting SUCCESS.
        Map<String, String> firstByTarget = new LinkedHashMap<>();
        List<String> existing = new ArrayList<>();
        for (String name : chosen) {
            String key = EtlSqlSupport.targetKey(targetConfig, name);
            if (takenTargets.contains(key) || firstByTarget.putIfAbsent(key, name) != null) {
                existing.add(name);
            }
        }
        if (!existing.isEmpty()) {
            throw new EtlBatchTableException("error.etl.batch.tables.exists", existing);
        }

        return known.stream().filter(chosen::contains).toList();
    }

    private DatabaseConfig targetConfig(Long targetDbId) {
        return databaseConfigService.findById(targetDbId)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.target.missing"));
    }

    private static boolean isUsableTargetTable(String name) {
        return name.length() <= 256 && EtlSqlSupport.PLAIN_IDENTIFIER.matcher(name).matches();
    }

    private void recordRun(EtlBatch batch, String batchRunId, Instant startedAt,
                           EtlRunTrigger trigger, boolean canceled, String cancelReason,
                           int members, int ok, int failed, int skipped, long rowsRead,
                           long rowsWritten, int parallelism, String retryOfRunId,
                           String failureDetail) {
        // Re-read: the batch was loaded before the members ran, and a settings edit meanwhile
        // bumps @Version. Writing the pre-run snapshot would lose that edit or fail the merge,
        // turning a run that finished every member into "crashed outside the member loop".
        Long batchId = batch.getId();
        batch = batchRepository.findById(batchId).orElse(null);
        if (batch == null) {
            log.debug("ETL batch {} was deleted during its run; nothing to record", batchId);
            return;
        }
        // A skipped member means its table was not refreshed, so the batch is not a clean success
        // even though nothing failed.
        boolean success = failed == 0 && skipped == 0 && !canceled && failureDetail == null;
        // Nothing succeeded: the batch failed, not "partially succeeded". Keep the counts in
        // the FAILED line so the list badge and the run detail still say how much ran.
        boolean nothingSucceeded = ok == 0 && (failed > 0 || skipped > 0);
        String resultText = canceled
                ? "CANCELED members=" + members + " ok=" + ok + " failed=" + failed
                + " skipped=" + skipped + " read=" + rowsRead + " written=" + rowsWritten
                + " error=" + (cancelReason == null ? "error.etl.cancelled" : cancelReason)
                : success
                ? "SUCCESS members=" + members + " read=" + rowsRead + " written=" + rowsWritten
                : (nothingSucceeded ? "FAILED" : "PARTIAL") + " members=" + members
                + " ok=" + ok + " failed=" + failed
                + " skipped=" + skipped + " read=" + rowsRead + " written=" + rowsWritten
                + (failureDetail == null ? "" : " error=" + failureDetail);
        Instant finishedAt = Instant.now();
        batch.setLastRunTime(finishedAt);
        batch.setLastRunSuccess(success);
        batch.setLastRunResult(resultText);
        try {
            batchRepository.save(batch);
        } catch (RuntimeException first) {
            // setEnabled/another edit bumped @Version between our re-read and save. Apply
            // the outcome once more to the fresh row instead of losing the run summary.
            log.warn("Could not update ETL batch {} after its run; retrying on a fresh row: {}",
                    batchId, first.getMessage());
            EtlBatch fresh = batchRepository.findById(batchId).orElse(null);
            if (fresh == null) {
                log.debug("ETL batch {} was deleted during its run; nothing to record",
                        batchId);
                return;
            }
            fresh.setLastRunTime(finishedAt);
            fresh.setLastRunSuccess(success);
            fresh.setLastRunResult(resultText);
            batch = fresh;
            try {
                batchRepository.save(batch);
            } catch (RuntimeException second) {
                log.warn("Could not update ETL batch {} after its run: {}",
                        batchId, second.getMessage());
                return;
            }
        }

        EtlBatchRun run = new EtlBatchRun();
        run.setRunId(batchRunId);
        run.setBatchId(batchId);
        run.setStartedAt(startedAt);
        run.setFinishedAt(batch.getLastRunTime());
        run.setDurationMs(Math.max(0L,
                java.time.Duration.between(startedAt, batch.getLastRunTime()).toMillis()));
        run.setTriggerType((trigger == null ? EtlRunTrigger.MANUAL : trigger).name());
        run.setSuccess(success);
        run.setCanceled(canceled);
        run.setMembers(members);
        run.setOkCount(ok);
        run.setFailedCount(failed);
        run.setSkippedCount(skipped);
        run.setRowsRead(rowsRead);
        run.setRowsWritten(rowsWritten);
        run.setParallelism(parallelism);
        run.setRetryOfRunId(retryOfRunId);
        try {
            batchRunRepository.save(run);
        } catch (RuntimeException e) {
            // The member history and the batch's last-run summary are already durable; a
            // missing aggregate row must not turn a finished batch into a failure.
            log.warn("Could not record the ETL batch run history for {}: {}",
                    batchId, e.getMessage());
        }
        publishRunFinished(batchId, batchRunId, trigger, success, canceled, members, ok,
                failed, skipped, rowsRead, rowsWritten, retryOfRunId);
    }

    /**
     * Publishes the batch-level lifecycle event once per finished run. Member tasks still
     * publish their own ETL_RUN_FINISHED for the Open API, but the completion notifier
     * suppresses those children so a human gets one batch summary instead of one per table.
     */
    private void publishRunFinished(Long batchId, String batchRunId, EtlRunTrigger trigger,
                                    boolean success, boolean canceled, int members, int ok,
                                    int failed, int skipped, long rowsRead, long rowsWritten,
                                    String retryOfRunId) {
        if (events == null) {
            return;
        }
        try {
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("batchRunId", batchRunId);
            data.put("members", members);
            data.put("ok", ok);
            data.put("failed", failed);
            data.put("skipped", skipped);
            data.put("rowsRead", rowsRead);
            data.put("rowsWritten", rowsWritten);
            data.put("trigger", (trigger == null ? EtlRunTrigger.MANUAL : trigger).name());
            data.put("canceled", canceled);
            if (retryOfRunId != null && !retryOfRunId.isBlank()) {
                data.put("retryOfRunId", retryOfRunId);
            }
            events.publishEvent(new com.qqmu.jync.service.openapi.OpenApiEvent(
                    com.qqmu.jync.service.openapi.OpenApiEvent.ETL_BATCH_RUN_FINISHED,
                    "etl-batch", batchId, null, success, data));
        } catch (RuntimeException e) {
            // A listener or dispatcher failure must never turn a finished batch into a crash.
            log.warn("Could not publish the ETL batch run-finished event for {}: {}",
                    batchId, e.toString());
        }
    }

    /**
     * Records a batch failure that happened before the member loop could write its summary.
     * Defensive on purpose: the caller is already reporting a crash, and a failing write must
     * not turn it into a second one.
     */
    boolean recordCrash(Long batchId, String detail) {
        return recordCrash(batchId, detail, EtlRunTrigger.MANUAL);
    }

    boolean recordCrash(Long batchId, String detail, EtlRunTrigger trigger) {
        return recordCrash(batchId, detail, trigger, null);
    }

    /**
     * Crash history for a run the killed process never persisted.
     *
     * @param runId the id the killed run had assigned to its member rows, so their history
     *              links to this recovered run instead of a phantom row; {@code null} mints
     *              a fresh one
     */
    boolean recordCrash(Long batchId, String detail, EtlRunTrigger trigger, String runId) {
        boolean[] historySaved = {false};
        try {
            java.util.Optional<EtlBatch> found = batchRepository.findById(batchId);
            if (found.isEmpty()) {
                return true;            // batch deleted; nothing left to record
            }
            found.ifPresent(batch -> {
                Instant now = Instant.now();
                batch.setLastRunTime(now);
                batch.setLastRunSuccess(false);
                batch.setLastRunResult("FAILED error=" + detail);
                try {
                    batchRepository.save(batch);
                } catch (RuntimeException e) {
                    // Keep trying to write the run history: the crash row is the durable record.
                    log.warn("Could not update ETL batch {} after its crash: {}", batchId,
                            e.getMessage());
                }

                // A crash before the member loop still has to appear in history and in the
                // failure views; the batch row alone is not a run.
                EtlBatchRun run = new EtlBatchRun();
                run.setRunId(runId == null || runId.isBlank()
                        ? UUID.randomUUID().toString() : runId);
                run.setBatchId(batchId);
                run.setStartedAt(now);
                run.setFinishedAt(now);
                run.setDurationMs(0L);
                run.setTriggerType((trigger == null ? EtlRunTrigger.MANUAL : trigger).name());
                run.setSuccess(false);
                run.setCanceled(false);
                run.setSkipped(false);
                int members;
                try {
                    members = (int) Math.min(Integer.MAX_VALUE, taskRepository.countByBatchId(batchId));
                } catch (RuntimeException e) {
                    // The crash may be the metadata store itself; still leave the run row.
                    members = 0;
                }
                run.setMembers(members);
                run.setOkCount(0);
                run.setFailedCount(members);
                run.setSkippedCount(0);
                run.setRowsRead(0L);
                run.setRowsWritten(0L);
                run.setParallelism(1);
                try {
                    batchRunRepository.save(run);
                    historySaved[0] = true;
                } catch (RuntimeException e) {
                    log.debug("Could not record the ETL batch {} crash history: {}",
                            batchId, e.getMessage());
                }
            });
        } catch (RuntimeException e) {
            log.warn("Could not record the ETL batch {} failure: {}", batchId, e.getMessage());
            return false;
        }
        return historySaved[0];
    }

    /** Resolved topic for duplicate detection; an invalid template is left to the precheck. */
    private static String kafkaTopic(KafkaTarget target, Long batchId, String schema,
                                     String table) {
        try {
            return target.getMqTypeOrDefault() == com.qqmu.jync.model.MqType.ROCKETMQ
                    ? com.qqmu.jync.service.kafka.RocketMqTopics.resolve(
                            target.getTopicTemplate(), batchId, schema, table)
                    : com.qqmu.jync.service.kafka.KafkaTopics.resolve(
                            target.getTopicTemplate(), batchId, schema, table);
        } catch (RuntimeException e) {
            return table.toUpperCase(java.util.Locale.ROOT);
        }
    }

    private static void requireDistinctKafkaTopics(KafkaTarget target, Long batchId,
                                                   String schema, List<String> tables) {
        if (target.getTopicTemplate() == null
                || !target.getTopicTemplate().contains("{table}")) {
            // One shared topic is a legitimate batch shape (key includes the table).
            return;
        }
        Map<String, String> seen = new LinkedHashMap<>();
        List<String> duplicate = new ArrayList<>();
        for (String table : tables) {
            String topic = kafkaTopic(target, batchId, schema, table);
            if (seen.putIfAbsent(topic, table) != null) {
                duplicate.add(table);
            }
        }
        if (!duplicate.isEmpty()) {
            throw new EtlBatchTableException("error.etl.batch.tables.exists", duplicate);
        }
    }

    List<EtlTask> buildMembers(EtlBatch batch, List<String> tables, String schema,
                               DatabaseConfig source) {
        return buildMembers(batch, tables, schema, source, EtlWriteMode.OVERWRITE,
                List.of(), Map.of());
    }

    List<EtlTask> buildMembers(EtlBatch batch, List<String> tables, String schema,
                               DatabaseConfig source, EtlWriteMode mode,
                               List<String> sharedKeys, Map<String, List<String>> derivedKeys) {
        SqlDialect dialect = dialectFactory.forType(source.effectiveType(), null, source.resolvedFamily());
        List<EtlTask> created = new ArrayList<>(tables.size());
        for (String table : tables) {
            EtlTask task = new EtlTask();
            task.setName(table);
            task.setBatchId(batch.getId());
            task.setSourceDbId(batch.getSourceDbId());
            task.setTargetDbId(batch.getTargetDbId());
            task.setTargetKind(batch.getTargetKindOrDefault());
            task.setSourceSql(EtlBatchTableSql.selectAll(dialect, schema, table));
            task.setTargetTable(table);
            task.setWriteMode(mode);
            if (mode == EtlWriteMode.UPSERT
                    || batch.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
                task.setUpsertKeyColumns(upsertKeysFor(table, sharedKeys, derivedKeys));
            }
            task.setEnabled(false);
            task.setTimeoutSeconds(batch.getTimeoutSeconds());
            // A member is edited through its batch, so it belongs to whoever owns the batch.
            task.setOwnerUsername(batch.getOwnerUsername());
            created.add(task);
        }
        return created;
    }
}
