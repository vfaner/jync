package com.qqmu.jync.service;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.quartz.CronExpression;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.service.audit.AuditDetail;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.auth.Ownership;
import com.qqmu.jync.dto.RedisProjectionConfig;
import com.qqmu.jync.dto.ProgressStatusRow;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ChunkCheckpoint;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.RedisTarget;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.model.SyncSourceKind;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.TaskStatus;
import com.qqmu.jync.repository.AlertStateRepository;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.ChunkCheckpointRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.SyncProgressRepository;
import com.qqmu.jync.repository.TaskMetricSampleRepository;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.cdc.DmRlogAppendLogic;
import com.qqmu.jync.service.cdc.DmRlogAppendLogicException;
import com.qqmu.jync.service.cdc.PgLogicalCdcConsumer;
import com.qqmu.jync.service.cdc.YStreamServiceAdmin;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.SqlBodyConverter;
import com.qqmu.jync.service.metadata.CursorIndexProbe;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.metadata.MetadataReaderFactory;
import com.qqmu.jync.service.metadata.MetadataSnapshotService;
import com.qqmu.jync.service.projection.redis.RedisProjectionPolicy;
import com.qqmu.jync.service.projection.redis.RedisProjectionSignature;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncScheduler;
import com.qqmu.jync.service.task.SyncTaskRunner;
import com.qqmu.jync.service.task.SyncTaskStore;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

/** Project lifecycle: create, configure, start, stop and inspect. */
@Service
@Slf4j
public class ProjectService {

    /** Match the NOT NULL VARCHAR limits on the project row so overlong input is a field
     *  error rather than a H2 22001 constraint failure rendered as a generic 500. */
    private static final int NAME_MAX_LENGTH = 128;
    private static final int DESCRIPTION_MAX_LENGTH = 512;

    /**
     * Whitespace can never appear inside a mapped target table name. UNICODE_CHARACTER_CLASS
     * makes {@code \s} match the same set the browser's {@code /\s/} does, including the
     * full-width space (U+3000) Chinese users type and the non-breaking space (U+00A0).
     */
    private static final Pattern WHITESPACE =
            Pattern.compile("\\s+", Pattern.UNICODE_CHARACTER_CLASS);

    private final ProjectRepository projectRepository;
    private final DatabaseConfigRepository databaseConfigRepository;
    private final SyncProgressRepository progressRepository;
    private final ChangeLogRepository changeLogRepository;
    private final ChunkCheckpointRepository checkpointRepository;
    private final DataSourceManager dataSourceManager;
    private final MetadataReaderFactory readerFactory;
    private final MetadataSnapshotService snapshotService;
    private final SyncContextFactory contextFactory;
    private final SyncScheduler scheduler;
    private final SyncTaskRunner taskRunner;
    private final SyncTaskStore taskStore;
    private final SyncEngine syncEngine;
    private final SyncLockService lockService;
    private final AdminAuditService auditService;
    private final CdcConsumerManager cdcManager;
    private final SyncStateWriter stateWriter;
    private final CdcPositionStore positionStore;

    /** Optional so hand-built service tests keep the old constructor. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.FanoutPositionRepository fanoutPositions;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.FanoutProgressRepository fanoutProgress;
    /** Optional so hand-built service tests keep the old constructor. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.projection.redis.RedisTargetService redisTargets;
    /** Optional: removes the Redis Stream of a deleted project when that transport is on. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.fanout.FanoutStreamCleanup fanoutStreamCleanup;
    private final TaskMetricSampleRepository taskMetricSampleRepository;
    private final AlertStateRepository alertStateRepository;
    private final SyncProperties properties;
    private final RedisProjectionPolicy redisPolicy;
    /** Optional so hand-built service tests keep their constructor; Spring injects it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.KafkaTargetRepository kafkaTargetRepository;
    /** Optional so hand-built service tests keep their constructor; Spring injects it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.KafkaSourceManager kafkaSourceManager;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.RocketMqSourceManager rocketMqSourceManager;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.KafkaSourceOffsetRepository kafkaSourceOffsets;

    /**
     * Lenient reader for the persisted sync_config JSON, used only to recover the CURRENT
     * capture strategy of a row before it is overwritten. Mirrors
     * {@link CdcConsumerManager#strategyOf} semantics: unknown JSON fields are tolerated
     * and only truly corrupt or absent config degrades to POLLING. The leniency is
     * belt-and-braces — {@code SyncConfig} already carries
     * {@code @JsonIgnoreProperties(ignoreUnknown = true)} — but this mapper is configured
     * exactly like the manager's so a future nested type without the annotation cannot
     * skew the two reads: a skew (manager sees BINLOG_CDC, this parse degrades to POLLING)
     * would misfire the whole C2 switch sequence on an unchanged strategy. The manager
     * bean cannot be reused here because saveConfig needs the parse to behave identically
     * under unit-test mocks of the manager.
     */
    private static final ObjectMapper STRATEGY_JSON = JsonMapper.builderWithJackson2Defaults()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    public ProjectService(ProjectRepository projectRepository,
                          DatabaseConfigRepository databaseConfigRepository,
                          SyncProgressRepository progressRepository,
                          ChangeLogRepository changeLogRepository,
                          ChunkCheckpointRepository checkpointRepository,
                          DataSourceManager dataSourceManager,
                          MetadataReaderFactory readerFactory,
                          MetadataSnapshotService snapshotService,
                          SyncContextFactory contextFactory,
                          SyncScheduler scheduler,
                          SyncTaskRunner taskRunner,
                          SyncTaskStore taskStore,
                          SyncEngine syncEngine,
                          SyncLockService lockService,
                          AdminAuditService auditService,
                          CdcConsumerManager cdcManager,
                          SyncStateWriter stateWriter,
                          CdcPositionStore positionStore,
                          TaskMetricSampleRepository taskMetricSampleRepository,
                          AlertStateRepository alertStateRepository,
                          SyncProperties properties,
                          RedisProjectionPolicy redisPolicy) {
        this.projectRepository = projectRepository;
        this.databaseConfigRepository = databaseConfigRepository;
        this.progressRepository = progressRepository;
        this.changeLogRepository = changeLogRepository;
        this.checkpointRepository = checkpointRepository;
        this.dataSourceManager = dataSourceManager;
        this.readerFactory = readerFactory;
        this.snapshotService = snapshotService;
        this.contextFactory = contextFactory;
        this.scheduler = scheduler;
        this.taskRunner = taskRunner;
        this.taskStore = taskStore;
        this.syncEngine = syncEngine;
        this.lockService = lockService;
        this.auditService = auditService;
        this.cdcManager = cdcManager;
        this.stateWriter = stateWriter;
        this.positionStore = positionStore;
        this.taskMetricSampleRepository = taskMetricSampleRepository;
        this.alertStateRepository = alertStateRepository;
        this.properties = properties;
        this.redisPolicy = redisPolicy;
    }

    /** Kafka, like Redis, is CDC-only: the source must expose at least one log engine. */
    private static void requireKafkaCdcCapableSource(DatabaseConfig source) {
        if (source == null) {
            return;
        }
        boolean capable = CaptureStrategyParser
                .supportedFor(source.getType(), source.resolvedFamily()).stream()
                .anyMatch(CaptureStrategy::isLogCdc);
        if (!capable) {
            throw new IllegalArgumentException("error.project.kafka.sourceNoCdc");
        }
    }

    /**
     * Routes a saved config through the target-kind rules. Database targets simply drop a
     * stale projection contract; Redis targets are validated and forced by their own policy.
     */
    private void applyTargetPolicy(Project project, SyncConfig config, CaptureStrategy effective,
                                   DatabaseConfig resolvedSource) {
        SyncTargetKind kind = project.getTargetKindOrDefault();
        if (kind != SyncTargetKind.REDIS && kind != SyncTargetKind.KAFKA) {
            redisPolicy.clear(config);
            return;
        }
        DatabaseConfig source = resolvedSource;
        if (source == null && project.getSourceDbId() != null) {
            // A save that carries no strategy name (column rules, AI assist) still has to
            // answer "can this source produce CDC?" — the strategy gate above only ran
            // when a name was submitted.
            source = databaseConfigRepository.findById(project.getSourceDbId()).orElse(null);
        }
        if (kind == SyncTargetKind.KAFKA) {
            // A Kafka target has no polling semantics. Persist the source's log engine as
            // the default instead of leaving an unsaved recommendation in the page: the
            // project then starts without the first "configuration not saved" dialog.
            if (source != null && (effective == null || !effective.isLogCdc())) {
                CaptureStrategy log = firstLogStrategy(source);
                if (log == null) {
                    throw new IllegalArgumentException("error.project.kafka.sourceNoCdc");
                }
                config.setCaptureStrategy(log);
            }
            requireKafkaCdcCapableSource(source);
            redisPolicy.clear(config);
            return;
        }
        redisPolicy.requireTarget(project);
        redisPolicy.apply(project, config, effective, source);
    }

    private static CaptureStrategy firstLogStrategy(DatabaseConfig source) {
        if (source == null) {
            return null;
        }
        return CaptureStrategyParser.supportedFor(source.getType(), source.resolvedFamily())
                .stream().filter(CaptureStrategy::isLogCdc).findFirst().orElse(null);
    }

    public List<Project> findAll() {
        return projectRepository.findAll();
    }

    /** Projects sharing a source connection (same source database); used by CDC advisories. */
    public List<Project> findBySourceDbId(Long sourceDbId) {
        return projectRepository.findBySourceDbId(sourceDbId);
    }

    /** Enabled projects; used by target endpoint contention advisories. */
    public List<Project> findEnabled() {
        return projectRepository.findByEnabledTrue();
    }

    /** Id/name/owner only: page dropdowns must not haul every project's config LOB. */
    public List<ProjectRepository.IdNameOwner> findAllIdNameOwner() {
        return projectRepository.findAllIdNameOwner();
    }

    /** Enabled/owner scalars for the metrics poll; no config LOB. */
    public Optional<ProjectRepository.Access> findAccess(Long id) {
        return projectRepository.findAccessById(id);
    }

    /** List scalars for the Open API; paging/filtering happens on these, never on LOBs. */
    public List<ProjectRepository.ProjectView> findAllProjectViews() {
        return projectRepository.findAllProjectViews();
    }

    /**
     * One page of projects for the list view, ordered by id so pagination is stable.
     * Loading everything and slicing in memory meant the list page read the whole table
     * (and the database re-sorted it) on every render.
     */
    public List<Project> findPage(int offset, int size) {
        return findPage(offset, size, null);
    }

    /** Same page, optionally filtered by a case-insensitive name fragment. */
    public List<Project> findPage(int offset, int size, String query) {
        PageRequest page = PageRequest.of(offset / size, size, Sort.by("id"));
        if (query == null || query.isBlank()) {
            return projectRepository.findAll(page).getContent();
        }
        return projectRepository.findByNameContainingIgnoreCase(query.trim(), page);
    }

    public Optional<Project> findById(Long id) {
        return projectRepository.findById(id);
    }

    /** Loads the project and refuses it unless the caller may edit it. */
    public Project requireEditable(Long projectId, AccessGuard actor) {
        Project project = require(projectId);
        actor.requireEditable(project.getOwnerUsername());
        return project;
    }

    public long count() {
        return projectRepository.count();
    }

    public long count(String query) {
        return query == null || query.isBlank()
                ? projectRepository.count()
                : projectRepository.countByNameContainingIgnoreCase(query.trim());
    }

    /**
     * Runs {@code action} only after the surrounding transaction commits. Scheduling work
     * must wait for commit: a Quartz trigger that fired pre-commit could read stale or
     * absent rows, and a rolled-back save would leave a live schedule with no project.
     * Outside a transaction the action runs immediately.
     *
     * <p>{@code actionName} names the follow-up for logs: Spring's afterCommit dispatcher
     * would otherwise swallow a failure with only a framework line, leaving an
     * {@code enabled=true} row with no Quartz job and no way to diagnose it.
     */
    private void afterCommit(Long projectId, String actionName, Runnable action) {
        Runnable guarded = () -> {
            try {
                action.run();
            } catch (RuntimeException e) {
                log.error("Post-commit action '{}' failed for project {}; the transaction "
                        + "committed but its follow-up work may be missing",
                        actionName, projectId, e);
            }
        };
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    guarded.run();
                }
            });
        } else {
            guarded.run();
        }
    }

    /**
     * Re-schedules an enabled project if the current transaction rolls back. Used only by
     * {@link #delete}, which unschedules <em>before</em> taking the lock (so the purge runs
     * against a quiet project) and therefore needs a rollback path back to a live schedule.
     */
    private void restoreScheduleOnRollback(Long projectId) {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCompletion(int status) {
                // STATUS_UNKNOWN needs the same path: whether the delete actually committed
                // is undecided, but findById answers it — a missing row means nothing to
                // restore, a present one needs its schedule back.
                if (status != TransactionSynchronization.STATUS_ROLLED_BACK
                        && status != TransactionSynchronization.STATUS_UNKNOWN) {
                    return;
                }
                projectRepository.findById(projectId)
                        .filter(p -> Boolean.TRUE.equals(p.getEnabled()))
                        .ifPresent(p -> {
                            try {
                                // unschedule() already committed STOPPED in its own
                                // transaction; flip the status back with the schedule.
                                taskStore.markRunning(projectId);
                                scheduler.schedule(p);
                            } catch (RuntimeException e) {
                                log.error("Failed to restore the schedule for project {} after "
                                        + "transaction outcome {}", projectId, status, e);
                            }
                        });
            }
        });
    }

    /**
     * Creates and immediately starts a project in one transaction. The Open API exposes both
     * in a single call; without this, a refused start left a committed project behind while
     * the caller saw only an error and a retry hit a duplicate name.
     */
    @Transactional
    public Project createAndStart(Project project, AccessGuard actor) {
        Project saved = save(project, actor);
        start(saved.getId(), actor);
        return saved;
    }

    /** Creates or updates a project. Rescheduling follows the enabled flag automatically. */
    @Transactional
    public Project save(Project project, AccessGuard actor) {
        if (project.getName() == null || project.getName().isBlank()) {
            throw new IllegalArgumentException("error.project.name.required");
        }
        project.setName(project.getName().trim());
        if (project.getName().length() > NAME_MAX_LENGTH) {
            // Left to H2 this arrives as a raw 22001 DataIntegrityViolation → generic 500.
            throw new IllegalArgumentException("error.project.name.too.long");
        }
        if (project.getDescription() != null && project.getDescription().length() > DESCRIPTION_MAX_LENGTH) {
            throw new IllegalArgumentException("error.project.description.too.long");
        }
        projectRepository.findByName(project.getName()).ifPresent(existing -> {
            if (!existing.getId().equals(project.getId())) {
                throw new IllegalArgumentException("error.project.name.duplicate");
            }
        });
        boolean mqSource = project.getSourceKindOrDefault() != SyncSourceKind.JDBC;
        if (!mqSource && project.getSourceDbId() != null
                && project.getSourceDbId().equals(project.getTargetDbId())) {
            // Syncing a database onto itself would loop changes back onto the source.
            throw new IllegalArgumentException("error.project.same.database");
        }
        if (mqSource) {
            if (project.getSourceKafkaId() == null) {
                throw new IllegalArgumentException("error.project.kafkaSource.target.required");
            }
            if (kafkaTargetRepository == null) {
                throw new IllegalStateException("Kafka target repository is not wired");
            }
            com.qqmu.jync.model.KafkaTarget source = kafkaTargetRepository
                    .findById(project.getSourceKafkaId())
                    .orElseThrow(() -> new IllegalArgumentException(
                            "error.project.kafkaSource.target.required"));
            com.qqmu.jync.model.MqType expected = project.getSourceKindOrDefault()
                    == SyncSourceKind.KAFKA ? com.qqmu.jync.model.MqType.KAFKA
                    : com.qqmu.jync.model.MqType.ROCKETMQ;
            if (source.getMqTypeOrDefault() != expected) {
                throw new IllegalArgumentException("error.project.mqSource.typeMismatch");
            }
            Ownership.requireReferenceable(source.getOwnerUsername(), source.getName(), actor);
            // The source id lives in its own namespace; a stale database id from a form the
            // user switched away from must not survive into the row.
            project.setSourceDbId(null);
        } else {
            project.setSourceKafkaId(null);
            if (project.getSourceDbId() != null) {
                databaseConfigRepository.findById(project.getSourceDbId())
                        .ifPresent(db -> Ownership.requireReferenceable(
                                db.getOwnerUsername(), db.getName(), actor));
            }
        }
        if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
            if (project.getTargetRedisId() == null) {
                throw new IllegalArgumentException("error.project.redis.target.required");
            }
            // The id must name a saved target, and the source must be able to produce
            // change events: a cache projection is CDC-only, so a source with no log
            // capture (H2, ClickHouse, ...) can never feed one.
            RedisTarget redisTarget = redisPolicy.requireTarget(project);
            Ownership.requireReferenceable(
                    redisTarget.getOwnerUsername(), redisTarget.getName(), actor);
            if (!mqSource) {
                redisPolicy.requireCdcCapableSource(project.getSourceDbId() == null ? null
                        : databaseConfigRepository.findById(project.getSourceDbId()).orElse(null));
            }
            // A Redis target replaces the JDBC one. The target dropdown is hidden but still
            // submitted, so a JDBC→Redis switch carries the old id; left in the row it lets
            // target-only actions (preview, AI assist) read a database this project no longer
            // writes to. The other direction clears its stale id the same way.
            project.setTargetDbId(null);
            project.setTargetKafkaId(null);
        } else if (project.getTargetKindOrDefault() == SyncTargetKind.KAFKA) {
            if (mqSource) {
                // MQ -> MQ would build a replay loop with no database/cache in between.
                throw new IllegalArgumentException("error.project.kafkaSource.targetLoop");
            }
            if (project.getTargetKafkaId() == null) {
                throw new IllegalArgumentException("error.project.kafka.target.required");
            }
            if (kafkaTargetRepository == null) {
                throw new IllegalStateException("Kafka target repository is not wired");
            }
            com.qqmu.jync.model.KafkaTarget kafkaTarget = kafkaTargetRepository
                    .findById(project.getTargetKafkaId())
                    .orElseThrow(() -> new IllegalArgumentException(
                            "error.project.kafka.target.required"));
            Ownership.requireReferenceable(
                    kafkaTarget.getOwnerUsername(), kafkaTarget.getName(), actor);
            requireKafkaCdcCapableSource(project.getSourceDbId() == null ? null
                    : databaseConfigRepository.findById(project.getSourceDbId()).orElse(null));
            project.setTargetDbId(null);
            project.setTargetRedisId(null);
        } else {
            // A JDBC project has no event target. A stale id from the form (or a switch back
            // to JDBC) must not survive into the row: the target dropdown on the next edit
            // would otherwise disagree with the actual target kind.
            project.setTargetRedisId(null);
            project.setTargetKafkaId(null);
            if (project.getTargetDbId() != null) {
                databaseConfigRepository.findById(project.getTargetDbId())
                        .ifPresent(db -> Ownership.requireReferenceable(
                                db.getOwnerUsername(), db.getName(), actor));
            }
        }

        boolean isNew = project.getId() == null;
        boolean endpointsChanged = false;
        boolean targetKindChanged = false;
        boolean targetChanged = false;
        // Read off the stored row before the merge below overwrites it: these describe the
        // OLD source, and the old source is where a PG logical slot may be left behind.
        boolean sourceChanged = false;
        Long previousSourceDbId = null;
        CaptureStrategy previousStrategy = null;
        if (isNew) {
            // The create form carries no start switch: projects always start life stopped and
            // are later enabled through the explicit start action. A bound enabled=true from
            // a crafted POST must not survive into the row (it would schedule immediately).
            project.setEnabled(false);
            project.setOwnerUsername(actor.username());
        }
        if (!isNew) {
            // enabled, syncConfig and createdAt are not the form's to set: a stale tab
            // submitting this form must neither stop a running project nor null out columns
            // the form never contained. Start/stop go through their own methods below.
            Project existing = require(project.getId());
            actor.requireEditable(existing.getOwnerUsername());
            // Ownership is never the form's to set: a crafted POST must not move the project
            // to another account, and an edit must not blank it either.
            project.setOwnerUsername(existing.getOwnerUsername());
            if (sameContent(project, existing)) {
                // A save with nothing to change must not write: a merge would bump
                // updated_at (the form never carries it), append a PROJECT_SAVE audit row
                // that claims an edit nobody made, and re-create the Quartz trigger —
                // nudging the polling cadence. Report success by returning the stored row.
                return existing;
            }
            sourceChanged = !Objects.equals(project.getSourceDbId(), existing.getSourceDbId())
                    || existing.getSourceKindOrDefault() != project.getSourceKindOrDefault()
                    || !Objects.equals(project.getSourceKafkaId(), existing.getSourceKafkaId());
            targetKindChanged = existing.getTargetKindOrDefault() != project.getTargetKindOrDefault();
            targetChanged = targetKindChanged
                    || !Objects.equals(project.getTargetDbId(), existing.getTargetDbId())
                    || !Objects.equals(project.getTargetRedisId(), existing.getTargetRedisId())
                    || !Objects.equals(project.getTargetKafkaId(), existing.getTargetKafkaId());
            previousSourceDbId = existing.getSourceDbId();
            previousStrategy = CaptureStrategyParser.parse(existing.getSyncConfig());
            endpointsChanged = sourceChanged || targetChanged;
            if (endpointsChanged && isRunning(existing)) {
                // The running cycle (or live CDC consumer) holds the old endpoints; switching
                // them mid-flight would read one database and write another within a single
                // run. Stop the project first — unless it already is, in which case the
                // blocker is the wrapping-up round and telling the user to stop again is
                // advice they cannot act on.
                throw new IllegalStateException(stoppedButRunningKey(existing,
                        "error.project.edit.running"));
            }
            project.setEnabled(existing.getEnabled());
            project.setSyncConfig(existing.getSyncConfig());
            project.setCreatedAt(existing.getCreatedAt());
            if (mqSource && existing.getSourceKindOrDefault() == SyncSourceKind.JDBC) {
                // A database project carries an object selection the Kafka source page does
                // not render. Left in place it would silently drop events for every table
                // outside that old selection. A source-kind switch resets the stream anyway.
                SyncConfig switched = parseConfigLenient(project.getSyncConfig());
                if (switched != null) {
                    switched.setTables(new java.util.LinkedHashSet<>());
                    switched.setViews(new java.util.LinkedHashSet<>());
                    switched.setProcedures(new java.util.LinkedHashSet<>());
                    switched.setObjectSelectionExplicit(false);
                    project.setSyncConfig(contextFactory.serializeConfig(switched));
                }
            }
        }
        if (!mqSource && isNew && project.getTargetKindOrDefault() == SyncTargetKind.KAFKA
                && (project.getSyncConfig() == null || project.getSyncConfig().isBlank())
                && project.getSourceDbId() != null) {
            DatabaseConfig source = databaseConfigRepository
                    .findById(project.getSourceDbId()).orElse(null);
            CaptureStrategy log = firstLogStrategy(source);
            if (log == null) {
                throw new IllegalArgumentException("error.project.kafka.sourceNoCdc");
            }
            SyncConfig seed = new SyncConfig();
            seed.setCaptureStrategy(log);
            project.setSyncConfig(contextFactory.serializeConfig(seed));
        }
        Project saved = projectRepository.save(project);
        taskStore.ensureTask(saved);
        if (endpointsChanged) {
            // Cursors, chunk checkpoints, structure snapshots and the CDC position all
            // describe the OLD source/target pair. Carried into the new pair they make the
            // next run start from another database's watermark, silently skipping rows (and
            // a new target would never get its history). Clear them so the next start is a
            // full reload — the same state resetProgress() performs, just implied by the
            // endpoint change instead of requested explicitly.
            syncEngine.resetProject(saved.getId());
            checkpointRepository.deleteByProjectId(saved.getId());
            if (kafkaSourceOffsets != null && sourceChanged) {
                kafkaSourceOffsets.deleteByProjectId(saved.getId());
            }
            String recordedPgSlot = previousStrategy == CaptureStrategy.PG_LOGICAL_CDC
                    ? recordedPgSlotName(saved.getId()) : null;
            String recordedPgPublication = previousStrategy == CaptureStrategy.PG_LOGICAL_CDC
                    ? recordedPgPublicationName(saved.getId()) : null;
            if (targetKindChanged && !sourceChanged) {
                // A kind switch replaces the destination, so the anchor and the layouts are
                // stale — but the row also carries the contract of the keys this project
                // wrote into Redis, and the switch did not touch those. Deleting the row is
                // how a Redis -> JDBC -> Redis round trip forgot their type, letting a
                // value-format change reach the baseline and answer WRONGTYPE. Reset the
                // anchor, keep the contract; the next baseline replaces it when it completes.
                positionStore.resetAnchorKeepingProjectionSignature(saved.getId());
            } else {
                // A source change invalidates the contract as well: the cached keys were
                // built from a source this project no longer reads.
                positionStore.delete(saved.getId());
            }
            log.info("Project '{}' endpoints changed; sync state cleared for a full reload",
                    saved.getName());
            // A PG logical slot lives ON the source, not in our metadata database: clearing
            // the position locally leaves it on the OLD server, where it keeps every WAL
            // segment after its restart point forever. Only a source change orphans it — a
            // target-only change keeps the source, and the slot is reused by the next
            // baseline (which is what keeps the re-baseline gap-free).
            if (sourceChanged && previousStrategy == CaptureStrategy.PG_LOGICAL_CDC) {
                releasePgSlot(saved.getId(), previousSourceDbId, "moved to another source",
                        recordedPgSlot, recordedPgPublication);
            }
            // YStream 服务同为源库上的持久对象:新源会建新服务,旧服务没人再来停。
            if (sourceChanged && previousStrategy == CaptureStrategy.YSTREAM_CDC) {
                releaseYStream(saved.getId(), previousSourceDbId, "moved to another source");
            }
        }
        // Inside the same transaction: the audit row commits with the change it describes
        // and rolls back with it, so the trail never claims a save that did not happen.
        auditService.record(AuditAction.PROJECT_SAVE,
                AuditDetail.of("audit.detail.projectSave",
                        isNew ? "@created" : "@updated", saved.getName()));

        if (mqSource && targetChanged) {
            // The Kafka group is the real resume point; without resetting it the new target
            // starts at the old target's position and never receives the earlier events.
            afterCommit(saved.getId(), "kafka-source-target-reset", () -> {
                try {
                    if (saved.getSourceKindOrDefault() == SyncSourceKind.ROCKETMQ
                            && rocketMqSourceManager != null) {
                        rocketMqSourceManager.resetConsumerGroup(saved);
                        // RocketMQ keeps consumer offsets on the broker and offers no safe
                        // online reset here; make the manual-reset requirement visible on
                        // the task instead of only logging it. A later Start overwrites this
                        // status once the consumer is running.
                        if (taskStore != null) {
                            taskStore.recordCdcFailure(saved.getId(),
                                    "error.project.mqSource.groupResetPending");
                        }
                    } else if (saved.getSourceKindOrDefault() == SyncSourceKind.KAFKA
                            && kafkaSourceManager != null) {
                        kafkaSourceManager.resetConsumerGroup(saved);
                    } else if (kafkaSourceOffsets != null) {
                        kafkaSourceOffsets.deleteByProjectId(saved.getId());
                    }
                    SyncTask current = taskStore.find(saved.getId()).orElse(null);
                    String last = current == null ? null : current.getLastSyncResult();
                    if (last != null && last.startsWith(
                            com.qqmu.jync.service.kafka.KafkaSourceManager.GROUP_RESET_PENDING)
                            && !Boolean.TRUE.equals(saved.getEnabled())) {
                        taskStore.markStoppedClearingResult(saved.getId());
                    }
                } catch (RuntimeException e) {
                    log.warn("Could not reset the MQ consumer group of project {} after"
                            + " its target changed; reset the group offsets manually before"
                            + " the next start: {}", saved.getId(), e.getMessage());
                    if (saved.getSourceKindOrDefault() == SyncSourceKind.KAFKA
                            && taskStore != null) {
                        String detail = e.getMessage() == null ? e.toString() : e.getMessage();
                        taskStore.recordCdcFailure(saved.getId(),
                                com.qqmu.jync.service.kafka.KafkaSourceManager.GROUP_RESET_PENDING
                                        + ": " + detail);
                    }
                }
            });
        }
        // Keep the schedule consistent with the flag on every save, not just on start/stop.
        afterCommit(saved.getId(), "reschedule", () -> scheduler.reschedule(saved));
        log.info("{} project '{}'", isNew ? "Created" : "Updated", saved.getName());
        return saved;
    }

    /** Persists just the sync settings for a project, leaving the capture strategy as-is. */
    @Transactional
    public Project saveConfig(Long projectId, SyncConfig config, AccessGuard actor) {
        return saveConfig(projectId, config, null, actor);
    }

    /**
     * Sets or clears the explicit cursor column of one table and re-baselines that table.
     *
     * <p>A stored cursor belongs to the column that produced it: feeding its value to a
     * different column compares two unrelated value domains, so rows whose value in the new
     * column sits below the old watermark would never be delivered — most commonly when the
     * project was stopped for a while and the undelivered updates move to a different column.
     * Any change to the setting therefore clears that table's cursor and lets the next cycle
     * reload it, the same state {@link #resetProgress} produces for every table.
     *
     * <p>Refused while a cycle is running or still holds its lease: the in-flight cycle read
     * the old setting at its start, and a change mid-run would mix the two columns across
     * cycle boundaries.
     *
     * @param cursorColumn the column name, or blank to fall back to auto-detection
     * @throws IllegalArgumentException when the project does not exist
     * @throws IllegalStateException    when a cycle is running or its lease is still held
     */
    @Transactional
    public void saveCursorColumn(Long projectId, String tableName, String cursorColumn,
                                 AccessGuard actor) {
        Project project = require(projectId);
        actor.requireEditable(project.getOwnerUsername());
        if (isRunning(project)) {
            throw new IllegalStateException(stoppedButRunningKey(project,
                    "error.project.stop.before.config"));
        }
        SyncConfig config = loadConfig(project);
        String value = cursorColumn == null || cursorColumn.isBlank() ? null : cursorColumn.trim();
        if (Objects.equals(config.cursorColumnFor(tableName), value)) {
            // Same setting: no write, and no needless full reload of the table.
            return;
        }
        // cursorColumnFor matches case-insensitively, so a differently-cased key must be
        // replaced rather than joined by a second entry, which would make the lookup ambiguous.
        config.getCursorColumns().keySet().removeIf(key -> key.equalsIgnoreCase(tableName));
        if (value != null) {
            config.getCursorColumns().put(tableName, value);
        }
        saveConfig(projectId, config, actor);
        stateWriter.clearCursor(projectId, tableName);
    }

    /**
     * Saves the project-level ordered cursor-column preference used by the polling path.
     *
     * <p>Unlike {@link #saveCursorColumn} this deliberately does not inspect source tables or
     * clear progress: the resolver decides per table at sync time whether the preferred
     * column exists and is usable. A table whose effective cursor column changes is
     * re-baselined lazily by the engine, so a 700-table project does not pay 700 metadata
     * queries just to save one setting. Log-CDC projects do not use cursor columns at all and
     * are refused rather than storing a setting that can never take effect.
     */
    @Transactional
    public void saveCursorPriority(Long projectId, List<String> cursorColumnPriority,
                                   AccessGuard actor) {
        Project project = require(projectId);
        actor.requireEditable(project.getOwnerUsername());
        if (isRunning(project)) {
            throw new IllegalStateException(stoppedButRunningKey(project,
                    "error.project.stop.before.config"));
        }
        SyncConfig config = loadConfig(project);
        if (config.getCaptureStrategyOrDefault().isLogCdc()
                || config.getCaptureStrategyOrDefault() == CaptureStrategy.FULL_COMPARE
                || project.getTargetKindOrDefault().isEventTarget()) {
            throw new IllegalStateException("error.project.cursor.priority.cdc");
        }
        List<String> normalized = ProjectTuning.normalizePriority(cursorColumnPriority);
        if (ProjectTuning.samePriority(config.getCursorColumnPriority(), normalized)) {
            return;
        }
        config.setCursorColumnPriority(normalized);
        saveConfig(projectId, config, actor);
    }

    /**
     * Batch cursor-column overrides plus the optional project-level priority list, saved in
     * one transaction. Reuses {@link #saveConfig} and clears the per-table cursor for every
     * table whose effective column changed, exactly like the single-table page action.
     *
     * @param columns table name to cursor column; blank means "back to auto-detection"
     * @param priority ordered preference list, or null to leave it unchanged
     */
    @Transactional
    public void saveCursorSettings(Long projectId, Map<String, String> columns,
                                   List<String> priority, AccessGuard actor) {
        Project project = require(projectId);
        actor.requireEditable(project.getOwnerUsername());
        if (isRunning(project)) {
            throw new IllegalStateException(stoppedButRunningKey(project,
                    "error.project.stop.before.config"));
        }
        SyncConfig config = loadConfig(project);
        ProjectTuning.requireCursorApplicable(config, project.getTargetKindOrDefault());
        Map<String, String> normalizedColumns = ProjectTuning.normalizeColumns(config, columns);
        List<String> normalizedPriority = priority == null
                ? null : ProjectTuning.normalizePriority(priority);
        if (normalizedColumns.isEmpty() && priority == null) {
            throw new IllegalArgumentException("error.project.cursor.empty");
        }

        // Legacy configs have no local table list; the progress row is then the only place
        // that knows the stored spelling, and clearCursor matches it exactly.
        Map<String, String> progressNames = new LinkedHashMap<>();
        for (SyncProgress progress : progressRepository.findByProjectId(projectId)) {
            if (progress.getObjectName() != null) {
                progressNames.put(progress.getObjectName().toUpperCase(Locale.ROOT),
                        progress.getObjectName());
            }
        }
        Set<String> clearedTables = new LinkedHashSet<>();
        for (Map.Entry<String, String> entry : normalizedColumns.entrySet()) {
            String table = entry.getKey();
            String canonical = ProjectTuning.canonicalTable(config, table);
            if (canonical == null) {
                canonical = progressNames.get(table.toUpperCase(Locale.ROOT));
            }
            if (canonical != null) {
                table = canonical;
            }
            String next = entry.getValue().isBlank() ? null : entry.getValue();
            String canonicalTable = table;
            String old = config.cursorColumnFor(canonicalTable);
            String previous = old == null || old.isBlank() ? null : old.trim();
            if (Objects.equals(previous, next)) {
                continue;
            }
            // cursorColumnFor matches case-insensitively: replacing the key avoids two
            // entries that would make the override ambiguous.
            config.getCursorColumns().keySet()
                    .removeIf(key -> key.equalsIgnoreCase(canonicalTable));
            if (next != null) {
                config.getCursorColumns().put(canonicalTable, next);
            }
            clearedTables.add(canonicalTable);
        }
        boolean priorityChanged = priority != null
                && !ProjectTuning.samePriority(config.getCursorColumnPriority(),
                        normalizedPriority);
        if (priorityChanged) {
            config.setCursorColumnPriority(normalizedPriority);
        }
        if (clearedTables.isEmpty() && !priorityChanged) {
            return;
        }
        // Clear the per-table watermark BEFORE the config write: a clear is REQUIRES_NEW and
        // commits on its own, so the reverse order could persist the new column while a crash
        // leaves the old watermark behind — the next cycle would then skip rows. Clearing first
        // can at worst trigger an extra full load if the save fails, which is harmless.
        for (String table : clearedTables) {
            stateWriter.clearCursor(projectId, table);
        }
        saveConfig(projectId, config, actor);
    }

    /**
     * Sets or clears the project's cron expression. A blank value returns to interval
     * scheduling; the scheduler rebuild that follows the save applies it to the next fire.
     */
    @Transactional
    public void updateSchedule(Long projectId, String cronExpression, AccessGuard actor) {
        Project project = require(projectId);
        actor.requireEditable(project.getOwnerUsername());
        if (project.getSourceKindOrDefault() != SyncSourceKind.JDBC) {
            throw new IllegalStateException("error.project.kafkaSource.continuous");
        }
        if (isRunning(project)) {
            throw new IllegalStateException(stoppedButRunningKey(project,
                    "error.project.stop.before.config"));
        }
        SyncConfig config = loadConfig(project);
        ProjectTuning.requireScheduleApplicable(config, project.getTargetKindOrDefault());
        String cron = ProjectTuning.normalizeCron(cronExpression);
        String previous = config.getCronExpression() == null
                || config.getCronExpression().isBlank()
                ? null : config.getCronExpression().trim();
        if (Objects.equals(previous, cron)) {
            return;
        }
        config.setCronExpression(cron);
        saveConfig(projectId, config, actor);
    }

    /**
     * Saves the project and applies its fan-out target list in one transaction. The
     * separate calls the controller used to make meant a refused fan-out configuration
     * (a source with no log engine, a running project whose targets changed) committed the
     * project edit anyway — for a create that left an orphan the user never saw saved.
     */
    @Transactional
    public Project saveWithFanout(Project project, java.util.List<Long> extraTargets,
                                  AccessGuard actor) {
        return saveWithFanout(project, extraTargets, null, null, actor);
    }

    @Transactional
    public Project saveWithFanout(Project project, java.util.List<Long> extraTargets,
                                  String transport, Long redisTargetId, AccessGuard actor) {
        return saveWithFanout(project, extraTargets, java.util.List.of(), transport,
                redisTargetId, actor);
    }

    @Transactional
    public Project saveWithFanout(Project project, java.util.List<Long> extraTargets,
                                  java.util.List<Long> kafkaTargets, String transport,
                                  Long redisTargetId, AccessGuard actor) {
        requireFanoutTargetsEditable(extraTargets, kafkaTargets, actor);
        Project saved = save(project, actor);
        configureFanout(saved.getId(), extraTargets, kafkaTargets, transport, redisTargetId);
        return saved;
    }

    /** Service-side backstop for the controller check; direct callers must not bypass it. */
    private void requireFanoutTargetsEditable(java.util.List<Long> extraTargets,
                                              java.util.List<Long> kafkaTargets,
                                              AccessGuard actor) {
        if (actor == null) {
            return;
        }
        if (extraTargets != null) {
            for (Long targetId : extraTargets) {
                if (targetId == null) {
                    continue;
                }
                DatabaseConfig target = databaseConfigRepository.findById(targetId).orElse(null);
                if (target != null && !actor.canEdit(target.getOwnerUsername())) {
                    throw new IllegalArgumentException("error.project.fanout.invalid");
                }
            }
        }
        if (kafkaTargets != null && kafkaTargetRepository != null) {
            for (Long kafkaId : kafkaTargets) {
                if (kafkaId == null) {
                    continue;
                }
                com.qqmu.jync.model.KafkaTarget target = kafkaTargetRepository.findById(kafkaId)
                        .orElse(null);
                if (target != null && !actor.canEdit(target.getOwnerUsername())) {
                    throw new IllegalArgumentException("error.project.fanout.invalid");
                }
            }
        }
    }

    @Transactional
    public Project saveCloneWithFanout(Project clone, Long sourceProjectId,
                                       java.util.List<Long> extraTargets, AccessGuard actor) {
        return saveCloneWithFanout(clone, sourceProjectId, extraTargets, null, null, actor);
    }

    @Transactional
    public Project saveCloneWithFanout(Project clone, Long sourceProjectId,
                                       java.util.List<Long> extraTargets, String transport,
                                       Long redisTargetId, AccessGuard actor) {
        return saveCloneWithFanout(clone, sourceProjectId, extraTargets,
                java.util.List.of(), transport, redisTargetId, actor);
    }

    @Transactional
    public Project saveCloneWithFanout(Project clone, Long sourceProjectId,
                                       java.util.List<Long> extraTargets,
                                       java.util.List<Long> kafkaTargets, String transport,
                                       Long redisTargetId, AccessGuard actor) {
        requireFanoutTargetsEditable(extraTargets, kafkaTargets, actor);
        Project saved = saveAsClone(clone, sourceProjectId, actor);
        configureFanout(saved.getId(), extraTargets, kafkaTargets, transport, redisTargetId);
        return saved;
    }

    /**
     * Creates a new project carrying the stored sync settings of {@code sourceProjectId}.
     *
     * <p>One save in one transaction: the row and its settings commit together, so a failure
     * cannot leave an empty project behind. The JSON is copied verbatim rather than
     * re-serialized from a parsed config, so fields this version does not know survive —
     * except {@code truncateBeforeInitialLoad}, which is forced off (see
     * {@link #cloneSettings(Project)}). Runtime state is not touched: a new project has none,
     * and the source's cursors describe a different target.
     */
    @Transactional
    public Project saveAsClone(Project clone, Long sourceProjectId, AccessGuard actor) {
        Project source = require(sourceProjectId);
        clone.setSyncConfig(cloneSettings(source));
        log.info("Project '{}' cloned sync settings from project '{}'",
                clone.getName(), source.getName());
        return claimRedisKeyNamespace(save(clone, actor));
    }

    /**
     * Applies the create/edit form's extra targets. A non-empty list implies the binlog
     * capture the fan-out runner needs; clearing it leaves the current strategy alone.
     */
    @Transactional
    public Project configureFanout(Long projectId, java.util.List<Long> extraTargets) {
        return configureFanout(projectId, extraTargets, null, null);
    }

    /**
     * Applies the create/edit form: extra targets plus the event transport chosen there.
     * The transport is only meaningful with at least one extra target; a Redis transport
     * must name a configured single-node Redis target.
     */
    @Transactional
    public Project configureFanout(Long projectId, java.util.List<Long> extraTargets,
                                   String transport, Long redisTargetId) {
        return configureFanout(projectId, extraTargets, java.util.List.of(), transport,
                redisTargetId);
    }

    @Transactional
    public Project configureFanout(Long projectId, java.util.List<Long> extraTargets,
                                   java.util.List<Long> kafkaTargets, String transport,
                                   Long redisTargetId) {
        Project project = require(projectId);
        if (project.getSourceKindOrDefault() != SyncSourceKind.JDBC
                && (extraTargets != null && !extraTargets.isEmpty()
                    || kafkaTargets != null && !kafkaTargets.isEmpty())) {
            // Fan-out is fed by one log-CDC source transaction; an MQ source has none.
            throw new IllegalArgumentException("error.project.fanout.requires.binlog");
        }
        SyncConfig config = loadConfig(project);
        java.util.List<Long> old = config.getFanoutTargetDbIds() == null
                ? java.util.List.of() : config.getFanoutTargetDbIds();
        java.util.List<Long> clean = extraTargets == null
                ? new java.util.ArrayList<>() : new java.util.ArrayList<>(extraTargets);
        java.util.List<Long> oldKafka = config.getFanoutKafkaTargetIds() == null
                ? java.util.List.of() : config.getFanoutKafkaTargetIds();
        java.util.List<Long> cleanKafka = kafkaTargets == null
                ? new java.util.ArrayList<>() : new java.util.ArrayList<>(kafkaTargets);
        // The fan-out keys used by the stores/spools: database ids stay positive, Kafka
        // targets use the negated id (see FanoutBaselineService.Target).
        java.util.List<Long> oldKeys = fanoutKeys(old, oldKafka);
        java.util.List<Long> newKeys = fanoutKeys(clean, cleanKafka);
        if (!cleanKafka.isEmpty() && kafkaTargetRepository != null) {
            for (Long kafkaId : cleanKafka) {
                com.qqmu.jync.model.KafkaTarget target = kafkaTargetRepository
                        .findById(kafkaId).orElse(null);
                if (target == null) {
                    throw new IllegalArgumentException("error.project.fanout.invalid");
                }
            }
        }
        boolean targetsChanged = !new java.util.HashSet<>(oldKeys)
                .equals(new java.util.HashSet<>(newKeys));
        boolean fanout = !clean.isEmpty() || !cleanKafka.isEmpty();
        String existingTransport = config.getFanoutTransport() == null
                || config.getFanoutTransport().isBlank()
                        ? "SPOOL"
                        : config.getFanoutTransport().trim().toUpperCase(java.util.Locale.ROOT);
        Long existingRedisTarget = "REDIS".equals(existingTransport)
                ? config.getFanoutRedisTargetId() : null;
        String cleanTransport = null;
        Long cleanRedisTarget = null;
        if (fanout) {
            if (transport == null || transport.isBlank()) {
                // No value means "keep what the project already uses"; a freshly created
                // project has nothing stored and therefore defaults to the local spool.
                cleanTransport = existingTransport;
                cleanRedisTarget = existingRedisTarget;
            } else {
                cleanTransport = transport.trim().toUpperCase(java.util.Locale.ROOT);
                if (!"SPOOL".equals(cleanTransport) && !"REDIS".equals(cleanTransport)) {
                    throw new IllegalStateException("error.project.fanout.transport.invalid");
                }
                if ("REDIS".equals(cleanTransport)) {
                    cleanRedisTarget = redisTargetId;
                    com.qqmu.jync.model.RedisTarget redis =
                            redisTargetId == null || redisTargets == null
                                    ? null : redisTargets.find(redisTargetId).orElse(null);
                    if (redis == null) {
                        throw new IllegalStateException(
                                "error.project.fanout.redisTarget.invalid");
                    }
                    if (redis.isClusterMode()) {
                        throw new IllegalStateException(
                                "error.project.fanout.redisTarget.cluster");
                    }
                }
            }
        }
        boolean transportChanged = fanout
                && (!java.util.Objects.equals(existingTransport, cleanTransport)
                || !java.util.Objects.equals(existingRedisTarget, cleanRedisTarget));
        boolean changed = targetsChanged;
        if ((changed || transportChanged) && isRunning(project)) {
            // Adding targets, removing one, or turning fan-out off all move where
            // undelivered events live; editing the topology under a live stream would
            // split the targets' positions from the capture anchor.
            throw new IllegalStateException("error.project.stop.before.config");
        }
        if (fanout) {
            if (project.getTargetKindOrDefault() != SyncTargetKind.JDBC) {
                // A cache target has no fan-out runner; accept it here and start would
                // refuse later, leaving a task that can never run.
                throw new IllegalStateException("error.project.fanout.requires.binlog");
            }
            if (!config.getCaptureStrategyOrDefault().isLogCdc()) {
                // Picking extra targets on a polling project turns on the log-based strategy
                // its source actually supports; fan-out has no polling runner. A source with
                // no log engine has no fan-out path at all, and starting it would fail later.
                CaptureStrategy preferred = preferredLogStrategy(project);
                if (preferred == null) {
                    throw new IllegalStateException("error.project.fanout.requires.binlog");
                }
                config.setCaptureStrategy(preferred);
            }
            java.util.Set<Long> kafkaSeen = new java.util.HashSet<>();
            for (Long kafkaId : cleanKafka) {
                if (kafkaId == null || !kafkaSeen.add(kafkaId)
                        || kafkaTargetRepository == null
                        || kafkaTargetRepository.findById(kafkaId).isEmpty()) {
                    throw new IllegalStateException("error.project.fanout.invalid");
                }
            }
        }
        if (changed || transportChanged) {
            // Adding a target has no baseline yet; shrinking (including down to zero)
            // leaves the shared anchor past events the remaining targets may never have
            // applied. Either way the next start re-baselines instead of skipping a window.
            positionStore.delete(projectId);
        }
        config.setFanoutTargetDbIds(clean);
        config.setFanoutKafkaTargetIds(cleanKafka);
        if (fanout) {
            config.setFanoutTransport(cleanTransport);
            config.setFanoutRedisTargetId(cleanRedisTarget);
        }
        project.setSyncConfig(contextFactory.serializeConfig(config));
        Project saved = projectRepository.save(project);
        cleanupRemovedFanoutTargets(projectId, oldKeys, newKeys);
        cleanupRedisAfterFanoutChange(projectId, existingTransport, existingRedisTarget,
                cleanTransport, cleanRedisTarget, oldKeys, newKeys);
        return saved;
    }

    /**
     * A removed target's position, progress and local spool files describe a topology that no
     * longer exists. Re-adding the same connection would otherwise resume from its old spool
     * offset, replay stale events before the fresh baseline rows, and keep showing rows that
     * the current target set never produced. The rows are deleted in the same transaction as
     * the configuration; spool cleanup stays best-effort so a file-system error cannot undo a
     * saved configuration.
     */
    /** Store/spool key space: database ids as-is, Kafka targets negated (never colliding). */
    private static java.util.List<Long> fanoutKeys(java.util.List<Long> dbIds,
                                                   java.util.List<Long> kafkaIds) {
        java.util.LinkedHashSet<Long> keys = new java.util.LinkedHashSet<>();
        if (dbIds != null) {
            for (Long id : dbIds) {
                if (id != null) {
                    keys.add(id);
                }
            }
        }
        if (kafkaIds != null) {
            for (Long id : kafkaIds) {
                if (id != null) {
                    keys.add(-id);
                }
            }
        }
        return new java.util.ArrayList<>(keys);
    }

    private void cleanupRemovedFanoutTargets(Long projectId, java.util.List<Long> oldTargets,
                                             java.util.List<Long> newTargets) {
        java.util.Set<Long> removed = new java.util.LinkedHashSet<>(oldTargets);
        removed.removeAll(newTargets);
        if (removed.isEmpty()) {
            return;
        }
        java.nio.file.Path dir = java.nio.file.Path.of("data", "fanout",
                String.valueOf(projectId));
        for (Long targetId : removed) {
            if (fanoutPositions != null) {
                fanoutPositions.deleteByProjectIdAndTargetDbId(projectId, targetId);
            }
            if (fanoutProgress != null) {
                fanoutProgress.deleteByProjectIdAndTargetDbId(projectId, targetId);
            }
            for (String suffix : List.of(".log", ".offset", ".failed")) {
                try {
                    java.nio.file.Files.deleteIfExists(dir.resolve(targetId + suffix));
                } catch (java.io.IOException e) {
                    log.warn("Could not remove the fan-out spool file {}{} of project {}: {}",
                            targetId, suffix, projectId, e.toString());
                }
            }
        }
    }

    /**
     * Removes the Redis-side state a configuration change orphaned: the whole stream when
     * the project leaves Redis Stream (or switches relay), or the consumer groups of targets
     * that were removed. Best-effort — a Redis outage must not fail the saved config.
     */
    private void cleanupRedisAfterFanoutChange(Long projectId, String oldTransport,
                                               Long oldRedisTarget, String newTransport,
                                               Long newRedisTarget,
                                               java.util.List<Long> oldTargets,
                                               java.util.List<Long> newTargets) {
        if (fanoutStreamCleanup == null || !"REDIS".equals(oldTransport)) {
            return;
        }
        boolean relayChanged = !java.util.Objects.equals(oldRedisTarget, newRedisTarget);
        if (!"REDIS".equals(newTransport) || newTargets.isEmpty() || relayChanged) {
            fanoutStreamCleanup.deleteStream(projectId, "REDIS", oldRedisTarget);
            return;
        }
        java.util.Set<Long> removed = new java.util.LinkedHashSet<>(oldTargets);
        removed.removeAll(newTargets);
        if (!removed.isEmpty()) {
            fanoutStreamCleanup.deleteGroups(projectId, "REDIS", oldRedisTarget, removed);
        }
    }

    /**
     * The first log-based strategy the project's source supports, used when enabling fan-out
     * on a polling project. Null when the source has no log engine (MongoDB / analytical
     * engines) or its connection cannot be resolved — the caller refuses fan-out instead of
     * persisting a strategy that can only fail on start.
     */
    private CaptureStrategy preferredLogStrategy(Project project) {
        DatabaseConfig source = project.getSourceDbId() == null ? null
                : databaseConfigRepository.findById(project.getSourceDbId()).orElse(null);
        if (source == null) {
            return null;
        }
        for (CaptureStrategy strategy : CaptureStrategyParser.supportedFor(
                source.getType(), source.resolvedFamily())) {
            if (strategy.isLogCdc()) {
                return strategy;
            }
        }
        return null;
    }

    /**
     * A clone must not inherit the source's Redis key prefix.
     *
     * <p>The prefix is a namespace: two projects projecting into one Redis target must not share
     * one, or each project's writes silently overwrite the other's keys — the very collision
     * {@code RedisProjectionPolicy} refuses on the settings save. The copy is assigned the
     * default {@code jync:<id>:} for its own id, and everything else in the copied JSON stays
     * untouched, fields this version does not know included.
     *
     * <p>The decision follows the <em>copied settings</em>, not the clone's current target kind:
     * the clone form lets the user pick any target, so a Redis project cloned into a JDBC one
     * still carries the source's projection node. Leaving that prefix in place means switching
     * the clone back to Redis later starts it in the source's namespace — bypassing the save
     * path that would have refused the collision. A database project cloned into a Redis target
     * has no projection to re-key, so it gets one with just the default prefix and stays
     * startable before its settings page is visited.
     *
     * <p>The id only exists after the insert, which is why this runs as a second write inside
     * the clone's transaction.
     */
    private Project claimRedisKeyNamespace(Project saved) {
        String json = saved.getSyncConfig();
        if (json == null || json.isBlank()) {
            return saved;
        }
        try {
            JsonNode node = STRATEGY_JSON.readTree(json);
            if (!(node instanceof ObjectNode object)) {
                return saved;
            }
            ObjectNode projection = object.path("redisProjection").isObject()
                    ? (ObjectNode) object.get("redisProjection")
                    : null;
            if (projection == null) {
                // Nothing was copied to re-key. Only a Redis-targeted clone needs a node; a
                // database clone must not gain a projection its source never had.
                if (saved.getTargetKindOrDefault() != SyncTargetKind.REDIS) {
                    return saved;
                }
                projection = object.putObject("redisProjection");
            }
            projection.put("keyPrefix", RedisProjectionConfig.defaultKeyPrefix(saved.getId()));
            saved.setSyncConfig(STRATEGY_JSON.writeValueAsString(object));
            return projectRepository.save(saved);
        } catch (JacksonException e) {
            // Same rule as cloneSettings: an unreadable config is not a reason to refuse the
            // clone; the user can repair it on the settings page.
            log.warn("Cloned settings of project '{}' are not valid JSON; the Redis key prefix"
                    + " was not reset", saved.getName());
            return saved;
        }
    }

    /**
     * The source's stored settings, with {@code truncateBeforeInitialLoad} forced off.
     *
     * <p>That flag empties the target on the clone's first run. Copied verbatim it turns
     * "duplicate this project" into a one-click wipe of a database the user may not have
     * meant to touch; the other destructive flags describe ongoing behavior and stay.
     *
     * <p>Read and written as a tree so fields this version does not know survive; the
     * string is returned untouched when there is nothing to reset.
     */
    private static String cloneSettings(Project source) {
        String json = source.getSyncConfig();
        if (json == null || json.isBlank()) {
            return json;
        }
        try {
            JsonNode node = STRATEGY_JSON.readTree(json);
            if (node instanceof ObjectNode object) {
                boolean changed = false;
                if (object.path("truncateBeforeInitialLoad").asBoolean(false)) {
                    object.put("truncateBeforeInitialLoad", false);
                    changed = true;
                }
                if (object.hasNonNull("kafkaSourceConsumerGroup")) {
                    // Two projects must not join one consumer group: Kafka would split the
                    // partitions between them and each would see half the events. Remove it
                    // regardless of the source's CURRENT kind: a Kafka->JDBC->clone round
                    // trip would otherwise reintroduce the old group.
                    object.remove("kafkaSourceConsumerGroup");
                    changed = true;
                }
                if (changed) {
                    return STRATEGY_JSON.writeValueAsString(object);
                }
            }
            return json;
        } catch (JacksonException e) {
            // A config this version cannot parse is copied verbatim — the behavior before
            // the clone feature existed. Refusing the clone would be worse: the user can
            // still repair the copied JSON afterwards.
            log.warn("Stored sync settings of project '{}' are not valid JSON; copying verbatim",
                    source.getName());
            return json;
        }
    }

    /**
     * Applies the assistant's whitelisted tuning changes.
     *
     * <p>Two-phase by construction: the assistant only prepares a card, and this method runs
     * after the click with the payload the card carried. It re-reads the row and re-applies
     * every guard — ownership, the stopped state and the field ranges — so a card prepared
     * before an ownership change or before somebody pressed Start is refused, not honoured.
     * Only fields in {@link ProjectTuning} can be touched; everything else in the config is
     * round-tripped unchanged through {@link #saveConfig}.
     */
    @Transactional
    public Project updateTunables(Long projectId, Map<String, Object> changes, AccessGuard actor) {
        Project project = require(projectId);
        actor.requireEditable(project.getOwnerUsername());
        if (isRunning(project)) {
            throw new IllegalStateException(
                    stoppedButRunningKey(project, "error.project.config.running"));
        }
        SyncConfig config = loadConfig(project);
        ProjectTuning.apply(config, ProjectTuning.validate(config,
                project.getTargetKindOrDefault(), changes));
        return saveConfig(projectId, config, null, actor);
    }

    /**
     * Sets or clears one project's incremental parallel row threshold. {@code null} returns to
     * the global/target default; 0 disables parallel incremental windows for this project.
     * Refused while a cycle is running so the in-flight cycle never mixes two thresholds.
     */
    @Transactional
    public Project updateParallelThreshold(Long projectId, Integer minRows, AccessGuard actor) {
        if (minRows != null
                && (minRows < 0 || minRows > ProjectTuning.MAX_INCREMENTAL_PARALLEL_MIN_ROWS)) {
            throw new IllegalArgumentException("error.project.parallelThreshold.range");
        }
        Project project = require(projectId);
        actor.requireEditable(project.getOwnerUsername());
        if (isRunning(project)) {
            throw new IllegalStateException(
                    stoppedButRunningKey(project, "error.project.config.running"));
        }
        SyncConfig config = loadConfig(project);
        CaptureStrategy strategy = config.getCaptureStrategyOrDefault();
        if (strategy.isLogCdc() || strategy == CaptureStrategy.FULL_COMPARE) {
            throw new IllegalStateException("error.project.parallelThreshold.unsupported");
        }
        config.setIncrementalParallelMinRows(minRows);
        return saveConfig(projectId, config, null, actor);
    }

    /**
     * Persists the sync settings and, when {@code captureStrategy} names a strategy other
     * than the row's current one, runs the C2 strategy-switch flow after commit.
     *
     * <p>The CDC-on-non-MySQL gate throws BEFORE anything is persisted: the surrounding
     * transaction rolls back and none of the form's settings are saved — a rejected
     * strategy must not leave a half-written config behind.
     *
     * @param captureStrategy a {@link CaptureStrategy} name, or null/blank to keep the
     *                        stored strategy unchanged (the pre-v1.5.0 two-arg behavior)
     */
    @Transactional
    public Project saveConfig(Long projectId, SyncConfig config, String captureStrategy,
                              AccessGuard actor) {
        Project project = require(projectId);
        actor.requireEditable(project.getOwnerUsername());
        if (project.getSourceKindOrDefault() != SyncSourceKind.JDBC) {
            // An MQ source has no capture strategy, cursors or object selection; only its
            // topic/group/offset contract is configurable. Writing it here keeps every
            // database-specific branch below (strategy gate, baseline rules) out of the way.
            validateKafkaSourceConfig(project, config);
            if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
                redisPolicy.applyForMqSource(project, config);
            }
            if (isRunning(project)) {
                throw new IllegalStateException("error.project.stop.before.config");
            }
            SyncConfig previous = parseConfigLenient(project.getSyncConfig());
            boolean endpointChanged = previous == null
                    || !Objects.equals(normalize(previous.getKafkaSourceTopic()),
                            normalize(config.getKafkaSourceTopic()))
                    || !Objects.equals(normalize(previous.getKafkaSourceConsumerGroup()),
                            normalize(config.getKafkaSourceConsumerGroup()));
            project.setSyncConfig(contextFactory.serializeConfig(config));
            Project saved = projectRepository.save(project);
            if (endpointChanged && kafkaSourceOffsets != null) {
                // The old partition rows describe a topic/group this project no longer reads.
                kafkaSourceOffsets.deleteByProjectId(projectId);
            }
            evictAdvisory(projectId);
            return saved;
        }
        // 表名映射落库前统一规范化:目标表名是数据库标识符,空格不可能属于它。表单边输入
        // 边去掉空格,但直连 POST 也必须被兜住;留空或改成与源表同名都表示"不映射"。
        config.setTableNameMapping(normalizeTableNameMapping(config.getTableNameMapping()));
        String cron = config.getCronExpression();
        // Blank means "use interval mode", so only a non-blank value can be wrong. Checking
        // here rather than in Quartz keeps one bad field from becoming a 500 that rolls back
        // every other setting the same form submitted.
        if (cron != null && !cron.isBlank() && !CronExpression.isValidExpression(cron.trim())) {
            throw new IllegalArgumentException("error.project.cron.invalid");
        }
        // Refuse a mapping that points two source tables at one target before it is persisted:
        // running it would interleave rows and let one source's truncate wipe the other's.
        List<String> mappingConflicts = config.getTables().isEmpty()
                ? config.tableMappingConflicts(null)
                : config.tableMappingConflicts(config.getTables());
        if (!mappingConflicts.isEmpty()) {
            throw new IllegalArgumentException(
                    "error.project.tablemapping.duplicate:" + mappingConflicts.get(0));
        }
        // Read the OLD strategy off the row before it is overwritten below.
        CaptureStrategy oldStrategy = CaptureStrategyParser.parse(project.getSyncConfig());
        // The endpoint is resolved for every explicit strategy submission, so the CDC gate
        // always checks against the real source type (strict == MYSQL: MariaDB and the
        // MySQL-wire compatibles speak a different binlog dialect). The gate itself lives in
        // CaptureStrategyParser so the bulk planner cannot accept what this path refuses.
        DatabaseConfig source = captureStrategy == null || captureStrategy.isBlank()
                || project.getSourceDbId() == null
                ? null
                : databaseConfigRepository.findById(project.getSourceDbId()).orElse(null);
        CaptureStrategy requested = CaptureStrategyParser.parseRequested(captureStrategy,
                source == null ? null : source.getType(),
                source == null ? null : source.resolvedFamily());
        if (requested != null) {
            config.setCaptureStrategy(requested);
        } else if (config.getCaptureStrategy() == null) {
            // Partial save paths (column rules, AI assist, projection-only edits) pass a
            // fresh SyncConfig without a capture strategy; keep the stored one instead of
            // letting it default to POLLING and breaking a Redis/Kafka log-CDC project.
            config.setCaptureStrategy(oldStrategy);
        }
        // YStream's ADD_TABLES takes an explicit list; there is no "capture the whole schema"
        // mode to fall back on. A legacy empty selection (never went through the picker) reads
        // as "all tables", which the service cannot honour — and silently capturing nothing is
        // the one failure mode this whole feature exists to avoid.
        if (config.getCaptureStrategyOrDefault() == CaptureStrategy.YSTREAM_CDC
                && (!config.isObjectSelectionExplicit() || config.getTables().isEmpty())) {
            throw new IllegalArgumentException("error.project.cdc.tables.required");
        }
        // Table selection and name mapping are topology: changing them under a running
        // cycle makes it copy tables the old schedule never promised, and per-table cursors
        // are keyed by the OLD name. A strategy switch is exempt — that flow stops the
        // engine and clears its cursors in both directions by design.
        applyTargetPolicy(project, config, requested != null ? requested : oldStrategy, source);
        // Use the strategy actually persisted after the target policy: a Kafka target may
        // coerce a submitted/stored polling strategy to the source's log engine, and the
        // switch/log/side effects below must follow what was written, not the raw request.
        CaptureStrategy effective = config.getCaptureStrategyOrDefault();
        // A caller that omitted captureStrategy and left the config field unset follows the
        // legacy "keep stored strategy" path; only a non-null strategy written by the caller
        // or coerced by applyTargetPolicy counts as a switch.
        boolean switching = effective != oldStrategy
                && (requested != null || config.getCaptureStrategy() != null);
        // A CDC baseline is an all-or-nothing full snapshot. Leaving log CDC while it is
        // unfinished would keep the partially loaded target and hand the project to a path
        // that only reads changes from now on; the rows before that point would never be
        // backfilled. Force the operator through "重建基线" (or finish the baseline) first.
        if (switching && oldStrategy.isLogCdc() && !effective.isLogCdc()) {
            CdcPosition position = positionStore.find(projectId).orElse(null);
            if (position != null && !Boolean.TRUE.equals(position.isBaselineDone())) {
                throw new IllegalStateException("error.project.cdc.baselineIncomplete");
            }
        }
        SyncConfig previousConfig = parseConfigLenient(project.getSyncConfig());
        if (!switching && mappingChanged(previousConfig, config)
                && isRunning(project)) {
            throw new IllegalStateException(stoppedButRunningKey(project,
                    "error.project.mapping.running"));
        }
        if (keyspaceChanged(project, previousConfig, config) && isRunning(project)) {
            throw new IllegalStateException(stoppedButRunningKey(project,
                    "error.project.redis.projection.running"));
        }
        project.setSyncConfig(contextFactory.serializeConfig(config));
        Project saved = projectRepository.save(project);
        discardDeselectedTableState(saved.getId(), previousConfig, config);
        if (switching) {
            CaptureStrategy from = oldStrategy;
            CaptureStrategy to = effective;
            // Both trail rows are written INSIDE the transaction, same rule as the
            // PROJECT_SAVE audit above: they commit with the switch they describe and roll
            // back with it. They cannot live at the end of the afterCommit sequence —
            // record()/save() there would join the already-committed transaction and the
            // rows would silently vanish (observed live: audit missing after the C2
            // sequence ran), and a consumer-start failure would swallow the trail too.
            auditService.record(AuditAction.PROJECT_CAPTURE_SWITCH,
                    AuditDetail.of("audit.detail.captureSwitch",
                            String.valueOf(saved.getId()),
                            "@strategy:" + from, "@strategy:" + to));
            changeLogRepository.save(ChangeLog.of(saved.getId(), ObjectType.PROJECT,
                    saved.getName(), ChangeType.UPDATE,
                    "capture strategy: " + from + " -> " + to));
            log.info("Project '{}': capture strategy switched, {}", saved.getName(),
                    from + " -> " + to);
            afterCommit(projectId, "capture-strategy-switch",
                    () -> applyStrategySwitch(saved, from, to));
        } else {
            if (cron != null && !cron.isBlank() && !Boolean.TRUE.equals(saved.getEnabled())) {
                // The most common "cron does not work" report: the schedule was saved on a
                // stopped project. A saved schedule only runs while the project is started,
                // so say it plainly instead of leaving the user to wait for a fire.
                log.info("Project '{}': cron '{}' saved while the project is stopped;"
                                + " the schedule starts when the project is started",
                        saved.getName(), cron.trim());
            }
            // Interval or cron may have changed, so rebuild the trigger.
            afterCommit(saved.getId(), "reschedule", () -> scheduler.reschedule(saved));
            // Table-selection additions are handled at the next consumer start by the
            // per-table baseline path: it extends the YStream service and baselines only the
            // newly selected tables, keeping the existing position and the covered tables.
        }
        evictAdvisory(projectId);
        return saved;
    }

    /**
     * The runtime side of the C2 switch sequences, run after commit. Both directions
     * clear the polling cursors; everything else is directional:
     *
     * <ul>
     *   <li>→ a log strategy: join any consumer this node still holds FIRST — its shutdown
     *       re-persists the position, and a log→log switch would otherwise leave the old
     *       engine registered so the new one never starts. Then drop the Quartz job,
     *       invalidate the old position (the consumer re-baselines with a chunked full
     *       load), lift any polling-era ERROR hat that would silently block the start
     *       (Task 13: ensureStarted skips parked projects), and start the consumer — but
     *       only when the project is enabled. A disabled project (e.g. one just created by
     *       the bulk wizard) is reset only; its consumer starts from {@link #start(Long)},
     *       which re-baselines anyway because the position is gone.</li>
     *   <li>BINLOG_CDC →: stop the consumer FIRST and let the join complete, so the old
     *       stream can no longer write (Review Focus #5); then rebuild the polling
     *       schedule. The cdc_position row is KEPT (C2) as informational history only —
     *       it is NOT a resume point: every switch back to BINLOG_CDC deletes the
     *       position and re-baselines (first bullet). The cleared cursors mean the next
     *       polling rounds re-resolve cursor columns and run one full alignment pass
     *       before increments resume.</li>
     * </ul>
     *
     * <p>The audit + change-log rows are NOT written here: they commit with the strategy
     * change itself inside {@link #saveConfig(Long, SyncConfig, String)} (see the comment
     * there — afterCommit writes would ride the completed transaction and vanish).
     */
    private void applyStrategySwitch(Project project, CaptureStrategy from, CaptureStrategy to) {
        Long projectId = project.getId();
        String recordedPgSlot = from == CaptureStrategy.PG_LOGICAL_CDC
                ? recordedPgSlotName(projectId) : null;
        String recordedPgPublication = from == CaptureStrategy.PG_LOGICAL_CDC
                ? recordedPgPublicationName(projectId) : null;
        if (to.isLogCdc()) {
            // BINLOG_CDC 与 LOGMINER_CDC 的切换序列完全一致:删 Quartz、清 cursor、
            // 删位点(下一个消费者无论哪种都从新锚点重跑基线)、摘 ERROR 帽。
            boolean enabled = Boolean.TRUE.equals(project.getEnabled());
            // Always join first, enabled or not: a consumer that is still leaving this node
            // re-persists the position in its shutdown path, so deleting before the join
            // leaves the freshly deleted row behind (stale anchor, no full reload). A
            // log→log switch adds a second reason: the old consumer would still be
            // registered, ensureStarted's idempotence guard would silently skip the new
            // engine, and the project would keep streaming with the previous strategy.
            // A no-op when this node holds no consumer for the project.
            cdcManager.ensureStopped(projectId);
            scheduler.unschedule(projectId);
            stateWriter.clearCursor(projectId);
            positionStore.delete(projectId);
            if (enabled) {
                taskStore.markCdcRunning(projectId);
                cdcManager.ensureStarted(project);
            } else {
                // 停用任务只做重置,不启动消费者。批量创建正是这条路:新任务一律
                // enabled=false,若在这里 ensureStarted,巡检(最多 10 秒后)会把它停掉,
                // 期间已可能往目标库写入,页面还会同时显示"已停止"和"CDC 运行中"。
                // 基线留给启用后的 start() 执行:无位点 → 全量。
                taskStore.markStoppedClearingResult(projectId);
                log.info("Project '{}': switched to {} while stopped; the consumer starts"
                        + " when the project is started", project.getName(), to);
            }
        } else {
            cdcManager.ensureStopped(projectId);
            stateWriter.clearCursor(projectId);
            scheduler.reschedule(project);
        }
        if (from == CaptureStrategy.YSTREAM_CDC && to != CaptureStrategy.YSTREAM_CDC) {
            // YStream 服务同样活在源库上:换走之后它既不会被沿用(新服务名带新 token),
            // 也不会被 grep 到,只会在实例的 32 个席位里一直占一个。
            releaseYStream(projectId, project.getSourceDbId(),
                    "switched away from YStream CDC");
        }
        if (from == CaptureStrategy.PG_LOGICAL_CDC && to != CaptureStrategy.PG_LOGICAL_CDC) {
            // Same leak as deleting the project (P0-5), but easier to miss: the row still
            // exists, so there is still something to look at on our side while the slot
            // pins WAL on the source. Runs after the stop above — PG refuses to drop a slot
            // that is still active (55006).
            releasePgSlot(projectId, project.getSourceDbId(),
                    "switched away from PG logical CDC", recordedPgSlot,
                    recordedPgPublication);
        }
    }

    /**
     * A project counts as running while its durable enabled flag is set, or while a live
     * cycle still holds its lease. An expired lease is not running — the holder is gone and
     * the documented remedy is force-unlock/TTL reclaim, not an edit blocked forever.
     */
    public boolean isRunning(Project project) {
        if (Boolean.TRUE.equals(project.getEnabled())) {
            return true;
        }
        SyncTask task = taskStore.find(project.getId()).orElse(null);
        if (task == null || task.getLockOwner() == null) {
            return false;
        }
        return task.getLockExpiresAt() == null
                || task.getLockExpiresAt().isAfter(Instant.now());
    }

    /**
     * The refusal message for a guard that {@link #isRunning} tripped.
     *
     * <p>When the project is enabled, "stop the sync first" is the actionable advice. When it
     * is not, the only thing still running is a round that is wrapping up (here or on another
     * instance) — repeating "stop the sync" to somebody who already did leaves them with no
     * next step, so say what actually ends it: wait, or force-unlock a wedged holder.
     */
    private static String stoppedButRunningKey(Project project, String enabledKey) {
        return Boolean.TRUE.equals(project.getEnabled())
                ? enabledKey : "error.project.stillStopping";
    }

    /**
     * The form carries the same values the row already holds. The source/target comparison
     * is null-safe; a blank textarea arrives as "" while older rows may store null, so the
     * description is compared with null folded to "".
     */
    private static boolean sameContent(Project form, Project stored) {
        return form.getName().equals(stored.getName())
                && normalizeBlank(form.getDescription()).equals(normalizeBlank(stored.getDescription()))
                && Objects.equals(form.getSourceDbId(), stored.getSourceDbId())
                && form.getSourceKindOrDefault() == stored.getSourceKindOrDefault()
                && Objects.equals(form.getSourceKafkaId(), stored.getSourceKafkaId())
                && Objects.equals(form.getTargetDbId(), stored.getTargetDbId())
                // A legacy row stores null; the edit form posts JDBC. Both mean JDBC, so the
                // comparison goes through the defaulting accessor or opening and saving an
                // unchanged project would bump updated_at and write an audit row.
                && form.getTargetKindOrDefault() == stored.getTargetKindOrDefault()
                && Objects.equals(form.getTargetRedisId(), stored.getTargetRedisId())
                && Objects.equals(form.getTargetKafkaId(), stored.getTargetKafkaId());
    }

    private static String normalizeBlank(String value) {
        return value == null ? "" : value;
    }

    private static String normalize(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    /** A soft, non-blocking warning shown right after a connection is saved. */
    public record PoolAdvice(int parallelism, int currentPool, int recommendedPool,
                             boolean shared) {
    }

    /**
     * Whether this connection's pool is too small for the full-load parallelism its tasks
     * ask for. Advisory only: the engine already clamps the worker count, so a save must
     * not fail. Returns null when there is nothing worth telling the user.
     */
    public PoolAdvice poolAdviceForConnection(DatabaseConfig connection) {
        if (connection == null || connection.getId() == null) {
            return null;
        }
        List<Project> using = projectRepository.findBySourceDbIdOrTargetDbId(
                connection.getId(), connection.getId());
        if (using == null || using.isEmpty()) {
            return null;
        }
        int maxParallelism = 0;
        boolean shared = false;
        for (Project project : using) {
            SyncConfig config = parseConfigLenient(project.getSyncConfig());
            Integer configured = config == null ? null : config.getFullLoadParallelism();
            int parallelism = configured != null && configured > 0
                    ? configured : properties.getFullLoadParallelism();
            maxParallelism = Math.max(maxParallelism,
                    Math.min(parallelism, com.qqmu.jync.service.task.FullLoadCapacity
                            .MAX_PARALLELISM));
            shared |= connection.getId().equals(project.getSourceDbId())
                    && connection.getId().equals(project.getTargetDbId());
        }
        if (maxParallelism <= 0) {
            return null;
        }
        int pool = com.qqmu.jync.service.task.FullLoadCapacity.poolSize(properties, connection);
        // Warn only when the task literally cannot get its workers: P+1 seats (one per
        // side, plus the cycle's own connection) for distinct endpoints, 2P+2 when the
        // connection is both sides. Recommend one spare beyond that; the spare itself is
        // not a reason to warn (the default 5 / parallelism 4 pair would always fire).
        int minimum = shared ? maxParallelism * 2 + 2 : maxParallelism + 1;
        int recommended = shared ? maxParallelism * 2 + 2 : maxParallelism + 2;
        return pool >= minimum ? null
                : new PoolAdvice(maxParallelism, pool, recommended, shared);
    }

    /** Full config parse of the persisted JSON; null when absent or unreadable. */
    private static SyncConfig parseConfigLenient(String json) {
        if (json == null || json.isBlank()) {
            return null;
        }
        try {
            return STRATEGY_JSON.readValue(json, SyncConfig.class);
        } catch (RuntimeException e) {
            log.warn("Unreadable sync_config while comparing table mappings: {}",
                    e.getMessage());
            return null;
        }
    }

    /**
     * Removes whitespace from mapped target names and drops entries that mean no rename.
     *
     * <p>A target table name is an identifier, so whitespace can never be part of it: it is
     * stripped rather than rejected, because the form strips it while typing too. A blank
     * value, or one identical to its source table, says "keep the source name" and is not
     * stored — the persisted map then contains only real renames. Normalising BEFORE the
     * duplicate-target check also means {@code " orders "} and {@code "orders"} are seen as
     * the same target and refused instead of slipping through as distinct spellings.
     */
    private static Map<String, String> normalizeTableNameMapping(Map<String, String> raw) {
        Map<String, String> normalized = new LinkedHashMap<>();
        if (raw == null) {
            return normalized;
        }
        for (Map.Entry<String, String> entry : raw.entrySet()) {
            if (entry.getKey() == null || entry.getKey().isBlank() || entry.getValue() == null) {
                continue;
            }
            String source = entry.getKey().trim();
            String target = WHITESPACE.matcher(entry.getValue()).replaceAll("");
            if (target.isEmpty() || target.equals(source)) {
                continue;
            }
            normalized.put(source, target);
        }
        return normalized;
    }

    /**
     * A Redis project's key prefix, value format or field naming contract differs from what
     * the row last persisted.
     *
     * <p>They decide the type, namespace or field layout of every cached value. A running
     * consumer built its serializer and key builder at start, so saving them mid-flight changes
     * nothing it writes; after the next restart old keys answer {@code WRONGTYPE}, or old JSON
     * keys / HASH fields remain behind. Treat them as topology: stop, save, rebuild the cache
     * (with the sweep), then start.
     */
    private static boolean keyspaceChanged(Project project, SyncConfig previous, SyncConfig next) {
        if (project.getTargetKindOrDefault() != SyncTargetKind.REDIS) {
            return false;
        }
        String before = RedisProjectionSignature
                .of(previous == null ? null : previous.getRedisProjection());
        String after = RedisProjectionSignature
                .of(next == null ? null : next.getRedisProjection());
        return !Objects.equals(before, after);
    }

    /** Table selection or name mapping differs from what the row last persisted. */
    private static boolean mappingChanged(SyncConfig previous, SyncConfig next) {
        // Compare invariants: the persisted map is always normalised, so a legacy entry
        // such as " A " -> " B " must not look like a topology change when the form
        // resubmits it (the stored value would otherwise differ from what is saved next).
        if (previous != null) {
            previous.setTableNameMapping(
                    normalizeTableNameMapping(previous.getTableNameMapping()));
        }
        Set<String> oldTables = previous == null || previous.getTables() == null
                ? Set.of() : previous.getTables();
        Set<String> newTables = next.getTables() == null ? Set.of() : next.getTables();
        Map<String, String> oldNames = previous == null || previous.getTableNameMapping() == null
                ? Map.of() : previous.getTableNameMapping();
        Map<String, String> newNames = next.getTableNameMapping() == null
                ? Map.of() : next.getTableNameMapping();
        if (!oldNames.equals(newNames)) {
            return true;
        }
        // 没有 explicit 标记的空集合语义是「全部」(见 SyncConfig 顶部)。这种行来自
        // 「对象选择」出现之前保存的配置,或首次保存时源库列举失败、只有策略落了库。
        // 表单会把列出的每张表都勾上再提交,于是第一次保存会把「全部」物化成一张清单:
        // 生效的选择并没有变(「全部」只能被收窄,不可能多出旧轮次没承诺的表,而收窄
        // 对已在收尾的轮次无害 —— 它启动时已取好自己的表清单)。把它算作拓扑变更,
        // 就会让「只改同步选项」的保存被「上一轮仍在收尾」拒掉,用户看到开关原样退回。
        if (previous != null && !previous.isObjectSelectionExplicit() && oldTables.isEmpty()) {
            return false;
        }
        return !oldTables.equals(newTables);
    }

    public SyncConfig loadConfig(Project project) {
        return contextFactory.parseConfig(project);
    }

    /**
     * Removes accumulated state of tables the operator just unchecked from an explicit
     * selection. Otherwise their rows keep counting in the dashboard's "已同步行数" forever
     * and re-adding the table later resumes from stale cursors instead of a fresh load.
     * Progress rows are also considered as removed when the old config was the legacy
     * "all tables" form (no explicit list to diff against).
     */
    private void discardDeselectedTableState(Long projectId, SyncConfig previous,
                                             SyncConfig next) {
        if (projectId == null || next == null || !next.isObjectSelectionExplicit()) {
            return;
        }
        Set<String> selected = new HashSet<>();
        if (next.getTables() != null) {
            for (String table : next.getTables()) {
                if (table != null && !table.isBlank()) {
                    selected.add(table.trim().toUpperCase(Locale.ROOT));
                }
            }
        }
        Map<String, String> removed = new LinkedHashMap<>();
        if (previous != null && previous.getTables() != null) {
            for (String table : previous.getTables()) {
                if (table != null && !table.isBlank()
                        && !selected.contains(table.trim().toUpperCase(Locale.ROOT))) {
                    removed.putIfAbsent(table.trim().toUpperCase(Locale.ROOT), table.trim());
                }
            }
        }
        for (SyncProgress progress : progressRepository.findByProjectId(projectId)) {
            if (progress.getObjectType() == ObjectType.TABLE
                    && progress.getObjectName() != null
                    && !selected.contains(progress.getObjectName().trim()
                            .toUpperCase(Locale.ROOT))) {
                removed.putIfAbsent(progress.getObjectName().trim().toUpperCase(Locale.ROOT),
                        progress.getObjectName());
            }
        }
        for (String table : removed.values()) {
            stateWriter.discardTableState(projectId, table);
        }
        if (!removed.isEmpty()) {
            log.info("Project {}: cleared sync state of deselected table(s) {}",
                    projectId, removed.values());
        }
    }

    /** Enables the project and starts polling, running one cycle immediately. */
    @Transactional
    public void start(Long projectId, AccessGuard actor) {
        Project project = require(projectId);
        actor.requireEditable(project.getOwnerUsername());
        if (project.getSourceKindOrDefault() != SyncSourceKind.JDBC) {
            startMqSource(project);
            return;
        }
        // A Redis target replaces the JDBC one, so its projects have no targetDbId at all.
        // Requiring it here made a fresh cache project unstartable before its consumer ran.
        if (project.getSourceDbId() == null) {
            throw new IllegalStateException("error.project.endpoints.required");
        }
        if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
            if (project.getTargetRedisId() == null) {
                throw new IllegalStateException("error.project.redis.target.required");
            }
        } else if (project.getTargetKindOrDefault() == SyncTargetKind.KAFKA) {
            if (project.getTargetKafkaId() == null) {
                throw new IllegalStateException("error.project.kafka.target.required");
            }
        } else if (project.getTargetDbId() == null) {
            throw new IllegalStateException("error.project.endpoints.required");
        }
        // Nothing to sync is refused up front: starting would only schedule connect-and-read
        // cycles (or launch a consumer mining for events it discards). The UI disables the
        // button; this is the server-side backstop for a stale page or a direct API call.
        // Bare keys: ApiExceptionHandler returns them as-is and the browser localizes them.
        SyncConfig config = loadConfig(project);
        java.util.List<Long> dbExtras = config.getFanoutTargetDbIds() == null
                ? java.util.List.of() : config.getFanoutTargetDbIds();
        java.util.List<Long> kafkaExtras = config.getFanoutKafkaTargetIds() == null
                ? java.util.List.of() : config.getFanoutKafkaTargetIds();
        boolean fanout = !dbExtras.isEmpty() || !kafkaExtras.isEmpty();
        if (fanout) {
            // Fan-out rides a log-based stream; starting polling with extra targets would
            // silently write only the primary target. A cache target has no fan-out path.
            if (!config.getCaptureStrategyOrDefault().isLogCdc()
                    || project.getTargetKindOrDefault() != SyncTargetKind.JDBC) {
                throw new IllegalStateException("error.project.fanout.requires.binlog");
            }
            java.util.Set<Long> seen = new java.util.HashSet<>();
            for (Long targetId : dbExtras) {
                if (targetId == null || !seen.add(targetId)
                        || java.util.Objects.equals(targetId, project.getSourceDbId())
                        || java.util.Objects.equals(targetId, project.getTargetDbId())) {
                    throw new IllegalStateException("error.project.fanout.invalid");
                }
                DatabaseConfig target = databaseConfigRepository.findById(targetId)
                        .orElse(null);
                if (target == null || target.getRole() != ConnectionRole.TARGET
                        || !actor.canEdit(target.getOwnerUsername())) {
                    // The dropdown only shows the caller's connections; a direct POST must
                    // not let an operator write into somebody else's target database.
                    throw new IllegalStateException("error.project.fanout.invalid");
                }
            }
            java.util.Set<Long> kafkaSeen = new java.util.HashSet<>();
            for (Long kafkaId : kafkaExtras) {
                if (kafkaId == null || !kafkaSeen.add(kafkaId)) {
                    throw new IllegalStateException("error.project.fanout.invalid");
                }
                com.qqmu.jync.model.KafkaTarget extra = kafkaTargetRepository == null
                        ? null : kafkaTargetRepository.findById(kafkaId).orElse(null);
                if (extra == null || !actor.canEdit(extra.getOwnerUsername())) {
                    // Kafka and RocketMQ are both valid fan-out sinks (each applier speaks
                    // its own protocol), but a foreign owner's sink must not receive this
                    // project's stream.
                    throw new IllegalStateException("error.project.fanout.invalid");
                }
            }
        }
        // Switching an existing polling project's target to Redis leaves its stored config
        // untouched, and the detail page no longer offers POLLING for a cache target — so a
        // start before the next config save would schedule JDBC cycles that cannot even build
        // a context (there is no target database). The save path already refuses a non-CDC
        // strategy here; start answers the same way instead of running a job that fails on
        // every fire while the cache consumer never starts.
        if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
            if (!config.getCaptureStrategyOrDefault().isLogCdc()) {
                throw new IllegalStateException("error.project.redis.cdcOnly");
            }
            prepareRedisProjection(project, config);
        } else if (project.getTargetKindOrDefault() == SyncTargetKind.KAFKA
                && !config.getCaptureStrategyOrDefault().isLogCdc()) {
            // A Kafka target has no polling path. A pre-seeded or legacy project may still
            // carry the default polling strategy before its settings page was saved; pick
            // the source's log engine here so Start does not require an extra save round.
            DatabaseConfig source = project.getSourceDbId() == null ? null
                    : databaseConfigRepository.findById(project.getSourceDbId()).orElse(null);
            CaptureStrategy log = firstLogStrategy(source);
            if (log == null) {
                throw new IllegalStateException("error.project.kafka.sourceNoCdc");
            }
            config.setCaptureStrategy(log);
            project.setSyncConfig(contextFactory.serializeConfig(config));
            projectRepository.save(project);
            auditService.record(AuditAction.PROJECT_SAVE,
                    AuditDetail.of("audit.detail.projectStrategy",
                            project.getName(), log.name()));
        }
        // The save path validates the expression, but a config can also arrive by clone, by
        // a direct database edit, or from an older version that stored it unchecked.
        // Scheduling runs after commit: an invalid cron there leaves the project enabled
        // with no job — exactly the "my cron never fires" symptom — so refuse the start.
        String cron = config.getCronExpression();
        // A CDC project never gets a Quartz trigger, so a leftover cron must not block it.
        if (!config.getCaptureStrategyOrDefault().isLogCdc()
                && cron != null && !cron.isBlank()
                && !CronExpression.isValidExpression(cron.trim())) {
            throw new IllegalStateException("error.project.cron.invalid");
        }
        if (config.hasNoSyncObjects()) {
            logEmptyWorkRefusal("start", project, config, "error.project.no.objects");
            throw new IllegalStateException("error.project.no.objects");
        }
        // The option switches only reduce a POLLING/FULL_COMPARE cycle to a no-op; a CDC
        // consumer replays row events regardless of them, so its start must stay allowed.
        if (!config.getCaptureStrategyOrDefault().isLogCdc() && config.hasNoPollingWork()) {
            logEmptyWorkRefusal("start", project, config, "error.project.no.options");
            throw new IllegalStateException("error.project.no.options");
        }
        verifyDmRlogAppendLogic(project, config);
        project.setEnabled(true);
        Project saved = projectRepository.save(project);
        taskStore.ensureTask(saved);
        afterCommit(projectId, "start", () -> {
            if (cdcManager.strategyOf(saved).isLogCdc()) {
                // CDC:启动长驻消费者(抢租约→基线→续流),不进 Quartz、不 triggerNow。
                cdcManager.ensureStarted(saved);
                return;
            }
            scheduler.schedule(saved);
            // Fire once now so the user sees immediate feedback rather than waiting a full interval.
            scheduler.triggerNow(projectId);
        });
        log.info("Started sync for project '{}'", saved.getName());
    }

    private void stopMqSource(Project project) {
        if (project.getSourceKindOrDefault() == SyncSourceKind.ROCKETMQ) {
            if (rocketMqSourceManager != null) {
                rocketMqSourceManager.ensureStopped(project.getId());
            }
        } else if (kafkaSourceManager != null) {
            kafkaSourceManager.ensureStopped(project.getId());
        }
    }

    /**
     * DM LogMiner CDC allows {@code RLOG_APPEND_LOGIC=2} everywhere and 1 for a direct
     * JDBC target (partial-column UPDATEs); fan-out/MQ/Redis targets still require 2.
     * Checked once when Start is clicked, before the project is enabled. An unreadable
     * parameter (missing privilege / unreachable source) degrades to a warning rather
     * than turning a transient source problem into a start refusal.
     */
    private void verifyDmRlogAppendLogic(Project project, SyncConfig config) {
        if (config == null
                || config.getCaptureStrategyOrDefault() != CaptureStrategy.LOGMINER_CDC
                || project.getSourceDbId() == null) {
            return;
        }
        DatabaseConfig source = databaseConfigRepository.findById(project.getSourceDbId())
                .orElse(null);
        if (source == null || !DmRlogAppendLogic.mayBeDmSource(source)) {
            return;
        }
        try (Connection conn = dataSourceManager.getConnection(source)) {
            if (conn != null && DmRlogAppendLogic.isDmSource(conn, source)) {
                DmRlogAppendLogic.requireAllowed(conn, project, config);
            }
        } catch (DmRlogAppendLogicException e) {
            throw e;
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not verify {} on DM source {} for project {}: {}",
                    DmRlogAppendLogic.PARAM, source.getId(), project.getId(),
                    e.getMessage());
        }
    }

    /** MQ source: a continuous consumer, not a Quartz schedule. */
    private void startMqSource(Project project) {
        if (project.getSourceKafkaId() == null) {
            throw new IllegalStateException("error.project.kafkaSource.target.required");
        }
        com.qqmu.jync.model.KafkaTarget sourceTarget = kafkaTargetRepository == null
                ? null : kafkaTargetRepository.findById(project.getSourceKafkaId()).orElse(null);
        if (sourceTarget == null) {
            throw new IllegalStateException("error.project.kafkaSource.target.required");
        }
        com.qqmu.jync.model.MqType expected = project.getSourceKindOrDefault()
                == SyncSourceKind.KAFKA ? com.qqmu.jync.model.MqType.KAFKA
                : com.qqmu.jync.model.MqType.ROCKETMQ;
        if (sourceTarget.getMqTypeOrDefault() != expected) {
            throw new IllegalStateException("error.project.mqSource.typeMismatch");
        }
        if (project.getTargetKindOrDefault() == SyncTargetKind.KAFKA) {
            throw new IllegalStateException("error.project.kafkaSource.targetLoop");
        }
        if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
            if (project.getTargetRedisId() == null) {
                throw new IllegalStateException("error.project.redis.target.required");
            }
        } else if (project.getTargetDbId() == null) {
            throw new IllegalStateException("error.project.endpoints.required");
        }
        SyncConfig config = loadConfig(project);
        validateKafkaSourceConfig(project, config);
        java.util.List<Long> dbExtras = config.getFanoutTargetDbIds() == null
                ? java.util.List.of() : config.getFanoutTargetDbIds();
        java.util.List<Long> kafkaExtras = config.getFanoutKafkaTargetIds() == null
                ? java.util.List.of() : config.getFanoutKafkaTargetIds();
        if (!dbExtras.isEmpty() || !kafkaExtras.isEmpty()) {
            // Fan-out rides a log-CDC source stream; a Kafka source has no CDC transaction
            // and no fan-out applier, so extra targets would silently never receive rows.
            throw new IllegalStateException("error.project.fanout.requires.binlog");
        }
        if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
            prepareRedisProjectionForMqSource(project, config);
        }
        if (project.getSourceKindOrDefault() == SyncSourceKind.KAFKA
                && kafkaSourceManager != null) {
            // A target-change group reset that failed earlier is retried before consuming;
            // starting against the old offsets would silently skip history for the new target.
            SyncTask task = taskStore.find(project.getId()).orElse(null);
            String last = task == null ? null : task.getLastSyncResult();
            if (last != null && last.startsWith(com.qqmu.jync.service.kafka.KafkaSourceManager.GROUP_RESET_PENDING)) {
                try {
                    kafkaSourceManager.resetConsumerGroup(project);
                } catch (RuntimeException e) {
                    log.warn("Could not reset the Kafka consumer group of project {} before"
                            + " start: {}", project.getId(), e.getMessage());
                    // Keep the browser-facing message an exact i18n key; the task row keeps
                    // the detail from the failed post-save reset.
                    throw new IllegalStateException(
                            com.qqmu.jync.service.kafka.KafkaSourceManager.GROUP_RESET_PENDING, e);
                }
                taskStore.markStoppedClearingResult(project.getId());
            }
        }
        if (project.getSourceKindOrDefault() == SyncSourceKind.KAFKA
                && kafkaSourceManager == null) {
            throw new IllegalStateException("Kafka source manager is not wired");
        }
        if (project.getSourceKindOrDefault() == SyncSourceKind.ROCKETMQ
                && rocketMqSourceManager == null) {
            throw new IllegalStateException("RocketMQ source manager is not wired");
        }
        project.setEnabled(true);
        Project saved = projectRepository.save(project);
        taskStore.ensureTask(saved);
        // Mark intent before the async start so a start failure is visible as ERROR while a
        // concurrent Stop (which sets STOPPED) still wins over late failure callbacks.
        taskStore.markCdcRunning(saved.getId());
        afterCommit(project.getId(), "start-kafka-source", () -> {
            // A stale polling job left by an endpoint/source edit must not run a database
            // cycle beside the Kafka consumer.
            scheduler.unschedule(project.getId());
            if (saved.getSourceKindOrDefault() == SyncSourceKind.ROCKETMQ) {
                rocketMqSourceManager.ensureStarted(saved);
            } else {
                kafkaSourceManager.ensureStarted(saved);
            }
        });
        log.info("Started Kafka source consumer for project '{}'", saved.getName());
    }

    /** Shared by the save and start paths; keeps an invalid contract out of the row. */
    private void validateKafkaSourceConfig(Project project, SyncConfig config) {
        if (kafkaTargetRepository != null && project.getSourceKafkaId() != null) {
            com.qqmu.jync.model.KafkaTarget target = kafkaTargetRepository
                    .findById(project.getSourceKafkaId()).orElse(null);
            com.qqmu.jync.model.MqType expected =
                    project.getSourceKindOrDefault() == SyncSourceKind.ROCKETMQ
                            ? com.qqmu.jync.model.MqType.ROCKETMQ
                            : com.qqmu.jync.model.MqType.KAFKA;
            if (target == null || target.getMqTypeOrDefault() != expected) {
                throw new IllegalArgumentException("error.project.mqSource.typeMismatch");
            }
        }
        String topic = config.getKafkaSourceTopic();
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("error.project.kafkaSource.topic.required");
        }
        try {
            if (project.getSourceKindOrDefault() == SyncSourceKind.ROCKETMQ) {
                com.qqmu.jync.service.kafka.RocketMqTopics.validate(topic.trim());
            } else {
                com.qqmu.jync.service.kafka.KafkaTopics.validate(topic.trim());
            }
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("error.project.kafkaSource.topic.invalid");
        }
        String group = config.getKafkaSourceConsumerGroup();
        if (group != null && !group.isBlank()) {
            if (project.getSourceKindOrDefault() == SyncSourceKind.ROCKETMQ) {
                // RocketMQ client checkGroup allows only ^[%|a-zA-Z0-9_-]+ and caps the
                // length at 120; accepting Kafka's dots or 249 chars fails only at start.
                if (!java.util.regex.Pattern.matches("[A-Za-z0-9_-]{1,120}", group.trim())) {
                    throw new IllegalArgumentException("error.mq.rocketmq.group.invalid");
                }
            } else if (!java.util.regex.Pattern.matches("[A-Za-z0-9._-]{1,249}",
                    group.trim())) {
                throw new IllegalArgumentException("error.project.kafkaSource.group.invalid");
            }
        }
        if (project.getSourceKindOrDefault() == SyncSourceKind.ROCKETMQ) {
            config.setKafkaSourceTags(
                    com.qqmu.jync.service.kafka.RocketMqTopics.validateTags(
                            config.getKafkaSourceTags()));
        }
        String offset = config.getKafkaSourceOffsetReset();
        if (offset != null && !offset.isBlank()
                && !"EARLIEST".equalsIgnoreCase(offset.trim())
                && !"LATEST".equalsIgnoreCase(offset.trim())) {
            throw new IllegalArgumentException("error.project.kafkaSource.offset.invalid");
        }
        String groupName = group == null || group.isBlank()
                ? "jync-project-" + project.getId() : group.trim();
        com.qqmu.jync.model.KafkaTarget mine = kafkaTargetRepository == null
                || project.getSourceKafkaId() == null ? null
                : kafkaTargetRepository.findById(project.getSourceKafkaId()).orElse(null);
        boolean rocketMqSource = project.getSourceKindOrDefault() == SyncSourceKind.ROCKETMQ;
        for (Project other : projectRepository
                .findBySourceKind(project.getSourceKindOrDefault())) {
            if (other.getId() == null || other.getId().equals(project.getId())) {
                continue;
            }
            // The same broker can be saved as two Kafka target rows; compare endpoints, not
            // only ids, or two projects could still join one group on that cluster.
            boolean sameBroker = Objects.equals(other.getSourceKafkaId(),
                    project.getSourceKafkaId());
            if (!sameBroker && mine != null && kafkaTargetRepository != null
                    && other.getSourceKafkaId() != null) {
                com.qqmu.jync.model.KafkaTarget theirs = kafkaTargetRepository
                        .findById(other.getSourceKafkaId()).orElse(null);
                sameBroker = theirs != null && Objects.equals(
                        mine.getBootstrapServers(), theirs.getBootstrapServers())
                        && (!rocketMqSource || Objects.equals(
                                normalize(mine.getNamespace()),
                                normalize(theirs.getNamespace())));
            }
            if (!sameBroker) {
                continue;
            }
            SyncConfig otherConfig = parseConfigLenient(other.getSyncConfig());
            if (otherConfig == null
                    || !Objects.equals(normalize(otherConfig.getKafkaSourceTopic()),
                            normalize(topic))) {
                continue;
            }
            String otherGroup = otherConfig.getKafkaSourceConsumerGroup();
            String otherGroupName = otherGroup == null || otherGroup.isBlank()
                    ? "jync-project-" + other.getId() : otherGroup.trim();
            if (otherGroupName.equals(groupName)) {
                // One Kafka group splits a topic's partitions between consumers; two Jync
                // projects sharing it would each write only their half.
                throw new IllegalArgumentException("error.project.kafkaSource.group.inUse");
            }
        }
    }

    /**
     * Makes sure a Redis project starts with a projection contract and that the contract still
     * matches the keys already in the cache.
     *
     * <p>The first half covers a project switched to Redis before its settings page was ever
     * saved: the stored config predates the {@code redisProjection} node, so the consumer used
     * to die on the internal message "Redis projection settings are missing" — an English
     * implementation detail shown as the task's error. The documented default is applied and
     * persisted here (same rules as the settings save) instead of leaving the project
     * permanently unstartable.
     *
     * <p>The second half compares that contract with the one the existing keys were written
     * with. A JSON &lt;-&gt; HASH switch leaves keys of the other type; the next baseline or
     * CDC write answers WRONGTYPE and the consumer parks, with no hint about why. The only
     * remedy is a rebuild that sweeps the old keys first, so start names it.
     */
    private void prepareRedisProjection(Project project, SyncConfig config) {
        if (config.getRedisProjection() == null) {
            applyTargetPolicy(project, config, config.getCaptureStrategyOrDefault(), null);
            project.setSyncConfig(contextFactory.serializeConfig(config));
        } else {
            // The settings save already refused a conflicting prefix, but a projection can also
            // arrive by clone, by a switch back to Redis (which never re-saves settings), or by
            // a direct database edit. Starting in another project's namespace would let the two
            // silently overwrite each other's keys, so start re-checks the collision.
            String prefix = RedisProjectionPolicy.normalizePrefix(
                    config.getRedisProjection().getKeyPrefix(), project.getId());
            if (redisPolicy.conflictingProject(project, prefix) != null) {
                throw new IllegalStateException("error.project.redis.prefixConflict");
            }
        }
        String built = positionStore.find(project.getId())
                .map(CdcPosition::getProjectionSignature)
                .orElse(null);
        String current = RedisProjectionSignature.of(config.getRedisProjection());
        if (built != null && current != null && !built.equals(current)) {
            throw new IllegalStateException("error.project.redis.projection.rebuildRequired");
        }
    }

    /** MQ-source → Redis: validate/normalize the projection contract and its signature. */
    private void prepareRedisProjectionForMqSource(Project project, SyncConfig config) {
        RedisProjectionConfig projection = redisPolicy.applyForMqSource(project, config);
        project.setSyncConfig(contextFactory.serializeConfig(config));
        String built = positionStore.find(project.getId())
                .map(CdcPosition::getProjectionSignature)
                .orElse(null);
        String current = RedisProjectionSignature.of(projection);
        if (built != null && current != null && !built.equals(current)) {
            throw new IllegalStateException("error.project.redis.projection.rebuildRequired");
        }
    }

    /**
     * 一条「没活可干」的拒绝只带走一个 i18n 键,判据本身没有落点。同一条
     * {@code error.project.no.options} 可能来自「五个开关全关」,也可能来自「已开启的
     * 选项在同步对象里一个都没选」——事后的截图只反映页面,复现不了当时的保存态。
     * 把判据写进 INFO 日志(策略、五个开关、显式选择标记、三类已选数量),下一次反馈
     * 就有可对照的记录。不含任何连接信息,可以安全留在生产日志里。
     */
    private void logEmptyWorkRefusal(String action, Project project, SyncConfig config,
                                     String key) {
        log.info("Refusing {} for project '{}' ({}): strategy={}, structure={}, data={},"
                        + " indexes={}, views={}, procedures={}, explicitSelection={},"
                        + " selectedTables={}, selectedViews={}, selectedProcedures={}",
                action, project.getName(), key, config.getCaptureStrategyOrDefault(),
                config.isSyncStructure(), config.isSyncData(), config.isSyncIndexes(),
                config.isSyncViews(), config.isSyncProcedures(),
                config.isObjectSelectionExplicit(),
                config.getTables().size(), config.getViews().size(),
                config.getProcedures().size());
    }

    /**
     * Disables the project, removes its schedule, and asks an in-flight polling cycle to
     * abort at its next committed batch.
     *
     * <p>The stop request is what makes the button mean what it says: without it a running
     * full load keeps renewing its lease for minutes, and every config save is refused with
     * "stop the sync first" — which the user has just done. The cycle unwinds on its own at
     * a safe point, so nothing is cut mid-write and the lease is released by its owner.
     */
    @Transactional
    public void stop(Long projectId, AccessGuard actor) {
        Project project = require(projectId);
        actor.requireEditable(project.getOwnerUsername());
        project.setEnabled(false);
        projectRepository.save(project);
        afterCommit(projectId, "stop", () -> {
            if (project.getSourceKindOrDefault() != SyncSourceKind.JDBC) {
                stopMqSource(project);
                scheduler.unschedule(projectId);
                taskStore.markStopped(projectId);
                return;
            }
            if (cdcManager.strategyOf(project).isLogCdc()) {
                // CDC:停消费者并同步 join(返回后旧流绝不再写)。轮询分支的状态回落藏在
                // unschedule 里,CDC 分支必须在这里自己补:消费者管理器只会把状态抬到
                // RUNNING(markCdcRunning),不补这一步干净停机后 task 行将永远是 RUNNING,
                // 读它的看板统计/后续判定会报一个没人调度的项目在跑。
                cdcManager.ensureStopped(projectId);
                taskStore.markStopped(projectId);
                return;
            }
            // Ask the cycle before dropping the schedule: the schedule entry is already
            // gone for a running fire, and only the request reaches the thread that holds
            // the lease.
            taskRunner.requestStop(projectId);
            scheduler.unschedule(projectId);
        });
        log.info("Stopped sync for project '{}'", project.getName());
    }

    /** Runs one cycle on demand, contending for the same lock the scheduler uses. */
    public SyncTaskRunner.Outcome syncNow(Long projectId, AccessGuard actor) {
        Project project = require(projectId);
        actor.requireEditable(project.getOwnerUsername());
        if (project.getSourceKindOrDefault() != SyncSourceKind.JDBC) {
            throw new IllegalStateException("error.project.kafkaSource.continuous");
        }
        if (cdcManager.strategyOf(project).isLogCdc()) {
            // 「立即同步」对 CDC 无意义:流一直在跑。正确的重放入口是「重建基线」(T17)。
            // 裸 i18n 键:ApiExceptionHandler 原样返回,浏览器端 JyncMessages 本地化。
            throw new IllegalStateException("error.project.cdc.use.rebaseline");
        }
        // A cache target has no database to run a polling cycle against. The row reaches here
        // when an older polling project's target was switched to Redis (the stored config is
        // kept) or via a direct API call. Without this guard the task runs, fails on the null
        // target inside the runner, and parks a raw English error on the cache project.
        if (project.getTargetKindOrDefault() == SyncTargetKind.KAFKA) {
            throw new IllegalStateException("error.project.kafka.cdcOnly");
        }
        if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
            throw new IllegalStateException("error.project.redis.cdcOnly");
        }
        SyncConfig config = loadConfig(project);
        if (config.hasNoSyncObjects()) {
            logEmptyWorkRefusal("sync-now", project, config, "error.project.no.objects");
            throw new IllegalStateException("error.project.no.objects");
        }
        // CDC already returned above, so this is always a polling strategy.
        if (config.hasNoPollingWork()) {
            logEmptyWorkRefusal("sync-now", project, config, "error.project.no.options");
            throw new IllegalStateException("error.project.no.options");
        }
        return taskRunner.runOnce(projectId);
    }

    /**
     * Clears all cursors and snapshots so the next run reloads everything.
     *
     * <p>Refuses while the project is enabled: resetting state underneath a running sync would
     * race with the cycle currently advancing those same cursors.
     */
    @Transactional
    public void resetProgress(Long projectId, AccessGuard actor) {
        Project project = require(projectId);
        actor.requireEditable(project.getOwnerUsername());
        if (project.getSourceKindOrDefault() != SyncSourceKind.JDBC) {
            // Resetting would have to move the MQ consumer group's committed offsets, not
            // just delete metadata rows; that is a group-level admin operation, not this button.
            throw new IllegalStateException("error.project.kafkaSource.reset.unsupported");
        }
        // Progress rows play no part in CDC: the baseline wipes them itself before its full
        // load (CdcBaselineService → SyncEngine.resetProject), and streaming afterwards
        // follows the position row only. Clearing them would report success and change
        // nothing — "the next run reloads everything" would be a false promise. The button
        // that means it is 「重建基线」, next to this one.
        if (cdcManager.strategyOf(project).isLogCdc()) {
            throw new IllegalStateException("error.project.cdc.reset.use.rebaseline");
        }
        if (Boolean.TRUE.equals(project.getEnabled())) {
            throw new IllegalStateException("error.project.stop.before.reset");
        }
        // stop() only clears the flag: a cycle already in flight keeps its lease until it
        // finishes, and a peer node's cycle holds one the flag cannot describe at all.
        // Resetting underneath it races the very rows this reset deletes — the cycle writes
        // its cursors back after the purge, so the reset reports success while the next run
        // still resumes from the old watermark. An expired lease does not block: the holder
        // is gone and TTL reclaim / force-unlock is the documented remedy.
        if (isRunning(project)) {
            throw refusalWhileRunning("reset", project);
        }
        syncEngine.resetProject(projectId);
        // The last-run chip is state too: leaving "FAILED: 1 error(s) — ..." beside a project
        // whose cursors were just wiped makes the page contradict the reset. Same cleanup the
        // strategy-switch path performs; the lease check above already ruled out a live run.
        taskStore.markStoppedClearingResult(projectId);
    }

    /**
     * The refusal a destructive action throws while a sync lease is live, naming the holder
     * in the log.
     *
     * <p>The user only sees "a cycle is still running", because one sentence has to cover both
     * a round on this node and a peer instance's lease — the page cannot tell them apart. The
     * log is where the difference lives: when someone reports «清空进度/删除被拒，但我已经停了»,
     * the owner and expiry are the first thing needed to say whether the lease is alive, a
     * peer's, or a dead owner waiting out its TTL (the force-unlock case).
     */
    private IllegalStateException refusalWhileRunning(String action, Project project) {
        SyncTask task = taskStore.find(project.getId()).orElse(null);
        log.warn("Refusing to {} project {} ('{}'): sync lease held by {} until {}", action,
                project.getId(), project.getName(),
                task == null ? "an unknown owner" : task.getLockOwner(),
                task == null || task.getLockExpiresAt() == null ? "unknown"
                        : task.getLockExpiresAt());
        return new IllegalStateException("error.project.sync.in.progress");
    }

    /**
     * Admin override: drops a project's sync lease whoever holds it.
     *
     * <p>Exists for the wedge TTL expiry already covers but slowly — a crashed or hung owner
     * keeps its lease until it expires, and meanwhile start/sync-now/delete all refuse with
     * "a cycle is still running". Forcing is safe in the same way expiry is: the holder
     * notices its lost lease at the next renewal and aborts before further writes.
     *
     * <p>The action is audited in the change log with the previous holder, its lease expiry
     * and the acting admin, because it can stop a cycle that was still alive.
     *
     * @throws IllegalStateException when the project does not exist, or no lease is held
     *                               (nothing to force — the UI should not offer the button)
     */
    @Transactional
    public void forceUnlock(Long projectId, AccessGuard actor) {
        Project project = require(projectId);
        actor.requireEditable(project.getOwnerUsername());
        SyncTask task = taskStore.find(projectId).orElse(null);
        String previousOwner = task == null ? null : task.getLockOwner();
        if (previousOwner == null) {
            throw new IllegalStateException("error.project.lock.not.held");
        }
        String previousExpiry = task.getLockExpiresAt() == null ? "unknown"
                : task.getLockExpiresAt().toString();
        boolean cleared = lockService.forceUnlock(projectId);
        String actorName = actor.username();
        String detail = "Sync lock force-released by " + actorName
                + " (previous holder " + previousOwner + ", lease until " + previousExpiry + ")";
        ChangeLog entry = ChangeLog.of(projectId, ObjectType.PROJECT, project.getName(),
                ChangeType.INFO, detail);
        entry.setSuccess(cleared);
        changeLogRepository.save(entry);
        // The change log for this project can itself be cleared later; the admin audit
        // trail is append-only, so the force-unlock record outlives it.
        auditService.record(AuditAction.PROJECT_FORCE_UNLOCK,
                AuditDetail.of("audit.detail.forceUnlock", actorName, previousOwner, previousExpiry));
        log.warn("Project '{}': {}", project.getName(), detail);
    }

    /**
     * Deletes a project together with all of its sync state.
     *
     * <p>Takes the project's sync lock first: a cycle still in flight would otherwise
     * re-create progress and snapshot rows after this method cleared them (those tables
     * carry no foreign key to the project), leaving orphan state nobody can see or clean.
     * Holding the lock also blocks syncNow and the Quartz job for the duration, and
     * unscheduling first stops new fires, so the purge runs against a quiet project.
     */
    @Transactional
    public void delete(Long projectId, AccessGuard actor) {
        Project project = require(projectId);
        actor.requireEditable(project.getOwnerUsername());
        scheduler.unschedule(projectId);
        // Delete can still roll back (lock busy, a failing delete, ...). Restore an enabled
        // project's schedule on rollback rather than leaving it silently unmonitored.
        restoreScheduleOnRollback(projectId);
        // tryAcquire returns null when the lock is unavailable; a try-with-resources on a
        // null resource simply skips close(), so the refusal is just an early throw.
        try (SyncLockService.LockHandle lock = lockService.tryAcquire(projectId)) {
            if (lock == null) {
                throw refusalWhileRunning("delete", project);
            }
            // Stop this node's CDC consumer before anything else: a live PG consumer
            // holds its replication slot (drop fails while the slot is active), and a
            // live cycle of any kind would re-create state rows right after the purge.
            cdcManager.ensureStopped(projectId);
            if (kafkaSourceManager != null) {
                kafkaSourceManager.ensureStopped(projectId);
                kafkaSourceManager.evictProject(projectId);
            }
            if (rocketMqSourceManager != null) {
                rocketMqSourceManager.ensureStopped(projectId);
                rocketMqSourceManager.evictProject(projectId);
            }
            if (kafkaSourceOffsets != null) {
                kafkaSourceOffsets.deleteByProjectId(projectId);
            }
            releasePgSlotIfAny(project);
            releaseYStreamIfAny(project);
            // The sync_task row carries the lease acquired above and is deleted by this
            // transaction. Telling the handle now keeps its close() from issuing a release
            // UPDATE against the row this transaction is deleting: a second connection would
            // block on that row's lock for H2's whole timeout, adding seconds to a delete and
            // logging a release failure for a row that is going away anyway.
            lock.leaseRowDeletedByCaller();
            taskStore.deleteForProject(projectId);
            syncEngine.evictProjectCaches(projectId);
            lockService.evictProject(projectId);
            positionStore.delete(projectId);
            progressRepository.deleteByProjectId(projectId);
            // Resume points of an interrupted chunked load carry no foreign key either; a
            // deleted project would leave one row per committed chunk behind forever.
            checkpointRepository.deleteByProjectId(projectId);
            snapshotService.deleteAllForProject(projectId);
            changeLogRepository.deleteByProjectId(projectId);
            // Performance history belongs to the project: keeping it would grow the metadata
            // store with rows the (now unreachable) page could never show. Process samples
            // are deliberately not touched — they describe the JVM, not this project.
            taskMetricSampleRepository.deleteByProjectId(projectId);
            // Alert state carries a project id but no foreign key. Left behind, a new project
            // that reuses the id inherits the old silence/cooldown and may never alert again.
            alertStateRepository.deleteByProjectId(projectId);
            if (fanoutPositions != null) {
                fanoutPositions.deleteByProjectId(projectId);
            }
            if (fanoutProgress != null) {
                fanoutProgress.deleteByProjectId(projectId);
            }
            deleteFanoutSpool(projectId);
            if (fanoutStreamCleanup != null) {
                fanoutStreamCleanup.delete(project, loadConfig(project));
            }
            projectRepository.deleteById(projectId);
            // Drop the runner's per-project state (queued rerun, attempt count, stop epoch,
            // heartbeat marker) so a reused id cannot inherit a ghost cycle.
            taskRunner.forget(projectId);
            evictAdvisory(projectId);
            auditService.record(AuditAction.PROJECT_DELETE,
                    AuditDetail.of("audit.detail.projectDelete", project.getName()));
        }
        log.info("Deleted project '{}' and all its sync state", project.getName());
    }

    /** Best-effort removal of the project's fan-out spool directory. */
    private static void deleteFanoutSpool(Long projectId) {
        java.nio.file.Path spool = java.nio.file.Path.of("data", "fanout",
                String.valueOf(projectId));
        if (!java.nio.file.Files.exists(spool)) {
            return;
        }
        try (var paths = java.nio.file.Files.walk(spool)) {
            paths.sorted(java.util.Comparator.reverseOrder()).forEach(path -> {
                try {
                    java.nio.file.Files.deleteIfExists(path);
                } catch (java.io.IOException e) {
                    log.debug("Could not delete fan-out spool file {}: {}", path, e.toString());
                }
            });
        } catch (java.io.IOException e) {
            log.debug("Could not walk fan-out spool directory {}: {}", spool, e.toString());
        }
    }

    /**
     * P0-5: a PG logical replication slot is a persistent object ON THE SOURCE — deleting
     * the project without dropping it leaves the source retaining WAL for a consumer that
     * will never come back, until the disk fills.
     */
    private void releasePgSlotIfAny(Project project) {
        if (cdcManager.strategyOf(project) != CaptureStrategy.PG_LOGICAL_CDC) {
            return;
        }
        releasePgSlot(project.getId(), project.getSourceDbId(), "deleted");
    }

    /** The YStream counterpart of {@link #releasePgSlotIfAny}: services live on the source. */
    private void releaseYStreamIfAny(Project project) {
        if (cdcManager.strategyOf(project) != CaptureStrategy.YSTREAM_CDC) {
            return;
        }
        releaseYStream(project.getId(), project.getSourceDbId(), "deleted");
    }

    /**
     * Best-effort drop of every YStream service the project owns on {@code sourceDbId}.
     *
     * <p>Same leak, same three callers as {@link #releasePgSlot}: a service behind a deleted
     * project, a strategy switched away from YStream, or a project moved to another source
     * keeps one of the instance's 32 seats and its capture scope forever, on a database the
     * running product no longer touches.
     *
     * <p>Deliberately never throws: an unreachable source must not block the local change
     * ({@code releaseQuietly} already swallows and WARNs). A rollback after the release
     * leaves the service gone; the lifecycle recreates it on the next start at the cost of
     * a re-baseline, not of correctness.
     */
    private void releaseYStream(Long projectId, Long sourceDbId, String because) {
        if (sourceDbId == null) {
            log.warn("YStream project {} has no source database id ({}); cannot release its"
                    + " services — drop them by hand on the source", projectId, because);
            return;
        }
        DatabaseConfig source = databaseConfigRepository.findById(sourceDbId).orElse(null);
        if (source == null) {
            log.warn("Source database {} of YStream project {} is gone ({}); cannot release"
                    + " its services — drop them by hand", sourceDbId, projectId, because);
            return;
        }
        try (Connection conn = dataSourceManager.getConnection(source)) {
            YStreamServiceAdmin.releaseQuietly(conn, projectId);
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not reach the source of YStream project {} ({}) to release its"
                    + " services: {}", projectId, because, e.getMessage());
        }
    }

    /**
     * Best-effort drop of the project's PG logical slot on {@code sourceDbId}.
     *
     * <p>Every caller leaves the slot with no consumer for good: the project is deleted, its
     * capture strategy moved away from PG logical decoding, or its source moved to another
     * server. In all three the slot would pin every WAL segment after its restart point
     * forever, on a database the running product no longer touches — nobody would think to
     * look for it again.
     *
     * <p>Deliberately never throws: an unreachable source must not block the local change
     * ({@code dropSlotQuietly} already swallows and WARNs). Called inside a
     * {@code @Transactional} method, so on a later rollback the slot stays gone — accepted,
     * because the consumer's {@code ensureSlot} re-creates it on the next start at the cost
     * of a re-baseline, not of correctness.
     *
     * @param because short participle for the log line ({@code deleted},
     *                {@code switched away from PG logical CDC}, {@code moved to another source})
     */
    private void releasePgSlot(Long projectId, Long sourceDbId, String because) {
        CdcPosition position = recordedPgPosition(projectId);
        releasePgSlot(projectId, sourceDbId, because,
                position == null ? null : position.getPgSlotName(),
                position == null ? null : position.getPgPublicationName());
    }

    /** Records the slot name the baseline actually used (survives a slot-prefix change). */
    private String recordedPgSlotName(Long projectId) {
        CdcPosition position = recordedPgPosition(projectId);
        return position == null ? null : position.getPgSlotName();
    }

    private String recordedPgPublicationName(Long projectId) {
        CdcPosition position = recordedPgPosition(projectId);
        return position == null ? null : position.getPgPublicationName();
    }

    private CdcPosition recordedPgPosition(Long projectId) {
        try {
            return positionStore.find(projectId).orElse(null);
        } catch (RuntimeException e) {
            log.debug("Could not read the recorded PG slot identity of project {}: {}",
                    projectId, e.getMessage());
            return null;
        }
    }

    private void releasePgSlot(Long projectId, Long sourceDbId, String because,
                               String recordedPgSlot, String recordedPgPublication) {
        if (sourceDbId == null) {
            log.warn("PG-logical project {} has no source database id ({}); cannot release"
                    + " its replication slot — drop it by hand on the source", projectId, because);
            return;
        }
        DatabaseConfig source = databaseConfigRepository.findById(sourceDbId).orElse(null);
        if (source == null) {
            log.warn("Source database {} of PG-logical project {} is gone ({}); cannot release"
                    + " its replication slot — drop it by hand", sourceDbId, projectId, because);
            return;
        }
        try (Connection conn = dataSourceManager.getConnection(source)) {
            PgLogicalCdcConsumer.dropSlotQuietly(conn, projectId, recordedPgSlot,
                    recordedPgPublication, properties);
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not reach the source of PG-logical project {} ({}) to release its"
                    + " replication slot: {}", projectId, because, e.getMessage());
        }
    }

    /**
     * Lists the objects available in a project's source database, for the selection UI.
     *
     * @throws IllegalStateException when the source cannot be reached, so the UI can say why
     */
    /**
     * The live source catalog behind the detail page's object picker. Every render used to
     * dial the source and list tables/views/procedures from scratch, so "back to the project
     * page" waited on the source's catalog latency every single time (seconds on a slow or
     * far away database). The raw lists are cached per connection+schema for a short TTL —
     * the ordering by the project's current selection is applied per call, so two projects
     * sharing a connection still see their own order. A hit skips the connection entirely.
     */
    private static final long SOURCE_OBJECTS_TTL_MS = 30_000L;

    private record CachedSourceObjects(String schema, List<String> tables, List<String> views,
                                       List<String> procedures, long fetchedAt) {
    }

    private final java.util.Map<String, CachedSourceObjects> sourceObjectsCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Short-lived cache for the two per-project advisory probes (string-concat and
     * cursor-index). Each opens its own source connection and walks the catalog, and the
     * detail page runs both on every render — so a back-navigation repeated the whole
     * round trip even though the answer only changes when the source schema or the
     * project config does. Same 30 s TTL as the source-objects cache; inside that window
     * a freshly saved config can show the previous hint, which is the same staleness the
     * page already accepts for its object picker.
     */
    private static final long ADVISORY_TTL_MS = 30_000L;

    private record CachedAdvisory(Object value, long fetchedAt) {
    }

    private final Map<String, CachedAdvisory> advisoryCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** Drops every advisory answer (a connection's schema/host may have changed). */
    public void evictAllAdvisory() {
        advisoryCache.clear();
    }

    /** Drops the advisory probe answers of one project (its config just changed). */
    private void evictAdvisory(Long projectId) {
        if (projectId == null) {
            return;
        }
        String concat = "string-concat:" + projectId;
        String cursorPrefix = "cursor-index:" + projectId + "|";
        advisoryCache.keySet().removeIf(key ->
                key.equals(concat) || key.startsWith(cursorPrefix));
    }

    @SuppressWarnings("unchecked")
    private <T> T cachedAdvisory(String key, java.util.function.Supplier<T> loader) {
        CachedAdvisory cached = advisoryCache.get(key);
        long now = System.currentTimeMillis();
        if (cached != null && now - cached.fetchedAt() < ADVISORY_TTL_MS) {
            return (T) cached.value();
        }
        T value = loader.get();
        advisoryCache.put(key, new CachedAdvisory(value, now));
        return value;
    }

    /** Drops cached source catalogs for one connection (project save of the connection). */
    public void evictSourceObjects(Long connectionId) {
        if (connectionId == null) {
            return;
        }
        String prefix = connectionId + ":";
        sourceObjectsCache.keySet().removeIf(key -> key.startsWith(prefix));
    }

    /**
     * The source table names at the moment auto-sync is switched on. Taking this snapshot
     * now (rather than on the first scan) is what lets a table created immediately after the
     * switch be recognised as new; the lazy snapshot raced with that table and swallowed it
     * as pre-existing. Best-effort: an unreachable source leaves the old lazy behaviour.
     */
    public java.util.List<String> autoSyncSnapshotTables(Long projectId) {
        try {
            // The page may have populated the 30-second catalog cache before the operator
            // flipped the switch. Snapshot what exists NOW: a stale list missing a table
            // that already existed would later be treated as "new" and auto-selected.
            projectRepository.findById(projectId)
                    .map(Project::getSourceDbId)
                    .ifPresent(this::evictSourceObjects);
            return listSourceObjects(projectId).getTables();
        } catch (RuntimeException e) {
            log.debug("Cannot snapshot source tables for auto-sync of project {}: {}",
                    projectId, e.toString());
            return null;
        }
    }

    public SourceObjects listSourceObjects(Long projectId) {
        Project project = require(projectId);
        if (project.getSourceDbId() == null) {
            throw new IllegalStateException("error.project.source.required");
        }
        DatabaseConfig source = databaseConfigRepository.findById(project.getSourceDbId())
                .orElseThrow(() -> new IllegalStateException("error.connection.missing"));
        String cacheKey = source.getId() + ":"
                + (source.getSchemaName() == null || source.getSchemaName().isBlank()
                        ? "*" : source.getSchemaName());
        CachedSourceObjects cached = sourceObjectsCache.get(cacheKey);
        long now = System.currentTimeMillis();
        if (cached != null && now - cached.fetchedAt() < SOURCE_OBJECTS_TTL_MS) {
            return orderedObjects(project, cached.schema(), cached.tables(), cached.views(),
                    cached.procedures());
        }

        // The declared family, not the bare type: a CUSTOM connection carries GENERIC and
        // would otherwise be read through the JDBC-only generic reader.
        MetadataReader reader =
                readerFactory.forType(source.getType(), source.resolvedFamily());
        try (Connection conn = dataSourceManager.getConnection(source)) {
            String schema = source.getSchemaName() != null && !source.getSchemaName().isBlank()
                    ? source.getSchemaName()
                    : reader.resolveDefaultSchema(conn);
            List<String> tables = reader.listTableNames(conn, schema);
            List<String> views = reader.listViewNames(conn, schema);
            List<String> procedures = reader.listProcedureNames(conn, schema);
            sourceObjectsCache.put(cacheKey,
                    new CachedSourceObjects(schema, tables, views, procedures, now));
            return orderedObjects(project, schema, tables, views, procedures);
        } catch (SQLException e) {
            // Keep the driver's raw detail server-side; callers only surface the message key.
            log.debug("Cannot read source objects for project '{}': {}",
                    project.getName(), e.toString());
            throw new IllegalStateException("error.source.objects.read.failed", e);
        }
    }

    /** Builds the page-facing object bundle, ordering each list by the saved selection. */
    private SourceObjects orderedObjects(Project project, String schema, List<String> tables,
                                         List<String> views, List<String> procedures) {
        SyncConfig config = loadConfig(project);
        SourceObjects objects = new SourceObjects();
        objects.schema = schema;
        objects.tables = selectedFirst(tables, config::includesTable);
        objects.views = selectedFirst(views, config::includesView);
        objects.procedures = selectedFirst(procedures, config::includesProcedure);
        return objects;
    }

    /**
     * Moves the objects already selected in the saved config to the front of the picker,
     * preserving the reader's order inside each group.
     *
     * <p>A schema can hold thousands of objects, and the saved selection is what the user
     * comes back to edit; leaving it scattered through the dictionary order means scrolling
     * past every other table to find the handful that are actually synced.
     */
    private static List<String> selectedFirst(List<String> names, Predicate<String> selected) {
        if (names == null || names.size() < 2) {
            return names;
        }
        List<String> chosen = new ArrayList<>(names.size());
        List<String> rest = new ArrayList<>(names.size());
        for (String name : names) {
            (selected.test(name) ? chosen : rest).add(name);
        }
        chosen.addAll(rest);
        return chosen;
    }

    /**
     * Source tables whose cursor column is not the leading column of any index, for the
     * detail page's hint.
     *
     * <p>Every incremental read filters and orders by the cursor column, so without a
     * leading index the window {@code SELECT} and the {@code MAX} watermark scan the whole
     * table — the read that eventually reaches the statement timeout. The page flags those
     * tables so the index can be added before that happens.
     *
     * <p>Advisory, and it never fails the page: an unreachable source, an unreadable
     * dictionary, or a table the source listing no longer contains leaves that table
     * unflagged instead of reporting it from partial information. Rows without a cursor
     * column (a FULL_COMPARE table, one that has not run yet) are not judged — there is no
     * column to index.
     *
     * @param progress the project's cursor rows, already loaded by the caller
     */
    public Set<String> findUnindexedCursorTables(Long projectId, List<SyncProgress> progress) {
        if (progress == null || progress.isEmpty()) {
            // No cursor column anywhere — not worth a source round trip.
            return Set.of();
        }
        // The answer is a function of the (table, cursor column) pairs, not of the project
        // alone: changing a table's cursor column must not reuse the previous verdict for
        // 30 seconds. Sorted so a different row order in the progress list still hits.
        StringBuilder signature = new StringBuilder("cursor-index:").append(projectId);
        progress.stream()
                .map(p -> p.getObjectName() == null ? "-"
                        : p.getObjectName().toUpperCase(Locale.ROOT)
                                + "=" + (p.getCursorColumn() == null
                                        ? "-" : p.getCursorColumn().toUpperCase(Locale.ROOT)))
                .sorted()
                .forEach(part -> signature.append('|').append(part));
        return cachedAdvisory(signature.toString(),
                () -> inspectCursorIndexes(projectId, progress));
    }

    private Set<String> inspectCursorIndexes(Long projectId, List<SyncProgress> progress) {
        try {
            Project project = require(projectId);
            if (project.getSourceDbId() == null) {
                return Set.of();
            }
            DatabaseConfig source = databaseConfigRepository.findById(project.getSourceDbId())
                    .orElseThrow(() -> new IllegalStateException("error.connection.missing"));
            MetadataReader reader =
                    readerFactory.forType(source.getType(), source.resolvedFamily());
            Set<String> flagged = new HashSet<>();
            try (Connection conn = dataSourceManager.getConnection(source)) {
                String schema = source.getSchemaName() != null
                        && !source.getSchemaName().isBlank()
                                ? source.getSchemaName() : reader.resolveDefaultSchema(conn);
                Set<String> listed = new HashSet<>();
                for (String name : reader.listTableNames(conn, schema)) {
                    listed.add(name.toUpperCase(Locale.ROOT));
                }
                for (SyncProgress p : progress) {
                    String column = p.getCursorColumn();
                    if (column == null || column.isBlank() || p.getObjectName() == null) {
                        continue;
                    }
                    if (!listed.contains(p.getObjectName().toUpperCase(Locale.ROOT))) {
                        continue;
                    }
                    if (Boolean.FALSE.equals(CursorIndexProbe.columnLeadsIndex(
                            conn, source.resolvedFamily(), schema, p.getObjectName(), column))) {
                        flagged.add(p.getObjectName());
                    }
                }
            }
            return flagged;
        } catch (SQLException | RuntimeException e) {
            // Keep the driver detail server-side; the page simply shows no hint.
            log.debug("Cannot inspect cursor-column indexes for project {}: {}",
                    projectId, e.toString());
            return Set.of();
        }
    }

    /**
     * Views and routines whose body uses {@code ||} as string concatenation when the target
     * would read it as logical OR, for the detail page's warning.
     *
     * <p>Oracle, PostgreSQL and SQL Server join strings with {@code ||}. MySQL and every
     * product in its family (GoldenDB, TDSQL, PolarDB, OceanBase, TiDB …) parse the same
     * token as logical OR unless {@code PIPES_AS_CONCAT} is set. Structure sync hands the
     * body through unchanged, so the target object is created successfully and only returns
     * the wrong rows afterwards — 0/1 instead of the joined text. The page names the objects
     * so an override can be supplied before the first run, which is the only moment the
     * mistake is cheap to fix.
     *
     * <p>Only checked when the source and target families actually disagree, and only for
     * the categories structure sync would write. An object with a saved DDL override counts
     * as reviewed: the override is what runs, and it is checked instead of the source body.
     *
     * <p>Advisory, and it never fails the page: an unreachable source, an unreadable body or
     * a failed listing leaves the affected object unflagged.
     */
    public List<StringConcatWarning> findStringConcatenationWarnings(Long projectId) {
        return cachedAdvisory("string-concat:" + projectId,
                () -> inspectStringConcatenation(projectId));
    }

    private List<StringConcatWarning> inspectStringConcatenation(Long projectId) {
        try {
            Project project = require(projectId);
            if (project.getSourceDbId() == null || project.getTargetDbId() == null) {
                return List.of();
            }
            DatabaseConfig source = databaseConfigRepository.findById(project.getSourceDbId())
                    .orElseThrow(() -> new IllegalStateException("error.connection.missing"));
            DatabaseConfig target = databaseConfigRepository.findById(project.getTargetDbId())
                    .orElse(null);
            if (target == null
                    || target.resolvedFamily() != DatabaseType.DialectFamily.MYSQL
                    || source.resolvedFamily() == DatabaseType.DialectFamily.MYSQL) {
                return List.of();
            }
            SyncConfig config = loadConfig(project);
            boolean viewWork = config.isSyncViews()
                    && selectsAny(config.getViews(), config.isObjectSelectionExplicit());
            boolean procedureWork = config.isSyncProcedures()
                    && selectsAny(config.getProcedures(), config.isObjectSelectionExplicit());
            if (!viewWork && !procedureWork) {
                return List.of();
            }

            MetadataReader reader =
                    readerFactory.forType(source.getType(), source.resolvedFamily());
            List<StringConcatWarning> warnings = new ArrayList<>();
            try (Connection conn = dataSourceManager.getConnection(source)) {
                String schema = source.getSchemaName() != null
                        && !source.getSchemaName().isBlank()
                                ? source.getSchemaName() : reader.resolveDefaultSchema(conn);
                if (viewWork) {
                    for (String name : reader.listViewNames(conn, schema)) {
                        if (!config.includesView(name)) {
                            continue;
                        }
                        String body = config.ddlOverride("VIEW", name);
                        if (body == null || body.isBlank()) {
                            body = viewDefinition(reader, conn, schema, name);
                        }
                        if (SqlBodyConverter.containsStringConcatenation(body)) {
                            warnings.add(new StringConcatWarning(ObjectType.VIEW, name));
                        }
                    }
                }
                if (procedureWork) {
                    for (String name : reader.listProcedureNames(conn, schema)) {
                        if (!config.includesProcedure(name)) {
                            continue;
                        }
                        String body = config.ddlOverride("PROCEDURE", name);
                        if (body == null || body.isBlank()) {
                            body = procedureDefinition(reader, conn, schema, name);
                        }
                        if (SqlBodyConverter.containsStringConcatenation(body)) {
                            warnings.add(new StringConcatWarning(ObjectType.PROCEDURE, name));
                        }
                    }
                }
            }
            return warnings;
        } catch (SQLException | RuntimeException e) {
            // Keep the driver detail server-side; the page simply shows no warning.
            log.debug("Cannot inspect '||' usage for project {}: {}", projectId, e.toString());
            return List.of();
        }
    }

    /** One object whose {@code ||} the target reads as logical OR. */
    public record StringConcatWarning(ObjectType objectType, String objectName) {

        public ObjectType getObjectType() {
            return objectType;
        }

        public String getObjectName() {
            return objectName;
        }
    }

    /** Whether an explicit selection can still name any object of this kind. */
    private static boolean selectsAny(Set<String> selection, boolean explicit) {
        return !explicit || !selection.isEmpty();
    }

    private String viewDefinition(MetadataReader reader, Connection conn, String schema,
                                  String name) {
        try {
            ViewMeta meta = reader.readView(conn, schema, name);
            return meta == null ? null : meta.getDefinition();
        } catch (SQLException | RuntimeException e) {
            log.debug("Cannot read view '{}' for the '||' warning: {}", name, e.toString());
            return null;
        }
    }

    private String procedureDefinition(MetadataReader reader, Connection conn, String schema,
                                       String name) {
        try {
            ProcedureMeta meta = reader.readProcedure(conn, schema, name);
            return meta == null ? null : meta.getDefinition();
        } catch (SQLException | RuntimeException e) {
            log.debug("Cannot read routine '{}' for the '||' warning: {}", name, e.toString());
            return null;
        }
    }

    /** One FULL_COMPARE table worth warning about, and why. */
    public record FullCompareLoad(TableMeta table, boolean overCap, long recommendedIntervalMs) {

        public TableMeta getTable() {
            return table;
        }

        public boolean isOverCap() {
            return overCap;
        }

        public long getRecommendedIntervalMs() {
            return recommendedIntervalMs;
        }
    }

    /** The FULL_COMPARE load warnings for one task, with the interval the estimate used. */
    public record FullCompareLoadReport(long intervalMs, long maxRows,
                                        List<FullCompareLoad> tables) {

        public long getIntervalMs() {
            return intervalMs;
        }

        public long getMaxRows() {
            return maxRows;
        }

        public List<FullCompareLoad> getTables() {
            return tables;
        }

        public boolean isEmpty() {
            return tables.isEmpty();
        }

        public boolean isOverCap() {
            return tables.stream().anyMatch(FullCompareLoad::overCap);
        }
    }

    /**
     * Selected tables whose FULL_COMPARE cycle is worth warning about, largest first.
     *
     * <p>Two conditions qualify. A table above {@code full-compare-max-rows} is over the cap
     * that only gates the <em>automatic</em> strategy choice — an explicit project-level
     * FULL_COMPARE bypasses it. A table within the cap can still be too heavy for the task's
     * current poll interval, because every cycle re-reads and re-upserts the whole table;
     * {@link com.qqmu.jync.service.sync.FullCompareLoadEstimator} supplies that estimate.
     *
     * <p>Keyless tables are excluded: recurring FULL_COMPARE on them is skipped after the
     * one-time seed, so they are not read every cycle. A null approximate count also stays
     * out — the warning must not guess.
     */
    public FullCompareLoadReport inspectFullCompareLoad(Long projectId, SyncConfig config) {
        long intervalMs = com.qqmu.jync.service.sync.FullCompareLoadEstimator
                .effectiveIntervalMs(config, properties.getPollInterval());
        long maxRows = properties.getFullCompareMaxRows();
        if (config == null
                || config.getCaptureStrategyOrDefault() != CaptureStrategy.FULL_COMPARE) {
            return new FullCompareLoadReport(intervalMs, maxRows, List.of());
        }
        List<FullCompareLoad> loads = snapshotService
                .loadAll(projectId, ObjectType.TABLE, TableMeta.class)
                .values().stream()
                .filter(table -> table.getName() != null
                        && config.includesTable(table.getName()))
                .filter(TableMeta::hasPrimaryKey)
                .filter(table -> table.getApproximateRowCount() != null)
                .map(table -> {
                    long rows = table.getApproximateRowCount();
                    return new FullCompareLoad(table, rows > maxRows,
                            com.qqmu.jync.service.sync.FullCompareLoadEstimator
                                    .recommendedIntervalMs(rows));
                })
                .filter(load -> load.overCap()
                        || com.qqmu.jync.service.sync.FullCompareLoadEstimator.isHeavy(
                                load.table().getApproximateRowCount(), intervalMs))
                .sorted(Comparator.comparingLong(
                                (FullCompareLoad load) -> load.table().getApproximateRowCount())
                        .reversed()
                        .thenComparing(load -> load.table().getName()))
                .collect(Collectors.toList());
        return new FullCompareLoadReport(intervalMs, maxRows, loads);
    }

    /**
     * Columns of one source table, so the user can pick a cursor column explicitly.
     *
     * <p>Only comparable types are offered: a cursor must support {@code >} and {@code MAX()}.
     */
    public List<String> listCursorCandidates(Long projectId, String tableName) {
        TableMeta table = readSourceTable(projectId, tableName);
        List<String> candidates = new ArrayList<>();
        for (var column : table.getColumns()) {
            // Union of temporal/integral candidates plus SQL Server rowversion columns
            // (which the driver reports as Types.BINARY but behave as a bump-on-update
            // 8-byte counter — see CursorStrategy.isSqlServerRowversion).
            if (com.qqmu.jync.service.monitor.CursorStrategy.isCursorCandidate(column)) {
                candidates.add(column.getName());
            }
        }
        return candidates;
    }

    /**
     * Every column of one source table, in metadata order — the picker behind features that
     * key on a column name (column cleansing) should offer the real list instead of trusting
     * free typing. No type filtering: the UI shows the table as it is, and a cleansing rule
     * simply has no effect on a column that is not a string.
     */
    public List<String> listTableColumns(Long projectId, String tableName) {
        List<String> columns = new ArrayList<>();
        for (var column : readSourceTable(projectId, tableName).getColumns()) {
            columns.add(column.getName());
        }
        return columns;
    }

    /** Resolves the project's source connection and reads one table's metadata. */
    private TableMeta readSourceTable(Long projectId, String tableName) {
        Project project = require(projectId);
        if (project.getSourceDbId() == null) {
            // Endpoints are optional until start(), so findById(null) would otherwise leak
            // its internal English error to the caller.
            throw new IllegalStateException("error.project.source.required");
        }
        DatabaseConfig source = databaseConfigRepository.findById(project.getSourceDbId())
                .orElseThrow(() -> new IllegalStateException("error.connection.missing"));
        MetadataReader reader =
                readerFactory.forType(source.getType(), source.resolvedFamily());
        try (Connection conn = dataSourceManager.getConnection(source)) {
            String schema = source.getSchemaName() != null && !source.getSchemaName().isBlank()
                    ? source.getSchemaName() : reader.resolveDefaultSchema(conn);
            return reader.readTable(conn, schema, tableName);
        } catch (SQLException e) {
            // Keep the driver's raw detail server-side; callers only surface the message key.
            log.debug("Cannot read columns of '{}' for project '{}': {}",
                    tableName, project.getName(), e.toString());
            throw new IllegalStateException("error.source.columns.read.failed", e);
        }
    }

    public Optional<SyncTask> findTask(Long projectId) {
        return taskStore.find(projectId);
    }

    /** Batch variant of {@link #findTask} for list pages: one query for the whole page. */
    public Map<Long, SyncTask> findTasks(java.util.Collection<Long> projectIds) {
        return taskStore.findByProjectIds(projectIds);
    }

    public List<com.qqmu.jync.model.SyncProgress> findProgress(Long projectId) {
        return progressRepository.findByProjectId(projectId);
    }

    /**
     * In-flight chunked full-load state per table, for the project detail page.
     *
     * <p>Checkpoint rows only exist while a load is running or lies interrupted (a completed
     * load clears them), so an entry here means exactly "this table's initial full load has
     * not finished"; the counts tell how far it got and whether it will resume.
     */
    public Map<String, FullLoadProgress> findFullLoadProgress(Long projectId) {
        // The database already summed each stored spelling (one row per table, not one per
        // committed chunk); two spellings of the same table are merged here. Grouping
        // case-insensitively matches the rest of the status view, so a checkpoint row left
        // under another spelling cannot become a second entry whose rows are counted twice
        // in the summary while the table row shows only one of them.
        Map<String, TableAggregate> byTable = new LinkedHashMap<>();
        Map<String, String> displayNames = new LinkedHashMap<>();
        for (com.qqmu.jync.dto.ChunkCheckpointTableRow row
                : checkpointRepository.findTableSummariesByProjectId(projectId,
                        com.qqmu.jync.model.ChunkCheckpoint.STATUS_CHUNK,
                        com.qqmu.jync.model.ChunkCheckpoint.STATUS_RANGE_DONE,
                        com.qqmu.jync.model.ChunkCheckpoint.STATUS_KEYLESS_CHUNK)) {
            String key = row.tableName() == null ? "" : row.tableName().toUpperCase(Locale.ROOT);
            TableAggregate agg = byTable.computeIfAbsent(key, k -> new TableAggregate());
            agg.chunks += row.chunks() == null ? 0L : row.chunks();
            agg.rangesDone += row.rangesDone() == null ? 0L : row.rangesDone();
            agg.keyedRows += row.keyedRows() == null ? 0L : row.keyedRows();
            long keylessRows = row.keylessRows() == null ? 0L : row.keylessRows();
            if (keylessRows > agg.keylessRows) {
                agg.keylessRows = keylessRows;
            }
            if (row.lastUpdatedAt() != null && (agg.lastUpdatedAt == null
                    || row.lastUpdatedAt().isAfter(agg.lastUpdatedAt))) {
                agg.lastUpdatedAt = row.lastUpdatedAt();
            }
            int maxRange = row.maxRangeIndex() == null ? 0 : row.maxRangeIndex();
            if (maxRange > agg.maxRange) {
                agg.maxRange = maxRange;
            }
            displayNames.putIfAbsent(key, row.tableName());
        }
        Map<String, FullLoadProgress> result = new LinkedHashMap<>();
        byTable.forEach((key, agg) -> result.put(displayNames.get(key),
                new FullLoadProgress((int) Math.min(agg.chunks, Integer.MAX_VALUE),
                        agg.maxRange + 1,
                        (int) Math.min(agg.rangesDone, Integer.MAX_VALUE),
                        agg.keyedRows + agg.keylessRows, agg.lastUpdatedAt)));
        // Single-stream full loads (keyless, small-table fast path, chunk-size 0, or the
        // low-correlation fallback) write no chunk checkpoints. Their rows are only in the
        // persisted progress row at the end, so merge the node's live counter here to keep
        // the 2-second status page moving while data is arriving.
        java.util.Set<String> known = new java.util.HashSet<>();
        for (String existing : result.keySet()) {
            if (existing != null) {
                known.add(existing.toUpperCase(Locale.ROOT));
            }
        }
        com.qqmu.jync.service.sync.FullLoadActivity.liveStreams(projectId)
                .forEach((key, live) -> {
                    if (!known.contains(key)) {
                        result.put(live.tableName(), new FullLoadProgress(0, 1, 0,
                                Math.max(0L, live.rowsCopied()), live.updatedAt()));
                    }
                });
        return result;
    }

    /** Sums of one table's checkpoint rows, before the case-insensitive merge. */
    private static final class TableAggregate {
        private long chunks;
        private long rangesDone;
        private long keyedRows;
        private long keylessRows;
        private int maxRange;
        private Instant lastUpdatedAt;
    }

    /** A row of the detail page's all-table status panel. */
    public record TableSyncStatus(String name, SyncState state, Long rowsSyncedTotal,
                                  Instant lastSyncTime, Long rowsCopied, Instant lastUpdatedAt,
                                  String cursorStrategy, String cursorColumn,
                                  Boolean resumableLoad, Boolean fullLoadWithoutCursor,
                                  IncrementalState incremental,
                                  Integer targetsDone, Integer targetsTotal,
                                  boolean externalBaseline, Integer fullLoadPercent,
                                  Instant fullLoadCompletedAt, String resumeUnsupportedReason,
                                  boolean queued) {
        /** Compatibility constructor for callers/tests that only need the full-load state. */
        public TableSyncStatus(String name, SyncState state, Long rowsSyncedTotal,
                               Instant lastSyncTime, Long rowsCopied, Instant lastUpdatedAt) {
            this(name, state, rowsSyncedTotal, lastSyncTime, rowsCopied, lastUpdatedAt,
                    null, null, null, null, IncrementalState.NOT_STARTED, null, null, false,
                    null, null, null, false);
        }

        /** Compatibility constructor without the queued flag. */
        public TableSyncStatus(String name, SyncState state, Long rowsSyncedTotal,
                               Instant lastSyncTime, Long rowsCopied, Instant lastUpdatedAt,
                               String cursorStrategy, String cursorColumn,
                               Boolean resumableLoad, Boolean fullLoadWithoutCursor,
                               IncrementalState incremental,
                               Integer targetsDone, Integer targetsTotal,
                               boolean externalBaseline, Integer fullLoadPercent,
                               Instant fullLoadCompletedAt, String resumeUnsupportedReason) {
            this(name, state, rowsSyncedTotal, lastSyncTime, rowsCopied, lastUpdatedAt,
                    cursorStrategy, cursorColumn, resumableLoad, fullLoadWithoutCursor,
                    incremental, targetsDone, targetsTotal, externalBaseline, fullLoadPercent,
                    fullLoadCompletedAt, resumeUnsupportedReason, false);
        }

        public TableSyncStatus(String name, SyncState state, Long rowsSyncedTotal,
                               Instant lastSyncTime, Long rowsCopied, Instant lastUpdatedAt,
                               String cursorStrategy, String cursorColumn,
                               Boolean resumableLoad, Boolean fullLoadWithoutCursor,
                               IncrementalState incremental) {
            this(name, state, rowsSyncedTotal, lastSyncTime, rowsCopied, lastUpdatedAt,
                    cursorStrategy, cursorColumn, resumableLoad, fullLoadWithoutCursor,
                    incremental, null, null, false, null, null, null, false);
        }

        public TableSyncStatus(String name, SyncState state, Long rowsSyncedTotal,
                               Instant lastSyncTime, Long rowsCopied, Instant lastUpdatedAt,
                               String cursorStrategy, String cursorColumn,
                               Boolean resumableLoad, Boolean fullLoadWithoutCursor,
                               IncrementalState incremental,
                               Integer targetsDone, Integer targetsTotal) {
            this(name, state, rowsSyncedTotal, lastSyncTime, rowsCopied, lastUpdatedAt,
                    cursorStrategy, cursorColumn, resumableLoad, fullLoadWithoutCursor,
                    incremental, targetsDone, targetsTotal, false, null, null, null, false);
        }

        /** Compatibility constructor for callers/tests that do not carry the reason. */
        public TableSyncStatus(String name, SyncState state, Long rowsSyncedTotal,
                               Instant lastSyncTime, Long rowsCopied, Instant lastUpdatedAt,
                               String cursorStrategy, String cursorColumn,
                               Boolean resumableLoad, Boolean fullLoadWithoutCursor,
                               IncrementalState incremental,
                               Integer targetsDone, Integer targetsTotal,
                               boolean externalBaseline, Integer fullLoadPercent,
                               Instant fullLoadCompletedAt) {
            this(name, state, rowsSyncedTotal, lastSyncTime, rowsCopied, lastUpdatedAt,
                    cursorStrategy, cursorColumn, resumableLoad, fullLoadWithoutCursor,
                    incremental, targetsDone, targetsTotal, externalBaseline,
                    fullLoadPercent, fullLoadCompletedAt, null, false);
        }

    }

    public enum SyncState { NOT_STARTED, IN_PROGRESS, COMPLETED, INCOMPLETE }

    /**
     * Per-table incremental health. It is deliberately coarse: the engines do not persist a
     * per-table last-check time, so "RUNNING" means the project is running without a known
     * error, not that this table was proven current on the last cycle.
     */
    public enum IncrementalState { NOT_STARTED, RUNNING, PAUSED, ERROR, LIMITED, WAITING }

    /**
     * Selected tables plus their last known state. Unlike {@link #findProgress(Long)}, this
     * includes tables that have not started yet, so the page can show the whole project
     * instead of only tables that already have a progress row.
     */
    public List<TableSyncStatus> findTableSyncStatuses(Long projectId, SyncConfig config) {
        return findTableSyncStatuses(projectId, config, findFullLoadProgress(projectId));
    }

    /**
     * Same view with the checkpoint map supplied by the caller. The detail page and its
     * polling fragment already have it for the summary; this avoids querying the checkpoint
     * table twice on every poll.
     */
    public List<TableSyncStatus> findTableSyncStatuses(Long projectId, SyncConfig config,
                                                       Map<String, FullLoadProgress> inFlight) {
        Project project = projectRepository.findById(projectId).orElse(null);
        return findTableSyncStatuses(projectId, config, inFlight,
                project != null && Boolean.TRUE.equals(project.getEnabled()),
                project == null ? null : project.getTargetDbId());
    }

    /**
     * Same view with the two project scalars the view needs supplied by the caller. The
     * detail page and its polling fragment already hold the project; re-reading it here
     * loaded the {@code sync_config} LOB again on every 2–5 second poll.
     */
    public List<TableSyncStatus> findTableSyncStatuses(Long projectId, SyncConfig config,
                                                       Map<String, FullLoadProgress> inFlight,
                                                       boolean enabled, Long targetDbId) {
        Map<String, FullLoadProgress> loads = inFlight == null
                ? findFullLoadProgress(projectId) : inFlight;
        SyncTask task = taskStore.find(projectId).orElse(null);
        boolean taskError = task != null && task.getStatus() == TaskStatus.ERROR;
        boolean leaseHeld = task != null && task.getLockOwner() != null
                && (task.getLockExpiresAt() == null
                || task.getLockExpiresAt().isAfter(Instant.now()));
        CaptureStrategy strategy = config.getCaptureStrategyOrDefault();
        boolean cdc = strategy.isLogCdc();
        // A progress row is created when a table's work starts, before the first chunk
        // checkpoint. For polling, a live lease — not merely the enabled flag — proves a round
        // is executing; otherwise an interrupted table would look "in progress" forever while
        // the project idles between schedules. CDC keeps the project-level enabled signal
        // because its consumer lease is not the sync_task lock.
        boolean fullActive = cdc ? enabled : leaseHeld;
        boolean working = fullActive && !taskError;
        CdcPosition cdcPosition = cdc ? positionStore.find(projectId).orElse(null) : null;
        boolean baselinePending = cdc && (cdcPosition == null
                || !Boolean.TRUE.equals(cdcPosition.isBaselineDone()));
        // Fan-out: the shared baseline writes fanout_progress per target, not sync_progress.
        // Aggregate it so the page says "done 2/3 targets" instead of showing the stale
        // single-target row.
        Map<String, FanoutTableAgg> fanoutByTable = new LinkedHashMap<>();
        int fanoutTargets = 0;
        boolean hasDbFanout = config.getFanoutTargetDbIds() != null
                && !config.getFanoutTargetDbIds().isEmpty();
        boolean hasKafkaFanout = config.getFanoutKafkaTargetIds() != null
                && !config.getFanoutKafkaTargetIds().isEmpty();
        if ((hasDbFanout || hasKafkaFanout) && fanoutProgress != null) {
            java.util.Set<Long> targetIds = new java.util.LinkedHashSet<>();
            if (hasDbFanout) {
                targetIds.addAll(config.getFanoutTargetDbIds());
            }
            if (hasKafkaFanout) {
                for (Long kafkaId : config.getFanoutKafkaTargetIds()) {
                    if (kafkaId != null) {
                        targetIds.add(-kafkaId);
                    }
                }
            }
            if (targetDbId != null) {
                targetIds.add(targetDbId);
            }
            fanoutTargets = targetIds.size();
            for (com.qqmu.jync.model.FanoutProgress row
                    : fanoutProgress.findByProjectId(projectId)) {
                if (row.getObjectName() == null) {
                    continue;
                }
                String key = row.getObjectName().toUpperCase(Locale.ROOT);
                FanoutTableAgg agg = fanoutByTable.computeIfAbsent(key,
                        k -> new FanoutTableAgg());
                if (Boolean.TRUE.equals(row.getInitialLoadDone())) {
                    agg.done++;
                }
                if (row.getLastSyncTime() != null && (agg.lastSync == null
                        || row.getLastSyncTime().isAfter(agg.lastSync))) {
                    agg.lastSync = row.getLastSyncTime();
                }
                if (row.getRowsSyncedTotal() != null && (agg.rows == null
                        || row.getRowsSyncedTotal() > agg.rows)) {
                    agg.rows = row.getRowsSyncedTotal();
                }
            }
        }
        Map<String, ProgressStatusRow> progressByName = new LinkedHashMap<>();
        for (ProgressStatusRow progress : progressRepository.findStatusRowsByProjectId(
                projectId, ObjectType.TABLE)) {
            if (progress.objectName() != null) {
                progressByName.put(progress.objectName().toUpperCase(Locale.ROOT), progress);
            }
        }
        Map<String, FullLoadProgress> loadsByUpper = new LinkedHashMap<>();
        loads.forEach((table, load) ->
                loadsByUpper.put(table.toUpperCase(Locale.ROOT), load));
        // Tables this node is actively full-loading right now. When that set is non-empty,
        // an IN_PROGRESS table outside it is queued behind the table/worker limit — the
        // rows were reset during the structure phase, which is why it looks "in progress"
        // even though nothing has started reading it yet.
        java.util.Set<String> activeLoads = com.qqmu.jync.service.sync.FullLoadActivity
                .active(projectId);
        boolean activeKnown = !activeLoads.isEmpty();
        // The external-dump table list is one long text; the per-table check used to split and
        // upper-case it again for every selected table, which is O(tables²) on a 2000-table
        // project polled every few seconds. Parse it once per call instead.
        boolean externalBaselineAll = cdcPosition != null
                && cdcPosition.externalBaselineIsAllTables();
        Set<String> externalBaselineUpper = new java.util.HashSet<>();
        if (cdcPosition != null && !externalBaselineAll) {
            for (String coveredName : cdcPosition.externalBaselineTableNames()) {
                externalBaselineUpper.add(coveredName.trim().toUpperCase(Locale.ROOT));
            }
        }
        Set<String> names = new java.util.LinkedHashSet<>(config.getTables());
        if (names.isEmpty()) {
            // A legacy project selected "all" and has no source metadata here; the progress
            // rows are the only names this server-side view can prove without dialing source.
            for (ProgressStatusRow progress : progressByName.values()) {
                names.add(progress.objectName());
            }
            if (names.isEmpty() && cdcPosition != null) {
                // Adoption now records the dump's explicit table list, so an all-tables
                // project keeps a table list even after its progress rows are cleared.
                names.addAll(cdcPosition.externalBaselineTableNames());
            }
        }
        List<TableSyncStatus> result = new ArrayList<>();
        for (String name : names) {
            if (name == null || name.isBlank()) {
                continue;
            }
            String key = name.toUpperCase(Locale.ROOT);
            String externalKey = name.equals(name.trim())
                    ? key : name.trim().toUpperCase(Locale.ROOT);
            ProgressStatusRow progress = progressByName.get(key);
            FullLoadProgress load = loadsByUpper.get(key);
            // An external dump seeded these tables, so "no progress row" is not "not
            // started". Any progress row means Jync has touched this table since the dump;
            // from then on its normal initial/load state is the truth. In particular a
            // manual reload clears initialLoadDone before its first (or only) chunk, and a
            // classic/keyless reload may never create a checkpoint at all — do not keep
            // painting that table as externally seeded and complete while it is rewritten.
            boolean externalBaseline = load == null && !baselinePending && cdcPosition != null
                    && (externalBaselineAll
                            || externalBaselineUpper.contains(externalKey))
                    && progress == null;
            // clearCursor deliberately keeps initialLoadDone (it must not re-arm truncate),
            // but nulls the cursor to request a full reload. Without this flag the table
            // would still read COMPLETED/100% after a failed audit repair even though the
            // audit just proved rows are missing. null means "projection did not say".
            boolean reloadPending = !externalBaseline && load == null && progress != null
                    && Boolean.TRUE.equals(progress.initialLoadDone())
                    && Boolean.FALSE.equals(progress.cursorPresent())
                    // false is the marker clearCursor writes; a null from a legacy row
                    // must not be mistaken for a requested reload.
                    && Boolean.FALSE.equals(progress.fullLoadWithoutCursor())
                    && progress.cursorStrategy() != null
                    && !"NONE".equalsIgnoreCase(progress.cursorStrategy())
                    && !"FULL_COMPARE".equalsIgnoreCase(progress.cursorStrategy());
            SyncState state;
            if (externalBaseline) {
                state = SyncState.COMPLETED;
            } else if (load != null) {
                // Checkpoints survive a stop; only call it "in progress" when the project is
                // enabled or a round still holds a live lease. A stopped partial load is
                // INCOMPLETE, not a phantom running load.
                state = working ? SyncState.IN_PROGRESS : SyncState.INCOMPLETE;
            } else if (progress != null && Boolean.TRUE.equals(progress.initialLoadDone())) {
                state = reloadPending
                        ? (working ? SyncState.IN_PROGRESS : SyncState.INCOMPLETE)
                        : SyncState.COMPLETED;
            } else if (progress != null) {
                state = working ? SyncState.IN_PROGRESS : SyncState.INCOMPLETE;
            } else {
                state = SyncState.NOT_STARTED;
            }
            Long rowsSynced = progress == null ? null : progress.rowsSyncedTotal();
            Instant lastSync = progress == null ? null : progress.lastSyncTime();
            if (externalBaseline) {
                // Jync never read or counted these rows; a stale row from the pre-adoption
                // target would be worse than "unknown".
                rowsSynced = null;
                lastSync = null;
            }
            Integer targetsDone = null;
            Integer targetsTotal = null;
            if (fanoutTargets > 0) {
                FanoutTableAgg agg = fanoutByTable.get(key);
                targetsDone = agg == null ? 0 : agg.done;
                targetsTotal = fanoutTargets;
                if (targetsDone >= fanoutTargets) {
                    state = SyncState.COMPLETED;
                } else if (working) {
                    state = SyncState.IN_PROGRESS;
                } else {
                    state = targetsDone > 0 ? SyncState.INCOMPLETE : SyncState.NOT_STARTED;
                }
                if (agg != null) {
                    if (agg.rows != null) {
                        rowsSynced = agg.rows;
                    }
                    if (agg.lastSync != null) {
                        lastSync = agg.lastSync;
                    }
                }
            }
            // Computed after the fan-out override above: a fan-out table becomes IN_PROGRESS
            // only there, so deciding earlier left it showing 全量中 while it was still queued.
            boolean queued = state == SyncState.IN_PROGRESS && working && activeKnown
                    && !activeLoads.contains(key);
            // A full load is persisted only when its final round commits (advanceCursor), so
            // rowsSyncedTotal stays at the previous value for the whole load while the
            // checkpoint rows already show real progress. Add the in-flight rows for the
            // display; on completion the checkpoints are gone and the persisted total stands
            // alone, so this cannot double count.
            if (load != null && (state == SyncState.IN_PROGRESS
                    || state == SyncState.INCOMPLETE)) {
                long alreadySynced = rowsSynced == null ? 0L : rowsSynced;
                rowsSynced = alreadySynced + Math.max(0L, load.getRowsCopied());
                // The persisted last-sync time only moves when a whole cycle commits, so a
                // long full load would say "never" while rows are visibly arriving. The
                // checkpoint timestamp is exactly the last committed chunk.
                Instant loadUpdatedAt = load.getLastUpdatedAt();
                if (loadUpdatedAt != null
                        && (lastSync == null || loadUpdatedAt.isAfter(lastSync))) {
                    lastSync = loadUpdatedAt;
                }
            }
            IncrementalState incremental;
            if (state != SyncState.COMPLETED) {
                incremental = IncrementalState.NOT_STARTED;
            } else if (taskError) {
                incremental = IncrementalState.ERROR;
            } else if (!enabled) {
                incremental = IncrementalState.PAUSED;
            } else if (cdc && baselinePending) {
                incremental = IncrementalState.WAITING;
            } else if (!cdc && (progress != null
                    && ("IDENTITY".equalsIgnoreCase(progress.cursorStrategy())
                    || "NONE".equalsIgnoreCase(progress.cursorStrategy())
                    || Boolean.TRUE.equals(progress.fullLoadWithoutCursor())))) {
                incremental = IncrementalState.LIMITED;
            } else {
                incremental = IncrementalState.RUNNING;
            }
            Long rowsCopied = load == null ? null : load.getRowsCopied();
            Integer fullLoadPercent = null;
            Long estimatedRows = progress == null ? null : progress.fullLoadTotalRows();
            if ((state == SyncState.IN_PROGRESS || state == SyncState.INCOMPLETE)
                    && rowsCopied != null && estimatedRows != null && estimatedRows > 0) {
                fullLoadPercent = (int) Math.min(100L, rowsCopied * 100L / estimatedRows);
            } else if (state == SyncState.COMPLETED && !externalBaseline
                    && ((progress != null && Boolean.TRUE.equals(progress.initialLoadDone()))
                    || (targetsTotal != null && targetsDone != null
                        && targetsDone >= targetsTotal))) {
                // A finished full load has no checkpoints left, but "100%" is still the
                // truthful answer — and much clearer than the dash this cell used to show.
                fullLoadPercent = 100;
            }
            result.add(new TableSyncStatus(name, state, rowsSynced, lastSync,
                    rowsCopied,
                    load == null ? null : load.getLastUpdatedAt(),
                    progress == null ? null : progress.cursorStrategy(),
                    progress == null ? null : progress.cursorColumn(),
                    progress == null ? null : progress.resumableLoad(),
                    progress == null ? null : progress.fullLoadWithoutCursor(),
                    incremental, targetsDone, targetsTotal, externalBaseline,
                    fullLoadPercent, progress == null ? null : progress.fullLoadCompletedAt(),
                    progress == null ? null : progress.resumeUnsupportedReason(), queued));
        }
        return result;
    }

    /** Aggregated fan-out baseline state of one table across its targets. */
    private static final class FanoutTableAgg {
        private int done;
        private Instant lastSync;
        private Long rows;
    }

    /** One table's chunked full-load state, derived from its checkpoint rows. */
    @Getter
    public static class FullLoadProgress {
        /** Chunks committed on the target so far (across all ranges). */
        private final int chunksDone;
        /** Key ranges the load has touched; more than one means a parallel load. */
        private final int rangesSeen;
        /** Ranges already finished; a resumed load skips them entirely. */
        private final int rangesDone;
        /**
         * Rows committed by the chunks this table has finished. Keyed chunks sum their
         * per-chunk counts; a keyless walk stores the cumulative offset in each row, so the
         * latest offset is the total, not the sum.
         */
        private final long rowsCopied;
        /** Timestamp of the newest checkpoint, i.e. the last observable load progress. */
        private final Instant lastUpdatedAt;

        FullLoadProgress(int chunksDone, int rangesSeen, int rangesDone, long rowsCopied,
                         Instant lastUpdatedAt) {
            this.chunksDone = chunksDone;
            this.rangesSeen = rangesSeen;
            this.rangesDone = rangesDone;
            this.rowsCopied = rowsCopied;
            this.lastUpdatedAt = lastUpdatedAt;
        }

        public static FullLoadProgress of(List<ChunkCheckpoint> rows) {
            int chunks = 0;
            int rangesDone = 0;
            int rangesSeen = 0;
            long keyedRows = 0;
            long keylessRows = 0;
            Instant lastUpdatedAt = null;
            for (ChunkCheckpoint c : rows) {
                // A negative chunk index is the keyless walk's pre-first-page marker: it guards
                // the crash window before the first checkpoint row and commits no rows, so it
                // is not a chunk and must not advance the panel.
                if (c.getChunkIndex() != null && c.getChunkIndex() < 0) {
                    continue;
                }
                if (ChunkCheckpoint.STATUS_RANGE_DONE.equals(c.getStatus())) {
                    rangesDone++;
                } else {
                    chunks++;
                }
                if (ChunkCheckpoint.STATUS_KEYLESS_CHUNK.equals(c.getStatus())) {
                    // rowsCopied is the cumulative offset of a keyless walk, not this page's
                    // size; summing it would multiply the real progress.
                    keylessRows = Math.max(keylessRows,
                            c.getRowsCopied() == null ? 0L : c.getRowsCopied());
                } else if (ChunkCheckpoint.STATUS_CHUNK.equals(c.getStatus())) {
                    keyedRows += c.getRowsCopied() == null ? 0L : c.getRowsCopied();
                }
                if (c.getUpdatedAt() != null
                        && (lastUpdatedAt == null || c.getUpdatedAt().isAfter(lastUpdatedAt))) {
                    lastUpdatedAt = c.getUpdatedAt();
                }
                int range = c.getRangeIndex() == null ? 0 : c.getRangeIndex();
                rangesSeen = Math.max(rangesSeen, range + 1);
            }
            return new FullLoadProgress(chunks, rangesSeen, rangesDone,
                    keyedRows + keylessRows, lastUpdatedAt);
        }

        /** True when the load split the key span across parallel workers. */
        public boolean isParallel() {
            return rangesSeen > 1;
        }
    }

    /** Open API project list: database-side name filter and pagination. */
    public java.util.List<com.qqmu.jync.repository.ProjectRepository.ProjectView>
            searchProjectViews(String query, org.springframework.data.domain.Pageable pageable) {
        return projectRepository.searchProjectViews(query, pageable);
    }

    public long countProjectViews(String query) {
        return projectRepository.countProjectViews(query);
    }

    public boolean isScheduled(Long projectId) {
        return scheduler.isScheduled(projectId);
    }

    /** When the polling job next runs (server zone), or null when it is not scheduled. */
    public java.time.LocalDateTime nextFireTime(Long projectId) {
        return scheduler.nextFireTime(projectId);
    }

    /**
     * A polling cycle executing on this node, presented for the project page.
     *
     * <p>{@code minutesSinceProgress} is the age of the last explicit lease renewal — the
     * last time the cycle reached a safe point. It is not the age of the lease itself: the
     * watchdog keeps renewing a wedged cycle's lease for up to ten TTLs, which is exactly
     * the window in which the page must stop saying "almost done".
     */
    public record CycleView(boolean running, java.time.LocalDateTime startedAt,
                            java.time.LocalDateTime lastProgressAt, long minutesSinceProgress,
                            boolean stuck, long stuckThresholdMinutes) {
    }

    /**
     * The polling cycle running for this project on this node, or null when none is.
     *
     * <p>Null rather than empty: the page renders it directly, and "no cycle" is the normal
     * state of a stopped or idle project.
     */
    public CycleView activeCycle(Long projectId) {
        SyncLockService.ActiveCycle cycle = lockService.activePollingCycle(projectId).orElse(null);
        return cycle == null ? null : cycleView(cycle, properties.getStuckThresholdMs(),
                Instant.now());
    }

    /** Pure mapping, kept static so the threshold arithmetic is testable without the service. */
    static CycleView cycleView(SyncLockService.ActiveCycle cycle, long stuckThresholdMs,
                               Instant now) {
        long idleMs = Math.max(0L, java.time.Duration.between(cycle.lastProgressAt(), now)
                .toMillis());
        boolean detectionEnabled = stuckThresholdMs > 0;
        return new CycleView(true,
                java.time.LocalDateTime.ofInstant(cycle.startedAt(), java.time.ZoneId.systemDefault()),
                java.time.LocalDateTime.ofInstant(cycle.lastProgressAt(),
                        java.time.ZoneId.systemDefault()),
                idleMs / 60_000L,
                detectionEnabled && idleMs >= stuckThresholdMs,
                Math.max(0L, stuckThresholdMs / 60_000L));
    }

    private Project require(Long projectId) {
        return projectRepository.findById(projectId)
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
    }

    /** Objects discovered in a source database. */
    @Getter
    public static class SourceObjects {
        private String schema;
        private List<String> tables = new ArrayList<>();
        private List<String> views = new ArrayList<>();
        private List<String> procedures = new ArrayList<>();
    }
}
