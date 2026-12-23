package com.qqmu.jync.service.config;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.quartz.CronExpression;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.config.ConfigPackageDtos;
import com.qqmu.jync.dto.ScheduledReportForm;
import com.qqmu.jync.service.ai.ScheduledReportService;
import com.qqmu.jync.model.AiProvider;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertState;
import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.SyncSourceKind;
import com.qqmu.jync.model.EtlCheckpoint;
import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowEdge;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.model.MetadataSnapshot;
import com.qqmu.jync.model.MigrationConnection;
import com.qqmu.jync.model.MigrationTask;
import com.qqmu.jync.model.OaAuthConfig;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.RedisTarget;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.model.SystemSetting;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.repository.AiProviderRepository;
import com.qqmu.jync.repository.AlertConfigRepository;
import com.qqmu.jync.repository.AlertStateRepository;
import com.qqmu.jync.repository.AppUserRepository;
import com.qqmu.jync.repository.CdcPositionRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlCheckpointRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlWorkflowEdgeRepository;
import com.qqmu.jync.repository.EtlWorkflowNodeRepository;
import com.qqmu.jync.repository.EtlWorkflowRepository;
import com.qqmu.jync.repository.MetadataSnapshotRepository;
import com.qqmu.jync.repository.MigrationConnectionRepository;
import com.qqmu.jync.repository.MigrationTaskRepository;
import com.qqmu.jync.repository.OaAuthConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.repository.RedisTargetRepository;
import com.qqmu.jync.repository.SyncProgressRepository;
import com.qqmu.jync.repository.SystemSettingRepository;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.alert.AlertConfigService;
import com.qqmu.jync.service.auth.oa.OaAuthConfigService;

/**
 * Restores a configuration package into this deployment's metadata database.
 *
 * <p>Only an empty configuration is accepted. Merging into a database that already holds projects
 * would have to decide, per row, whether the package or the local copy wins — and answering that
 * wrongly duplicates every project or half-adopts one. The user clears the target first (a fresh
 * MySQL/PostgreSQL/Oracle schema is the normal case), and everyone involved can then reason about
 * the result: what was in the package is what is now in the database.
 *
 * <p>Ids in the package belong to the exporting database. Every row is inserted fresh and the
 * references between rows are rewritten to the ids this database assigned.
 */
@Service
public class ConfigImportService {

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.etl.WorkflowFeatureSwitches workflowSwitches;

    private static final org.slf4j.Logger log =
            org.slf4j.LoggerFactory.getLogger(ConfigImportService.class);
    /** Optional for hand-built service tests; refreshes runtime tuning after an import. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.SystemTuningService systemTuning;

    /** Both singleton configuration rows are created with this id; there is no sequence. */
    private static final long SINGLETON_ID = 1L;

    /** What the page reports after a successful import. */
    public record ImportResult(int databases,
                               int redisTargets,
                               int kafkaTargets,
                               int migrationConnections,
                               int projects,
                               int etlBatches,
                               int etlTasks,
                               int migrationTasks,
                               int aiProviders,
                               int usersInserted,
                               int usersKept,
                               int systemSettings,
                               boolean stateImported,
                               boolean httpsReset,
                               List<String> warningKeys) {
    }

    private static final String REQUIRE_HTTPS = "security.require-https";

    private final ConfigPackageReader reader;
    private final ConfigSecretTranslator translator;
    private final ConfigImportRuntime runtime;
    private final TransactionTemplate transaction;
    private final ObjectMapper objectMapper;

    private final DatabaseConfigRepository databaseConfigs;
    private final RedisTargetRepository redisTargets;
    private final KafkaTargetRepository kafkaTargets;
    private final MigrationConnectionRepository migrationConnections;
    private final ProjectRepository projects;
    private final EtlBatchRepository etlBatches;
    private final EtlTaskRepository etlTasks;
    private final EtlWorkflowRepository etlWorkflows;
    private final EtlWorkflowNodeRepository etlWorkflowNodes;
    private final EtlWorkflowEdgeRepository etlWorkflowEdges;
    private final MigrationTaskRepository migrationTasks;
    private final AiProviderRepository aiProviders;
    private final AlertConfigRepository alertConfig;
    private final AlertConfigService alertConfigService;
    private final OaAuthConfigRepository oaAuthConfig;
    private final OaAuthConfigService oaAuthConfigService;
    private final AppUserRepository users;
    private final SystemSettingRepository systemSettings;
    private final com.qqmu.jync.service.settings.SystemSettingService settingService;
    private final SyncProgressRepository syncProgress;
    private final CdcPositionRepository cdcPositions;
    private final MetadataSnapshotRepository metadataSnapshots;
    private final EtlCheckpointRepository etlCheckpoints;
    private final AlertStateRepository alertStates;
    private final ScheduledReportService scheduledReportService;

    public ConfigImportService(ConfigPackageReader reader,
                               ConfigSecretTranslator translator,
                               ConfigImportRuntime runtime,
                               PlatformTransactionManager transactionManager,
                               ObjectMapper objectMapper,
                               DatabaseConfigRepository databaseConfigs,
                               RedisTargetRepository redisTargets,
                               KafkaTargetRepository kafkaTargets,
                               MigrationConnectionRepository migrationConnections,
                               ProjectRepository projects,
                               EtlBatchRepository etlBatches,
                               EtlTaskRepository etlTasks,
                               EtlWorkflowRepository etlWorkflows,
                               EtlWorkflowNodeRepository etlWorkflowNodes,
                               EtlWorkflowEdgeRepository etlWorkflowEdges,
                               MigrationTaskRepository migrationTasks,
                               AiProviderRepository aiProviders,
                               AlertConfigRepository alertConfig,
                               AlertConfigService alertConfigService,
                               OaAuthConfigRepository oaAuthConfig,
                               OaAuthConfigService oaAuthConfigService,
                               AppUserRepository users,
                               SystemSettingRepository systemSettings,
                               com.qqmu.jync.service.settings.SystemSettingService settingService,
                               SyncProgressRepository syncProgress,
                               CdcPositionRepository cdcPositions,
                               MetadataSnapshotRepository metadataSnapshots,
                               EtlCheckpointRepository etlCheckpoints,
                               AlertStateRepository alertStates,
                               ScheduledReportService scheduledReportService) {
        this.reader = reader;
        this.translator = translator;
        this.runtime = runtime;
        this.transaction = new TransactionTemplate(transactionManager);
        this.objectMapper = objectMapper;
        this.databaseConfigs = databaseConfigs;
        this.redisTargets = redisTargets;
        this.kafkaTargets = kafkaTargets;
        this.migrationConnections = migrationConnections;
        this.projects = projects;
        this.etlBatches = etlBatches;
        this.etlTasks = etlTasks;
        this.etlWorkflows = etlWorkflows;
        this.etlWorkflowNodes = etlWorkflowNodes;
        this.etlWorkflowEdges = etlWorkflowEdges;
        this.migrationTasks = migrationTasks;
        this.aiProviders = aiProviders;
        this.alertConfig = alertConfig;
        this.alertConfigService = alertConfigService;
        this.oaAuthConfig = oaAuthConfig;
        this.oaAuthConfigService = oaAuthConfigService;
        this.users = users;
        this.systemSettings = systemSettings;
        this.settingService = settingService;
        this.syncProgress = syncProgress;
        this.cdcPositions = cdcPositions;
        this.metadataSnapshots = metadataSnapshots;
        this.etlCheckpoints = etlCheckpoints;
        this.alertStates = alertStates;
        this.scheduledReportService = scheduledReportService;
    }

    /**
     * Opens and restores a package. Each row the package carries is inserted; the target must
     * already be empty.
     *
     * @param requestSecure whether the import request arrived over HTTPS — the one condition under
     *                      which a forced-HTTPS setting from the package may stay on
     */
    public ImportResult importPackage(byte[] packageBytes, char[] passphrase, boolean requestSecure) {
        ConfigPackageReader.Content content = reader.read(packageBytes, passphrase);
        ImportResult result = transaction.execute(status -> restore(content, requestSecure));
        // The settings rows were written through the repository, bypassing the service, so the
        // cache revision that the HTTPS resolver checks on every request must be bumped here —
        // after the commit, and only when the import did not roll back.
        settingService.markChanged();
        if (systemTuning != null) {
            try {
                systemTuning.refresh();
            } catch (RuntimeException e) {
                log.warn("Could not refresh runtime tuning after config import: {}",
                        e.toString());
            }
        }
        // Only after the commit: the schedulers read the imported rows, and a rollback must
        // leave the running process untouched.
        runtime.rearm();
        return result;
    }

    private ImportResult restore(ConfigPackageReader.Content content, boolean requestSecure) {
        requireEmptyDatabase();
        List<String> warnings = new ArrayList<>();
        validateReferences(content, warnings);
        if (content.meta().sourceCrypto() != null
                && content.meta().sourceCrypto().usingDefaultKey()) {
            warnings.add("warn.config.import.defaultSourceKey");
        }
        for (ConfigPackageDtos.DatabaseConfigDto db : content.databaseConfigs()) {
            if (db.customJarPath() != null && !db.customJarPath().isBlank()
                    && !Files.exists(Path.of(db.customJarPath()))
                    && !warnings.contains("warn.config.import.customJarMissing")) {
                warnings.add("warn.config.import.customJarMissing");
            }
        }

        Secrets secrets = translateAll(content);

        Map<Long, Long> databaseIds = new HashMap<>();
        for (ConfigPackageDtos.DatabaseConfigDto dto : content.databaseConfigs()) {
            DatabaseConfig db = new DatabaseConfig();
            db.setName(dto.name() == null ? null : dto.name().trim());
            db.setType(dto.type());
            db.setDialectFamily(dto.dialectFamily());
            db.setRole(dto.role() == null ? ConnectionRole.SOURCE : dto.role());
            db.setHost(dto.host());
            db.setPort(dto.port());
            db.setDatabaseName(dto.databaseName());
            db.setSchemaName(dto.schemaName());
            db.setUsername(dto.username());
            db.setPassword(secrets.databasePassword.get(dto.id()));
            db.setMinerUsername(dto.minerUsername());
            db.setMinerPassword(secrets.databaseMinerPassword.get(dto.id()));
            db.setCustomUrl(dto.customUrl());
            db.setCustomDriver(dto.customDriver());
            db.setCustomJarPath(dto.customJarPath());
            db.setExtraParams(dto.extraParams());
            if (db.getType() != DatabaseType.CUSTOM) {
                db.setDialectFamily(null);
            }
            if (db.getType() == DatabaseType.MONGODB_NATIVE) {
                db.setCustomDriver(null);
                db.setCustomJarPath(null);
            }
            Integer poolSize = dto.poolSize();
            db.setPoolSize(poolSize == null || poolSize <= 0 ? null
                    : Math.max(2, Math.min(100, poolSize)));
            db.setOwnerUsername(dto.ownerUsername());
            databaseIds.put(dto.id(), databaseConfigs.save(db).getId());
        }

        Map<Long, Long> redisIds = new HashMap<>();
        for (ConfigPackageDtos.RedisTargetDto dto : content.redisTargets()) {
            RedisTarget target = new RedisTarget();
            target.setName(dto.name());
            target.setHost(dto.host());
            target.setPort(dto.port());
            target.setDatabaseIndex(dto.databaseIndex());
            target.setUsername(dto.username());
            target.setPasswordEnc(secrets.redisPassword.get(dto.id()));
            target.setTlsEnabled(dto.tlsEnabled());
            target.setVerifyTls(dto.verifyTls());
            target.setClusterMode(dto.clusterMode());
            target.setConnectTimeoutMs(dto.connectTimeoutMs());
            target.setCommandTimeoutMs(dto.commandTimeoutMs());
            target.setDescription(dto.description());
            target.setOwnerUsername(dto.ownerUsername());
            redisIds.put(dto.id(), redisTargets.save(target).getId());
        }

        Map<Long, Long> kafkaIds = new HashMap<>();
        for (ConfigPackageDtos.KafkaTargetDto dto : content.kafkaTargets()) {
            KafkaTarget target = new KafkaTarget();
            target.setName(dto.name());
            target.setMqType(dto.mqType() == null
                    ? com.qqmu.jync.model.MqType.KAFKA : dto.mqType());
            target.setProducerGroup(dto.producerGroup());
            target.setAccessKey(dto.accessKey());
            target.setSecretKeyEnc(secrets.kafkaSecretKey.get(dto.id()));
            target.setNamespace(dto.namespace());
            target.setTags(dto.tags());
            target.setBootstrapServers(dto.bootstrapServers());
            target.setTopicTemplate(dto.topicTemplate());
            target.setClientId(dto.clientId());
            target.setSecurityProtocol(dto.securityProtocol());
            target.setSaslMechanism(dto.saslMechanism());
            target.setSaslUsername(dto.saslUsername());
            target.setSaslPasswordEnc(secrets.kafkaPassword.get(dto.id()));
            target.setSkipFullLoad(dto.skipFullLoad());
            // RocketMQ has no tombstone semantics and the form refuses the flag; an
            // imported package must not smuggle it in past that validation either.
            if (dto.tombstoneDeletes() && (dto.mqType() == null
                    ? com.qqmu.jync.model.MqType.KAFKA : dto.mqType())
                    == com.qqmu.jync.model.MqType.ROCKETMQ) {
                log.warn("Imported Kafka target id {} carried tombstoneDeletes for RocketMQ;"
                        + " cleared it (RocketMQ DELETE is always a JSON event)", dto.id());
                target.setTombstoneDeletes(false);
            } else {
                target.setTombstoneDeletes(dto.tombstoneDeletes());
            }
            target.setKeyMode(dto.keyMode());
            target.setCompressionType(dto.compressionType());
            target.setLingerMs(dto.lingerMs());
            target.setMaxRequestBytes(dto.maxRequestBytes());
            target.setIncludeBefore(Boolean.TRUE.equals(dto.includeBefore()));
            target.setBeforeMaxBytes(dto.beforeMaxBytes() == null
                    ? 262_144 : dto.beforeMaxBytes());
            target.setSslStoreType(dto.sslStoreType());
            target.setSslTruststoreLocation(dto.sslTruststoreLocation());
            target.setSslTruststorePasswordEnc(secrets.kafkaTruststorePassword.get(dto.id()));
            target.setSslKeystoreLocation(dto.sslKeystoreLocation());
            target.setSslKeystorePasswordEnc(secrets.kafkaKeystorePassword.get(dto.id()));
            target.setSslKeyPasswordEnc(secrets.kafkaKeyPassword.get(dto.id()));
            target.setDescription(dto.description());
            target.setOwnerUsername(dto.ownerUsername());
            kafkaIds.put(dto.id(), kafkaTargets.save(target).getId());
        }

        Map<Long, Long> migrationIds = new HashMap<>();
        for (ConfigPackageDtos.MigrationConnectionDto dto : content.migrationConnections()) {
            MigrationConnection connection = new MigrationConnection();
            connection.setName(dto.name());
            connection.setKind(dto.kind());
            connection.setBaseUrl(dto.baseUrl());
            connection.setDatabaseName(dto.databaseName());
            connection.setSchemaName(dto.schemaName());
            connection.setAuthType(dto.authType());
            connection.setUsername(dto.username());
            connection.setPasswordEnc(secrets.migrationPassword.get(dto.id()));
            connection.setApiKeyEnc(secrets.migrationApiKey.get(dto.id()));
            connection.setExtraParams(dto.extraParams());
            connection.setVerifyTls(dto.verifyTls());
            connection.setConnectTimeoutMs(dto.connectTimeoutMs());
            connection.setRequestTimeoutMs(dto.requestTimeoutMs());
            connection.setDescription(dto.description());
            connection.setOwnerUsername(dto.ownerUsername());
            migrationIds.put(dto.id(), migrationConnections.save(connection).getId());
        }

        Map<Long, Long> projectIds = new HashMap<>();
        // The stored config decides whether a restored CDC position is still meaningful
        // (see keepsRestoredBaselineFlag), so keep the exported JSON by its exported id.
        Map<Long, String> projectSyncConfigs = new HashMap<>();
        for (ConfigPackageDtos.ProjectDto dto : content.projects()) {
            Project project = new Project();
            project.setName(dto.name());
            project.setDescription(dto.description());
            SyncSourceKind sourceKind = dto.sourceKind() == null
                    ? SyncSourceKind.JDBC : dto.sourceKind();
            project.setSourceKind(sourceKind);
            if (sourceKind != SyncSourceKind.JDBC) {
                project.setSourceDbId(null);
                project.setSourceKafkaId(map(kafkaIds, dto.sourceKafkaId()));
            } else {
                project.setSourceDbId(map(databaseIds, dto.sourceDbId()));
                project.setSourceKafkaId(null);
            }
            project.setTargetKind(dto.targetKind());
            // Only one target kind may survive, exactly as ProjectService.save normalizes it:
            // a package exported from a directly edited row can carry both ids, and the stale
            // one lets target-only actions read a database this project no longer writes to.
            if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
                project.setTargetRedisId(map(redisIds, dto.targetRedisId()));
                project.setTargetDbId(null);
                project.setTargetKafkaId(null);
            } else if (project.getTargetKindOrDefault() == SyncTargetKind.KAFKA) {
                project.setTargetKafkaId(map(kafkaIds, dto.targetKafkaId()));
                project.setTargetDbId(null);
                project.setTargetRedisId(null);
            } else {
                project.setTargetDbId(map(databaseIds, dto.targetDbId()));
                project.setTargetRedisId(null);
                project.setTargetKafkaId(null);
            }
            String importedConfig = remapFanoutTargets(dto.syncConfig(), databaseIds,
                    redisIds, kafkaIds);
            if (sourceKind != SyncSourceKind.JDBC) {
                // A consumer group is shared state on the source broker. Importing an
                // explicit group onto another installation would split partitions between
                // the two targets; let the new project fall back to its own default group.
                importedConfig = stripKafkaSourceGroup(importedConfig);
            }
            project.setSyncConfig(importedConfig);
            project.setEnabled(dto.enabled());
            project.setOwnerUsername(dto.ownerUsername());
            projectIds.put(dto.id(), projects.save(project).getId());
            projectSyncConfigs.put(dto.id(), dto.syncConfig());
        }

        Map<Long, Long> batchIds = new HashMap<>();
        for (ConfigPackageDtos.EtlBatchDto dto : content.etlBatches()) {
            EtlBatch batch = new EtlBatch();
            batch.setName(dto.name());
            batch.setDescription(dto.description());
            EtlTargetKind batchKind = dto.targetKind() == null
                    ? EtlTargetKind.JDBC : dto.targetKind();
            batch.setSourceDbId(map(databaseIds, dto.sourceDbId()));
            batch.setTargetDbId(batchKind == EtlTargetKind.KAFKA
                    ? map(kafkaIds, dto.targetDbId()) : map(databaseIds, dto.targetDbId()));
            batch.setTargetKind(batchKind);
            batch.setCronExpression(dto.cronExpression());
            batch.setEnabled(dto.enabled());
            batch.setTimeoutSeconds(dto.timeoutSeconds());
            batch.setOwnerUsername(dto.ownerUsername());
            batchIds.put(dto.id(), etlBatches.save(batch).getId());
        }

        Map<Long, Long> taskIds = new HashMap<>();
        for (ConfigPackageDtos.EtlTaskDto dto : content.etlTasks()) {
            EtlTask task = new EtlTask();
            task.setName(dto.name());
            task.setDescription(dto.description());
            EtlTargetKind taskKind = dto.targetKind() == null
                    ? EtlTargetKind.JDBC : dto.targetKind();
            task.setSourceDbId(map(databaseIds, dto.sourceDbId()));
            task.setTargetDbId(taskKind == EtlTargetKind.KAFKA
                    ? map(kafkaIds, dto.targetDbId()) : map(databaseIds, dto.targetDbId()));
            task.setTargetKind(taskKind);
            task.setBatchId(map(batchIds, dto.batchId()));
            task.setSourceSql(dto.sourceSql());
            task.setSourceCollection(dto.sourceCollection());
            task.setSourceFilter(dto.sourceFilter());
            task.setVariables(dto.variables());
            task.setPreSql(dto.preSql());
            task.setPostSql(dto.postSql());
            task.setTargetTable(dto.targetTable());
            task.setWriteMode(dto.writeMode());
            task.setRangeCondition(dto.rangeCondition());
            task.setResumeKeyColumn(dto.resumeKeyColumn());
            task.setUpsertKeyColumns(dto.upsertKeyColumns());
            task.setCronExpression(dto.cronExpression());
            task.setEnabled(dto.enabled());
            task.setTimeoutSeconds(dto.timeoutSeconds());
            task.setOwnerUsername(dto.ownerUsername());
            taskIds.put(dto.id(), etlTasks.save(task).getId());
        }

        Map<Long, Long> workflowIds = new HashMap<>();
        if (content.etlWorkflows() != null) {
            for (ConfigPackageDtos.EtlWorkflowDto dto : content.etlWorkflows()) {
                EtlWorkflow workflow = new EtlWorkflow();
                workflow.setName(dto.name());
                workflow.setDescription(dto.description());
                workflow.setCronExpression(dto.cronExpression());
                workflow.setEnabled(dto.enabled());
                workflow.setOwnerUsername(dto.ownerUsername());
                try {
                    workflow.setConcurrencyPolicy(
                            com.qqmu.jync.model.EtlWorkflowConcurrencyPolicy.parse(
                                    dto.concurrencyPolicy()));
                } catch (IllegalArgumentException e) {
                    throw new ConfigPackageException(
                            "error.config.import.workflowNodeInvalid");
                }
                EtlWorkflow saved = etlWorkflows.save(workflow);
                workflowIds.put(dto.id(), saved.getId());
                Map<Long, Long> nodeIds = new HashMap<>();
                if (dto.nodes() != null) {
                    Set<String> nodeNames = new HashSet<>();
                    boolean workflowScriptEnabled = importedWorkflowSwitch(
                            content.systemSettings(), "etl.workflow.script-enabled",
                            workflowSwitches == null || workflowSwitches.scriptEnabled());
                    boolean workflowHttpEnabled = importedWorkflowSwitch(
                            content.systemSettings(), "etl.workflow.http-enabled",
                            workflowSwitches == null || workflowSwitches.httpEnabled());
                    for (ConfigPackageDtos.EtlWorkflowNodeDto node : dto.nodes()) {
                        com.qqmu.jync.model.EtlWorkflowNodeKind kind = node.kindOrDefault();
                        EtlWorkflowNode entity = new EtlWorkflowNode();
                        entity.setWorkflowId(saved.getId());
                        entity.setKind(kind);
                        String nodeName = node.name() == null ? null
                                : node.name().trim().replaceAll("\\s+", " ");
                        if (nodeName != null && nodeName.isEmpty()) {
                            nodeName = null;
                        }
                        if (nodeName != null && (nodeName.length()
                                > com.qqmu.jync.service.etl.EtlWorkflowService.MAX_NODE_NAME
                                || !nodeNames.add(nodeName.toLowerCase(java.util.Locale.ROOT)))) {
                            throw new ConfigPackageException(
                                    "error.config.import.workflowNodeInvalid");
                        }
                        entity.setNodeName(nodeName);
                        entity.setBypassed(Boolean.TRUE.equals(node.bypassed()));
                        if (kind == com.qqmu.jync.model.EtlWorkflowNodeKind.TASK) {
                            require(taskIds.keySet(), node.taskId());
                            entity.setTaskId(map(taskIds, node.taskId()));
                        } else {
                            // Built-in nodes have no task; the sentinel keeps the legacy
                            // NOT NULL column satisfiable.
                            if ((kind == com.qqmu.jync.model.EtlWorkflowNodeKind.SCRIPT
                                    || kind == com.qqmu.jync.model.EtlWorkflowNodeKind.QUERY
                                    || kind == com.qqmu.jync.model.EtlWorkflowNodeKind.WAIT_UNTIL)
                                    && !workflowScriptEnabled) {
                                throw new ConfigPackageException(
                                        "error.etl.workflow.script.disabled");
                            }
                            if (kind == com.qqmu.jync.model.EtlWorkflowNodeKind.HTTP
                                    && !workflowHttpEnabled) {
                                throw new ConfigPackageException(
                                        "error.etl.workflow.http.disabled");
                            }
                            entity.setTaskId(EtlWorkflowNode.NO_TASK);
                            Long scriptConnection = map(databaseIds, node.scriptConnectionId());
                            boolean sqlKind = kind == com.qqmu.jync.model.EtlWorkflowNodeKind.SCRIPT
                                    || kind == com.qqmu.jync.model.EtlWorkflowNodeKind.QUERY
                                    || kind == com.qqmu.jync.model.EtlWorkflowNodeKind.WAIT_UNTIL;
                            DatabaseConfig connection = sqlKind && scriptConnection != null
                                    ? databaseConfigs.findById(scriptConnection).orElse(null)
                                    : null;
                            validateBuiltInNode(kind, node,
                                    connection == null ? null : connection.effectiveType());
                            if (kind == com.qqmu.jync.model.EtlWorkflowNodeKind.HTTP
                                    && alertConfigService != null) {
                                try {
                                    alertConfigService.validateWebhookUrl(
                                            com.qqmu.jync.service.etl.EtlWorkflowService
                                                    .sampleUrlForValidation(
                                                            node.httpUrl().trim()));
                                } catch (IllegalArgumentException e) {
                                    throw new ConfigPackageException(
                                            "error.config.import.workflowNodeInvalid");
                                }
                            }
                            entity.setConditionExpr(node.conditionExpr());
                            if (sqlKind && connection != null
                                    && connection.effectiveType()
                                        == com.qqmu.jync.model.DatabaseType.MONGODB_NATIVE) {
                                // The editor refuses a native Mongo connection for SCRIPT
                                // (no JDBC behind it); a hand-edited package must not slip
                                // past that and fail on every run instead.
                                throw new ConfigPackageException(
                                        "error.config.import.workflowNodeInvalid");
                            }
                            entity.setScriptConnectionId(sqlKind ? scriptConnection : null);
                            entity.setScriptSql(sqlKind ? node.scriptSql() : null);
                            entity.setVarName(
                                    kind == com.qqmu.jync.model.EtlWorkflowNodeKind.SET_VAR
                                            ? node.variableName() : null);
                            entity.setVarValue(
                                    kind == com.qqmu.jync.model.EtlWorkflowNodeKind.SET_VAR
                                            ? node.variableValue() : null);
                            entity.setQueryOutputName(
                                    kind == com.qqmu.jync.model.EtlWorkflowNodeKind.QUERY
                                            ? node.queryOutputName() : null);
                            entity.setDelaySeconds(
                                    (kind == com.qqmu.jync.model.EtlWorkflowNodeKind.WAIT
                                            || kind == com.qqmu.jync.model.EtlWorkflowNodeKind.WAIT_UNTIL)
                                            ? node.delaySeconds() : null);
                            entity.setTimeoutSeconds(
                                    kind == com.qqmu.jync.model.EtlWorkflowNodeKind.WAIT_UNTIL
                                            ? node.timeoutSeconds() : null);
                            entity.setNotifyFormat(
                                    kind == com.qqmu.jync.model.EtlWorkflowNodeKind.NOTIFY
                                            ? node.notifyFormat() : null);
                            entity.setNotifyChannel(
                                    kind == com.qqmu.jync.model.EtlWorkflowNodeKind.NOTIFY
                                            ? node.notifyChannel() : null);
                            entity.setHttpExpectStatus(
                                    kind == com.qqmu.jync.model.EtlWorkflowNodeKind.HTTP
                                            ? node.httpExpectStatus() : null);
                            entity.setHttpExtractName(
                                    kind == com.qqmu.jync.model.EtlWorkflowNodeKind.HTTP
                                            ? node.httpExtractName() : null);
                            entity.setHttpExtractPath(
                                    kind == com.qqmu.jync.model.EtlWorkflowNodeKind.HTTP
                                            ? node.httpExtractPath() : null);
                            entity.setHttpAssertPath(
                                    kind == com.qqmu.jync.model.EtlWorkflowNodeKind.HTTP
                                            ? node.httpAssertPath() : null);
                            entity.setHttpAssertValue(
                                    kind == com.qqmu.jync.model.EtlWorkflowNodeKind.HTTP
                                            ? node.httpAssertValue() : null);
                            entity.setHttpMethod(kind
                                    == com.qqmu.jync.model.EtlWorkflowNodeKind.HTTP
                                    ? com.qqmu.jync.service.etl.EtlWorkflowService
                                            .normalizeHttpMethod(node.httpMethod())
                                    : null);
                            entity.setHttpUrl(kind == com.qqmu.jync.model.EtlWorkflowNodeKind.HTTP
                                    ? node.httpUrl().trim() : null);
                            entity.setHttpBody(kind == com.qqmu.jync.model.EtlWorkflowNodeKind.HTTP
                                    ? node.httpBody() : null);
                            entity.setNotifyMessage(node.notifyMessage());
                        }
                        entity.setPosX(node.x());
                        entity.setPosY(node.y());
                        // Same 0..10 clamp as the editor/service save path.
                        entity.setRetryCount(node.retry() == null ? 0
                                : Math.max(0, Math.min(10, node.retry())));
                        nodeIds.put(node.id(), etlWorkflowNodes.save(entity).getId());
                    }
                }
                if (dto.edges() != null) {
                    for (ConfigPackageDtos.EtlWorkflowEdgeDto edge : dto.edges()) {
                        Long from = nodeIds.get(edge.fromNodeId());
                        Long to = nodeIds.get(edge.toNodeId());
                        if (from == null || to == null) {
                            throw new ConfigPackageException(
                                    "error.config.import.referenceMissing");
                        }
                        EtlWorkflowEdge entity = new EtlWorkflowEdge();
                        entity.setWorkflowId(saved.getId());
                        entity.setFromNodeId(from);
                        entity.setToNodeId(to);
                        entity.setCondition(edge.condition());
                        etlWorkflowEdges.save(entity);
                    }
                }
            }
        }

        for (ConfigPackageDtos.MigrationTaskDto dto : content.migrationTasks()) {
            MigrationTask task = new MigrationTask();
            task.setName(dto.name());
            task.setDescription(dto.description());
            task.setType(dto.type());
            task.setSourceConnectionId(map(migrationIds, dto.sourceConnectionId()));
            task.setTargetConnectionId(map(migrationIds, dto.targetConnectionId()));
            task.setOptionsJson(dto.optionsJson());
            task.setCronExpression(dto.cronExpression());
            task.setEnabled(dto.enabled());
            task.setTimeoutSeconds(dto.timeoutSeconds());
            task.setOwnerUsername(dto.ownerUsername());
            migrationTasks.save(task);
        }

        for (ConfigPackageDtos.AiProviderDto dto : content.aiProviders()) {
            AiProvider provider = new AiProvider();
            provider.setName(dto.name());
            provider.setProtocol(dto.protocol());
            provider.setBaseUrl(dto.baseUrl());
            provider.setModel(dto.model());
            provider.setApiKey(secrets.aiApiKey.get(dto.id()));
            provider.setEnabled(dto.enabled());
            provider.setMaxTokens(dto.maxTokens());
            provider.setReasoningEffort(dto.reasoningEffort());
            provider.setTimeoutSeconds(dto.timeoutSeconds());
            aiProviders.save(provider);
        }

        saveAlertConfig(content.alertConfig(), secrets.alertWebhook,
                secrets.alertWebhookSignSecret, secrets.alertSmtpPassword);
        saveOaAuthConfig(content.oaAuthConfig(), secrets.oaSecret);
        saveScheduledReports(content.scheduledReports(), projectIds, taskIds, batchIds,
                workflowIds);

        int[] userCounts = mergeUsers(content.users());
        int[] settingCounts = saveSystemSettings(content.systemSettings(), requestSecure, warnings);

        boolean stateImported = false;
        if (content.meta().includeState()) {
            importState(content.state(), projectIds, taskIds, projectSyncConfigs);
            stateImported = true;
        }

        return new ImportResult(
                content.databaseConfigs().size(), content.redisTargets().size(),
                content.kafkaTargets().size(), content.migrationConnections().size(), content.projects().size(),
                content.etlBatches().size(), content.etlTasks().size(),
                content.migrationTasks().size(), content.aiProviders().size(),
                userCounts[0], userCounts[1], settingCounts[0], stateImported,
                settingCounts[1] == 1, List.copyOf(warnings));
    }

    private void requireEmptyDatabase() {
        if (databaseConfigs.count() > 0 || redisTargets.count() > 0
                || kafkaTargets.count() > 0 || migrationConnections.count() > 0
                || projects.count() > 0
                || etlBatches.count() > 0 || etlTasks.count() > 0
                || etlWorkflows.count() > 0 || etlWorkflowNodes.count() > 0
                || etlWorkflowEdges.count() > 0
                || migrationTasks.count() > 0 || aiProviders.count() > 0
                || syncProgress.count() > 0 || cdcPositions.count() > 0
                || metadataSnapshots.count() > 0 || etlCheckpoints.count() > 0
                || alertStates.count() > 0) {
            throw new ConfigPackageException("error.config.import.notEmpty");
        }
    }

    /**
     * Refuses references that point nowhere, and target kinds the UI cannot produce.
     *
     * <p>Only the REDIS-without-a-Redis-target combination is fatal: a cache task saved
     * through the UI can never lack one ({@code ProjectService.save} requires it), and
     * re-running the projection without a target is impossible. A JDBC task with no target
     * database, by contrast, is a legitimate intermediate state the form itself allows —
     * it is exportable and merely not startable yet — so it imports and reports a warning
     * instead of failing the whole package.
     */
    private void validateReferences(ConfigPackageReader.Content content, List<String> warnings) {
        // A hand-edited package can repeat an id; the per-table maps would silently keep the
        // last row and every reference would point at it. Refusing is the only honest answer.
        requireUniqueIds(content.databaseConfigs(), ConfigPackageDtos.DatabaseConfigDto::id);
        requireUniqueIds(content.redisTargets(), ConfigPackageDtos.RedisTargetDto::id);
        requireUniqueIds(content.kafkaTargets(), ConfigPackageDtos.KafkaTargetDto::id);
        requireUniqueIds(content.migrationConnections(),
                ConfigPackageDtos.MigrationConnectionDto::id);
        Set<String> connectionNames = new HashSet<>();
        for (ConfigPackageDtos.DatabaseConfigDto dto : content.databaseConfigs()) {
            if (dto.port() != null && (dto.port() < 1 || dto.port() > 65535)) {
                throw new ConfigPackageException("error.config.import.portInvalid");
            }
            DatabaseConfig candidate = new DatabaseConfig();
            candidate.setName(dto.name());
            candidate.setType(dto.type());
            candidate.setDialectFamily(dto.dialectFamily());
            candidate.setRole(dto.role() == null ? ConnectionRole.SOURCE : dto.role());
            candidate.setHost(dto.host());
            candidate.setPort(dto.port());
            candidate.setDatabaseName(dto.databaseName());
            candidate.setSchemaName(dto.schemaName());
            candidate.setUsername(dto.username());
            candidate.setCustomUrl(dto.customUrl());
            candidate.setCustomDriver(dto.customDriver());
            candidate.setCustomJarPath(dto.customJarPath());
            candidate.setExtraParams(dto.extraParams());
            try {
                DatabaseConfigService.validateForImport(candidate);
            } catch (IllegalArgumentException e) {
                throw new ConfigPackageException("error.config.import.connectionInvalid");
            }
            if (candidate.getName() != null && !connectionNames.add(candidate.getName())) {
                throw new ConfigPackageException("error.config.import.connectionInvalid");
            }
        }
        for (ConfigPackageDtos.RedisTargetDto redis : content.redisTargets()) {
            if (redis.port() != null && (redis.port() < 1 || redis.port() > 65535)) {
                throw new ConfigPackageException("error.config.import.portInvalid");
            }
        }
        requireUniqueIds(content.projects(), ConfigPackageDtos.ProjectDto::id);
        requireUniqueIds(content.etlBatches(), ConfigPackageDtos.EtlBatchDto::id);
        requireUniqueIds(content.etlTasks(), ConfigPackageDtos.EtlTaskDto::id);
        requireUniqueIds(content.etlWorkflows(), ConfigPackageDtos.EtlWorkflowDto::id);
        requireUniqueIds(content.migrationTasks(), ConfigPackageDtos.MigrationTaskDto::id);
        requireUniqueIds(content.aiProviders(), ConfigPackageDtos.AiProviderDto::id);
        validateUsers(content);
        Set<Long> databaseIds = ids(content.databaseConfigs(),
                ConfigPackageDtos.DatabaseConfigDto::id);
        Map<Long, DatabaseType> databaseTypes = new HashMap<>();
        for (ConfigPackageDtos.DatabaseConfigDto db : content.databaseConfigs()) {
            if (db.id() != null) {
                databaseTypes.put(db.id(), db.type());
            }
        }
        Set<Long> redisIds = ids(content.redisTargets(), ConfigPackageDtos.RedisTargetDto::id);
        Set<Long> kafkaIds = ids(content.kafkaTargets(), ConfigPackageDtos.KafkaTargetDto::id);
        java.util.Map<Long, com.qqmu.jync.model.MqType> kafkaTypes = new java.util.HashMap<>();
        for (ConfigPackageDtos.KafkaTargetDto dto : content.kafkaTargets()) {
            kafkaTypes.put(dto.id(), dto.mqType() == null
                    ? com.qqmu.jync.model.MqType.KAFKA : dto.mqType());
            if (dto.beforeMaxBytes() != null
                    && (dto.beforeMaxBytes() < 0 || dto.beforeMaxBytes() > 20 * 1024 * 1024)) {
                throw new ConfigPackageException(
                        "error.kafka.target.beforeMax.invalid");
            }
            if (dto.maxRequestBytes() != null
                    && (dto.maxRequestBytes() < 1024
                        || dto.maxRequestBytes() > 20 * 1024 * 1024)) {
                throw new ConfigPackageException("error.kafka.target.maxRequest.invalid");
            }
            if (dto.lingerMs() != null && (dto.lingerMs() < 0 || dto.lingerMs() > 1000)) {
                throw new ConfigPackageException("error.kafka.target.linger.invalid");
            }
            if (dto.compressionType() != null
                    && !Set.of("none", "lz4", "snappy", "gzip", "zstd")
                            .contains(dto.compressionType().trim().toLowerCase(
                                    java.util.Locale.ROOT))) {
                throw new ConfigPackageException("error.kafka.target.compression.invalid");
            }
        }
        Set<Long> migrationIds = ids(content.migrationConnections(),
                ConfigPackageDtos.MigrationConnectionDto::id);
        Set<Long> batchIds = ids(content.etlBatches(), ConfigPackageDtos.EtlBatchDto::id);
        Set<Long> taskIds = ids(content.etlTasks(), ConfigPackageDtos.EtlTaskDto::id);

        for (ConfigPackageDtos.ProjectDto project : content.projects()) {
            validateProjectCron(project.syncConfig());
            SyncSourceKind sourceKind = project.sourceKind() == null
                    ? SyncSourceKind.JDBC : project.sourceKind();
            if (sourceKind != SyncSourceKind.JDBC) {
                if (project.sourceKafkaId() == null) {
                    throw new ConfigPackageException(
                            "error.config.import.sourceKindInvalid");
                }
                require(kafkaIds, project.sourceKafkaId());
                com.qqmu.jync.model.MqType expected = sourceKind
                        == SyncSourceKind.ROCKETMQ ? com.qqmu.jync.model.MqType.ROCKETMQ
                        : com.qqmu.jync.model.MqType.KAFKA;
                if (kafkaTypes.get(project.sourceKafkaId()) != expected) {
                    throw new ConfigPackageException("error.config.import.sourceKindInvalid");
                }
                validateMqSourceConfig(sourceKind, project.syncConfig());
            } else {
                requirePresent(project.sourceDbId());
                require(databaseIds, project.sourceDbId());
            }
            require(databaseIds, project.targetDbId());
            require(redisIds, project.targetRedisId());
            require(kafkaIds, project.targetKafkaId());
            // Dangling ids above are one problem; a combination the UI can never produce is
            // another. A REDIS project without its Redis target imports "successfully" and
            // then cannot be rebuilt at all — refuse the whole package while it is still
            // cheap to fix. A JDBC project without a target database is not fatal: the form
            // lets a task be saved before its target is chosen, so such a project is
            // exportable and must round-trip; it reports a warning instead.
            SyncTargetKind kind = project.targetKind() == null
                    ? SyncTargetKind.JDBC : project.targetKind();
            if (sourceKind != SyncSourceKind.JDBC && kind == SyncTargetKind.KAFKA) {
                // Runtime refuses Kafka -> Kafka; importing such a row would create a
                // project that looks configured but can never start.
                throw new ConfigPackageException("error.config.import.kafkaSourceLoop");
            }
            if (kind == SyncTargetKind.REDIS) {
                validateRedisProjectionConfig(project.syncConfig());
                if (project.targetRedisId() == null) {
                    throw new ConfigPackageException("error.config.import.targetKindInvalid");
                }
            } else if (kind == SyncTargetKind.KAFKA) {
                if (project.targetKafkaId() == null) {
                    throw new ConfigPackageException("error.config.import.targetKindInvalid");
                }
            } else if (project.targetDbId() == null
                    && !warnings.contains("warn.config.import.targetMissing")) {
                warnings.add("warn.config.import.targetMissing");
            }
        }
        for (ConfigPackageDtos.EtlBatchDto batch : content.etlBatches()) {
            requireValidCron(batch.cronExpression());
            requirePresent(batch.sourceDbId());
            require(databaseIds, batch.sourceDbId());
            requirePresent(batch.targetDbId());
            requireTarget(batch.targetKind(), batch.targetDbId(), databaseIds, kafkaIds);
        }
        for (ConfigPackageDtos.EtlTaskDto task : content.etlTasks()) {
            requireValidCron(task.cronExpression());
            requirePresent(task.sourceDbId());
            require(databaseIds, task.sourceDbId());
            requirePresent(task.targetDbId());
            requireTarget(task.targetKind(), task.targetDbId(), databaseIds, kafkaIds);
            require(batchIds, task.batchId());
            if (task.targetKind() == null || task.targetKind() == EtlTargetKind.JDBC) {
                DatabaseType targetType = databaseTypes.get(task.targetDbId());
                EtlWriteMode mode = task.writeMode() == null
                        ? EtlWriteMode.OVERWRITE : task.writeMode();
                if (targetType == DatabaseType.IOTDB && mode != EtlWriteMode.APPEND) {
                    // A package can hand-edit a mode the UI/save path refuses; importing
                    // such a task would only create one that fails on every run.
                    throw new ConfigPackageException("error.etl.iotdb.writeMode");
                }
                if (targetType == DatabaseType.TDENGINE && mode == EtlWriteMode.UPSERT) {
                    throw new ConfigPackageException("error.etl.tdengine.upsert");
                }
            }
        }
        for (ConfigPackageDtos.MigrationTaskDto task : content.migrationTasks()) {
            requireValidCron(task.cronExpression());
            requirePresent(task.sourceConnectionId());
            requirePresent(task.targetConnectionId());
            require(migrationIds, task.sourceConnectionId());
            require(migrationIds, task.targetConnectionId());
        }
        if (content.etlWorkflows() != null) {
            for (ConfigPackageDtos.EtlWorkflowDto workflow : content.etlWorkflows()) {
                requireValidCron(workflow.cronExpression());
                Set<Long> nodeIds = new HashSet<>();
                Set<String> nodeNames = new HashSet<>();
                if (workflow.nodes() != null) {
                    for (ConfigPackageDtos.EtlWorkflowNodeDto node : workflow.nodes()) {
                        if (node.id() == null || !nodeIds.add(node.id())) {
                            throw new ConfigPackageException("error.config.import.badFormat");
                        }
                        String nodeName = node.name() == null ? null
                                : node.name().trim().replaceAll("\\s+", " ");
                        if (nodeName != null && (nodeName.length()
                                > com.qqmu.jync.service.etl.EtlWorkflowService.MAX_NODE_NAME
                                || (!nodeName.isEmpty() && !nodeNames.add(
                                        nodeName.toLowerCase(java.util.Locale.ROOT))))) {
                            throw new ConfigPackageException(
                                    "error.config.import.workflowNodeInvalid");
                        }
                        if (node.kindOrDefault()
                                == com.qqmu.jync.model.EtlWorkflowNodeKind.TASK) {
                            requirePresent(node.taskId());
                            require(taskIds, node.taskId());
                        } else if (node.kindOrDefault()
                                == com.qqmu.jync.model.EtlWorkflowNodeKind.SCRIPT
                                || node.kindOrDefault()
                                == com.qqmu.jync.model.EtlWorkflowNodeKind.QUERY
                                || node.kindOrDefault()
                                == com.qqmu.jync.model.EtlWorkflowNodeKind.WAIT_UNTIL) {
                            requirePresent(node.scriptConnectionId());
                            require(databaseIds, node.scriptConnectionId());
                        }
                    }
                }
                if (workflow.edges() != null) {
                    Set<String> edgeKeys = new HashSet<>();
                    Map<Long, List<Long>> adjacency = new HashMap<>();
                    Map<Long, Integer> inDegree = new HashMap<>();
                    for (Long nodeId : nodeIds) {
                        adjacency.put(nodeId, new ArrayList<>());
                        inDegree.put(nodeId, 0);
                    }
                    for (ConfigPackageDtos.EtlWorkflowEdgeDto edge : workflow.edges()) {
                        if (edge.fromNodeId() == null || edge.toNodeId() == null
                                || !nodeIds.contains(edge.fromNodeId())
                                || !nodeIds.contains(edge.toNodeId())) {
                            throw new ConfigPackageException(
                                    "error.config.import.referenceMissing");
                        }
                        if (edge.fromNodeId().equals(edge.toNodeId())) {
                            throw new ConfigPackageException("error.etl.workflow.edge.self");
                        }
                        if (!edgeKeys.add(edge.fromNodeId() + "->" + edge.toNodeId())) {
                            throw new ConfigPackageException("error.etl.workflow.edge.duplicate");
                        }
                        adjacency.get(edge.fromNodeId()).add(edge.toNodeId());
                        inDegree.merge(edge.toNodeId(), 1, Integer::sum);
                    }
                    List<Long> ready = new ArrayList<>();
                    for (Map.Entry<Long, Integer> entry : inDegree.entrySet()) {
                        if (entry.getValue() == 0) {
                            ready.add(entry.getKey());
                        }
                    }
                    int visited = 0;
                    for (int i = 0; i < ready.size(); i++) {
                        visited++;
                        for (Long next : adjacency.get(ready.get(i))) {
                            if (inDegree.merge(next, -1, Integer::sum) == 0) {
                                ready.add(next);
                            }
                        }
                    }
                    if (visited != nodeIds.size()) {
                        throw new ConfigPackageException("error.etl.workflow.cycle");
                    }
                }
            }
        }
    }

    private static void requirePresent(Long id) {
        if (id == null) {
            throw new ConfigPackageException("error.config.import.referenceMissing");
        }
    }

    private static void requireTarget(EtlTargetKind kind, Long id,
                                      Set<Long> databaseIds, Set<Long> kafkaIds) {
        require(kind == EtlTargetKind.KAFKA ? kafkaIds : databaseIds, id);
    }

    /** Imported accounts bypass the UI/API validators, so the package fields are checked here. */
    private static void validateUsers(ConfigPackageReader.Content content) {
        if (content.users() == null) {
            return;
        }
        Set<String> seen = new HashSet<>();
        for (ConfigPackageDtos.AppUserDto user : content.users()) {
            if (user == null || user.username() == null || user.username().isBlank()
                    || user.username().trim().length() > 64
                    || user.role() == null
                    || user.passwordHash() == null || user.passwordHash().isBlank()
                    || !seen.add(user.username().trim().toLowerCase(java.util.Locale.ROOT))) {
                throw new ConfigPackageException("error.config.import.userInvalid");
            }
        }
    }

    /**
     * Validates a cron carried by a package row (or project syncConfig) before anything is
     * written. An enabled row with an invalid expression would otherwise import silently and
     * be left unscheduled when the runtime re-arms.
     */
    private static void requireValidCron(String cron) {
        if (cron == null || cron.isBlank()) {
            return;
        }
        String trimmed = cron.trim();
        if (trimmed.length() > 128 || !CronExpression.isValidExpression(trimmed)) {
            throw new ConfigPackageException("error.config.import.cronInvalid");
        }
    }

    /** Same MQ-source contract ProjectService validates on save/start. */
    private void validateMqSourceConfig(SyncSourceKind sourceKind, String syncConfig) {
        SyncConfig config;
        try {
            config = syncConfig == null || syncConfig.isBlank()
                    ? new SyncConfig()
                    : objectMapper.readValue(syncConfig, SyncConfig.class);
        } catch (RuntimeException e) {
            throw new ConfigPackageException("error.config.import.badFormat");
        }
        String topic = config.getKafkaSourceTopic();
        if (topic == null || topic.isBlank()) {
            throw new ConfigPackageException("error.project.kafkaSource.topic.required");
        }
        try {
            if (sourceKind == SyncSourceKind.ROCKETMQ) {
                com.qqmu.jync.service.kafka.RocketMqTopics.validate(topic.trim());
            } else {
                com.qqmu.jync.service.kafka.KafkaTopics.validate(topic.trim());
            }
        } catch (IllegalArgumentException e) {
            throw new ConfigPackageException("error.project.kafkaSource.topic.invalid");
        }
        // Import strips the exported consumer group before saving (a new installation
        // must not join the source group), so no group validation belongs here.
        if ((config.getFanoutTargetDbIds() != null && !config.getFanoutTargetDbIds().isEmpty())
                || (config.getFanoutKafkaTargetIds() != null
                    && !config.getFanoutKafkaTargetIds().isEmpty())) {
            throw new ConfigPackageException("error.project.fanout.requires.binlog");
        }
        String offset = config.getKafkaSourceOffsetReset();
        if (offset != null && !offset.isBlank()
                && !"EARLIEST".equalsIgnoreCase(offset.trim())
                && !"LATEST".equalsIgnoreCase(offset.trim())) {
            throw new ConfigPackageException("error.project.kafkaSource.offset.invalid");
        }
        if (sourceKind == SyncSourceKind.ROCKETMQ) {
            try {
                com.qqmu.jync.service.kafka.RocketMqTopics.validateTags(
                        config.getKafkaSourceTags());
            } catch (IllegalArgumentException e) {
                throw new ConfigPackageException("error.project.mqSource.tags.invalid");
            }
        }
    }

    /** Same Redis projection contract checks the settings page and runtime apply. */
    private void validateRedisProjectionConfig(String syncConfig) {
        SyncConfig config;
        try {
            config = syncConfig == null || syncConfig.isBlank()
                    ? new SyncConfig()
                    : objectMapper.readValue(syncConfig, SyncConfig.class);
        } catch (RuntimeException e) {
            throw new ConfigPackageException("error.config.import.badFormat");
        }
        com.qqmu.jync.dto.RedisProjectionConfig projection = config.getRedisProjection();
        if (projection == null) {
            return;
        }
        if (projection.getFieldNamingStrategy() == null) {
            projection.setFieldNamingStrategy(
                    com.qqmu.jync.service.projection.redis.RedisFieldNamingStrategy.NONE);
        }
        try {
            projection.setFieldMappings(com.qqmu.jync.service.projection.redis
                    .RedisProjectionPolicy.normalizeFieldMappings(
                            projection.getFieldMappings()));
        } catch (IllegalArgumentException e) {
            throw new ConfigPackageException(e.getMessage());
        }
        if (com.qqmu.jync.service.projection.redis.RedisProjectionPolicy
                .hasScanPatternCharacters(projection.getKeyPrefix())) {
            throw new ConfigPackageException("error.project.redis.prefixGlob");
        }
        if (projection.getTtlSeconds() < 0) {
            throw new ConfigPackageException("error.project.redis.ttl.invalid");
        }
        if (projection.getMaxValueBytes()
                        < com.qqmu.jync.service.projection.redis.RedisProjectionPolicy
                                .MIN_MAX_VALUE_BYTES
                || projection.getMaxValueBytes()
                        > com.qqmu.jync.service.projection.redis.RedisProjectionPolicy
                                .MAX_MAX_VALUE_BYTES) {
            throw new ConfigPackageException(
                    "error.project.redis.maxValueBytes.invalid");
        }
        if (projection.getMaxCommandsPerTransaction() <= 0) {
            throw new ConfigPackageException("error.project.redis.maxCommands.invalid");
        }
    }

    private void validateProjectCron(String syncConfig) {
        if (syncConfig == null || syncConfig.isBlank()) {
            return;
        }
        try {
            JsonNode root = objectMapper.readTree(syncConfig);
            JsonNode cron = root == null ? null : root.get("cronExpression");
            if (cron != null && !cron.isNull()) {
                if (!cron.isTextual()) {
                    throw new ConfigPackageException("error.config.import.cronInvalid");
                }
                requireValidCron(cron.asText());
            }
        } catch (ConfigPackageException e) {
            throw e;
        } catch (RuntimeException ignored) {
            // A malformed syncConfig is not this validation's concern; other checks / the
            // importer surface it where the config is parsed.
        }
    }

    /**
     * A package can be hand-edited between export and import; require the same fields and
     * bounds the editor's save path requires, so a broken node is refused here instead of
     * failing at run time with a driver-level message — or importing a value the editor
     * would refuse on the next save, which would make the workflow uneditable through the UI.
     */
    private static void validateBuiltInNode(
            com.qqmu.jync.model.EtlWorkflowNodeKind kind,
            ConfigPackageDtos.EtlWorkflowNodeDto node,
            com.qqmu.jync.model.DatabaseType dialect) {
        boolean invalid = switch (kind) {
            // 500 matches the condition_expr column; the editor input caps it the same way.
            case CONDITION -> blank(node.conditionExpr())
                    || node.conditionExpr().length() > 500
                    || !validCondition(node);
            case SCRIPT -> node.scriptConnectionId() == null
                    || blank(node.scriptSql())
                    || node.scriptSql().length() > 100_000;
            case QUERY -> node.scriptConnectionId() == null
                    || blank(node.scriptSql())
                    || node.scriptSql().length() > 100_000
                    || !com.qqmu.jync.service.etl.EtlWorkflowNodeActions
                            .isReadOnlyQuery(node.scriptSql(), dialect)
                    || (node.queryOutputName() != null && !node.queryOutputName().isBlank()
                        && !node.queryOutputName().matches("[A-Za-z_][A-Za-z0-9_]{0,63}"));
            case WAIT -> node.delaySeconds() == null
                    || node.delaySeconds() < 1 || node.delaySeconds() > 86_400;
            case WAIT_UNTIL -> node.scriptConnectionId() == null
                    || blank(node.scriptSql())
                    || node.scriptSql().length() > 100_000
                    || !com.qqmu.jync.service.etl.EtlWorkflowNodeActions
                            .isReadOnlyQuery(node.scriptSql(), dialect)
                    || blank(node.conditionExpr())
                    || node.conditionExpr().length() > 500
                    || !validCondition(node)
                    || node.delaySeconds() == null
                    || node.delaySeconds() < 1 || node.delaySeconds() > 86_400
                    || node.timeoutSeconds() == null
                    || node.timeoutSeconds() < 1 || node.timeoutSeconds() > 86_400;
            case HTTP -> !validHttpUrl(node.httpUrl())
                    || !com.qqmu.jync.service.etl.EtlWorkflowService
                            .isAllowedHttpMethod(node.httpMethod())
                    || node.httpBody() != null && node.httpBody().length() > 100_000
                    || node.httpExpectStatus() != null && !node.httpExpectStatus().isBlank()
                        && !node.httpExpectStatus().trim().matches("\\d{3}(,\\d{3})*")
                    || (blank(node.httpExtractName()) != blank(node.httpExtractPath()))
                    || (!blank(node.httpExtractName())
                        && !node.httpExtractName().matches("[A-Za-z_][A-Za-z0-9_]{0,63}"))
                    || (node.httpExtractPath() != null
                        && node.httpExtractPath().length() > 256)
                    || (node.httpAssertPath() != null
                        && node.httpAssertPath().length() > 256)
                    || (node.httpAssertValue() != null
                        && node.httpAssertValue().length() > 512);
            case SET_VAR -> node.variableName() == null
                    || !node.variableName().matches("[A-Za-z_][A-Za-z0-9_]{0,63}")
                    || node.variableValue() == null
                    || node.variableValue().isBlank()
                    || node.variableValue().length() > 4_000;
            case NOTIFY -> blank(node.notifyMessage())
                    || node.notifyMessage().length() > 4_000
                    || (node.notifyFormat() != null && !node.notifyFormat().isBlank()
                        && !java.util.Set.of("AUTO", "GENERIC", "WE_COM", "DING_TALK", "FEISHU")
                            .contains(node.notifyFormat().trim().toUpperCase(
                                    java.util.Locale.ROOT)))
                    || (node.notifyChannel() != null && !node.notifyChannel().isBlank()
                        && !java.util.Set.of("WEBHOOK", "EMAIL")
                            .contains(node.notifyChannel().trim().toUpperCase(
                                    java.util.Locale.ROOT)));
            default -> false;
        };
        if (invalid) {
            throw new ConfigPackageException("error.config.import.workflowNodeInvalid");
        }
    }

    private static boolean validHttpUrl(String url) {
        if (blank(url)) {
            return false;
        }
        String trimmed = url.trim();
        if (trimmed.length() > 2048) {
            return false;
        }
        try {
            java.net.URI uri = java.net.URI.create(
                    com.qqmu.jync.service.etl.EtlWorkflowService
                            .sampleUrlForValidation(trimmed));
            String scheme = uri.getScheme() == null ? ""
                    : uri.getScheme().toLowerCase(java.util.Locale.ROOT);
            return ("http".equals(scheme) || "https".equals(scheme))
                    && uri.getHost() != null && !uri.getHost().isBlank();
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static boolean validCondition(ConfigPackageDtos.EtlWorkflowNodeDto node) {
        try {
            com.qqmu.jync.service.etl.WorkflowCondition.validate(node.conditionExpr());
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static boolean blank(String value) {
        return value == null || value.isBlank();
    }

    private static void require(Set<Long> known, Long id) {
        if (id != null && !known.contains(id)) {
            throw new ConfigPackageException("error.config.import.referenceMissing");
        }
    }

    private static <T> void requireUniqueIds(List<T> items,
                                             java.util.function.Function<T, Long> id) {
        Set<Long> seen = new HashSet<>();
        for (T item : items) {
            if (!seen.add(id.apply(item))) {
                throw new ConfigPackageException("error.config.import.badFormat");
            }
        }
    }

    private static <T> Set<Long> ids(List<T> items, java.util.function.Function<T, Long> id) {
        Set<Long> ids = new HashSet<>();
        for (T item : items) {
            ids.add(id.apply(item));
        }
        return ids;
    }

    /**
     * Target connection ids inside the project's sync JSON are not project columns, so the
     * normal source/target remap above does not touch them. A fan-out project imported into
     * an installation with different connection ids would otherwise point at unrelated (or
     * missing) targets.
     */
    private String stripKafkaSourceGroup(String syncConfig) {
        if (syncConfig == null || syncConfig.isBlank()) {
            return syncConfig;
        }
        try {
            tools.jackson.databind.JsonNode root = objectMapper.readTree(syncConfig);
            if (root instanceof tools.jackson.databind.node.ObjectNode object
                    && object.hasNonNull("kafkaSourceConsumerGroup")) {
                object.remove("kafkaSourceConsumerGroup");
                return objectMapper.writeValueAsString(object);
            }
            return syncConfig;
        } catch (RuntimeException e) {
            return syncConfig;
        }
    }

    private String remapFanoutTargets(String syncConfig, Map<Long, Long> databaseIds,
                                     Map<Long, Long> redisIds, Map<Long, Long> kafkaIds) {
        if (syncConfig == null || syncConfig.isBlank()) {
            return syncConfig;
        }
        try {
            tools.jackson.databind.JsonNode root = objectMapper.readTree(syncConfig);
            if (!(root instanceof tools.jackson.databind.node.ObjectNode object)) {
                return syncConfig;
            }
            boolean changed = false;
            tools.jackson.databind.JsonNode fanout = root.get("fanoutTargetDbIds");
            if (fanout != null && fanout.isArray() && !fanout.isEmpty()) {
                tools.jackson.databind.node.ArrayNode mapped =
                        objectMapper.createArrayNode();
                for (tools.jackson.databind.JsonNode id : fanout) {
                    mapped.add(map(databaseIds, id.asLong()));
                }
                object.set("fanoutTargetDbIds", mapped);
                changed = true;
            }
            tools.jackson.databind.JsonNode kafkaFanout = root.get("fanoutKafkaTargetIds");
            if (kafkaFanout != null && kafkaFanout.isArray() && !kafkaFanout.isEmpty()) {
                tools.jackson.databind.node.ArrayNode mapped =
                        objectMapper.createArrayNode();
                for (tools.jackson.databind.JsonNode id : kafkaFanout) {
                    mapped.add(map(kafkaIds, id.asLong()));
                }
                object.set("fanoutKafkaTargetIds", mapped);
                changed = true;
            }
            // The Redis event transport stores a Redis *target* id, a different id space
            // from database connections. Left as-is it would point at the exporting
            // installation's target — a missing one (start refuses) or an unrelated one.
            tools.jackson.databind.JsonNode redis = root.get("fanoutRedisTargetId");
            if (redis != null && !redis.isNull()) {
                object.put("fanoutRedisTargetId", map(redisIds, redis.asLong()));
                changed = true;
            }
            return changed ? objectMapper.writeValueAsString(root) : syncConfig;
        } catch (ConfigPackageException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new ConfigPackageException("error.config.import.referenceMissing");
        }
    }

    private static Long map(Map<Long, Long> ids, Long oldId) {
        if (oldId == null) {
            return null;
        }
        Long mapped = ids.get(oldId);
        if (mapped == null) {
            throw new ConfigPackageException("error.config.import.referenceMissing");
        }
        return mapped;
    }

    private Secrets translateAll(ConfigPackageReader.Content content) {
        ConfigPackageDtos.SourceCrypto source = content.meta().sourceCrypto();
        String sourcePassword = source == null ? null : source.password();
        String sourceSalt = source == null ? null : source.salt();
        Secrets secrets = new Secrets();
        for (ConfigPackageDtos.DatabaseConfigDto dto : content.databaseConfigs()) {
            secrets.databasePassword.put(dto.id(),
                    translator.toTargetKey(dto.password(), sourcePassword, sourceSalt));
            secrets.databaseMinerPassword.put(dto.id(),
                    translator.toTargetKey(dto.minerPassword(), sourcePassword, sourceSalt));
        }
        for (ConfigPackageDtos.RedisTargetDto dto : content.redisTargets()) {
            secrets.redisPassword.put(dto.id(),
                    translator.toTargetKey(dto.passwordEnc(), sourcePassword, sourceSalt));
        }
        for (ConfigPackageDtos.KafkaTargetDto dto : content.kafkaTargets()) {
            secrets.kafkaPassword.put(dto.id(),
                    translator.toTargetKey(dto.passwordEnc(), sourcePassword, sourceSalt));
            secrets.kafkaSecretKey.put(dto.id(),
                    translator.toTargetKey(dto.secretKeyEnc(), sourcePassword, sourceSalt));
            secrets.kafkaTruststorePassword.put(dto.id(),
                    translator.toTargetKey(dto.sslTruststorePasswordEnc(),
                            sourcePassword, sourceSalt));
            secrets.kafkaKeystorePassword.put(dto.id(),
                    translator.toTargetKey(dto.sslKeystorePasswordEnc(),
                            sourcePassword, sourceSalt));
            secrets.kafkaKeyPassword.put(dto.id(),
                    translator.toTargetKey(dto.sslKeyPasswordEnc(),
                            sourcePassword, sourceSalt));
        }
        for (ConfigPackageDtos.MigrationConnectionDto dto : content.migrationConnections()) {
            secrets.migrationPassword.put(dto.id(),
                    translator.toTargetKey(dto.passwordEnc(), sourcePassword, sourceSalt));
            secrets.migrationApiKey.put(dto.id(),
                    translator.toTargetKey(dto.apiKeyEnc(), sourcePassword, sourceSalt));
        }
        for (ConfigPackageDtos.AiProviderDto dto : content.aiProviders()) {
            secrets.aiApiKey.put(dto.id(),
                    translator.toTargetKey(dto.apiKey(), sourcePassword, sourceSalt));
        }
        secrets.alertWebhook = translator.toTargetKey(content.alertConfig().webhookUrl(),
                sourcePassword, sourceSalt);
        secrets.alertWebhookSignSecret = translator.toTargetKey(
                content.alertConfig().webhookSignSecret(), sourcePassword, sourceSalt);
        // Same credential rule as the webhook: the SMTP password travels as ciphertext under
        // the package's key and is re-encrypted under this instance's before it can be used.
        secrets.alertSmtpPassword = translator.toTargetKey(
                content.alertConfig().smtpPassword(), sourcePassword, sourceSalt);
        secrets.oaSecret = translator.toTargetKey(content.oaAuthConfig().secretHeaderValue(),
                sourcePassword, sourceSalt);
        return secrets;
    }

    private void saveScheduledReports(List<ConfigPackageDtos.ScheduledReportDto> dtos,
                                      Map<Long, Long> projectIds, Map<Long, Long> taskIds,
                                      Map<Long, Long> batchIds, Map<Long, Long> workflowIds) {
        if (dtos == null || dtos.isEmpty()) {
            return;
        }
        for (ConfigPackageDtos.ScheduledReportDto dto : dtos) {
            String scope = dto.scopeType() == null ? "ALL"
                    : dto.scopeType().trim().toUpperCase(java.util.Locale.ROOT);
            Long scopeId;
            if ("ALL".equals(scope)) {
                scopeId = null;
            } else {
                Long mapped = switch (scope) {
                    case "PROJECT" -> map(projectIds, dto.scopeId());
                    case "ETL_TASK" -> map(taskIds, dto.scopeId());
                    case "ETL_BATCH" -> map(batchIds, dto.scopeId());
                    case "ETL_WORKFLOW" -> map(workflowIds, dto.scopeId());
                    default -> null;
                };
                if (mapped == null) {
                    throw new ConfigPackageException("error.config.import.referenceMissing");
                }
                scopeId = mapped;
            }
            ScheduledReportForm form = new ScheduledReportForm();
            form.setName(dto.name());
            form.setDescription(dto.description());
            form.setEnabled(Boolean.TRUE.equals(dto.enabled()));
            form.setPeriod(dto.period());
            form.setSendTime(dto.sendTime());
            form.setWeekday(dto.weekday());
            form.setMonthDay(dto.monthDay());
            form.setZone(dto.zone());
            form.setScopeType(scope);
            form.setScopeId(scopeId);
            form.setWebhookEnabled(Boolean.TRUE.equals(dto.webhookEnabled()));
            form.setEmailEnabled(Boolean.TRUE.equals(dto.emailEnabled()));
            form.setAiEnabled(Boolean.TRUE.equals(dto.aiEnabled()));
            form.setMessageTemplate(dto.messageTemplate());
            form.setIncludeSync(!Boolean.FALSE.equals(dto.includeSync()));
            form.setIncludeEtl(!Boolean.FALSE.equals(dto.includeEtl()));
            form.setIncludeAlerts(!Boolean.FALSE.equals(dto.includeAlerts()));
            try {
                scheduledReportService.save(form);
            } catch (IllegalArgumentException e) {
                throw new ConfigPackageException("error.config.import.scheduledReportInvalid");
            }
        }
    }

    private void saveAlertConfig(ConfigPackageDtos.AlertConfigDto dto, String webhook,
                                 String webhookSignSecret, String smtpPassword) {
        AlertConfig config = alertConfig.findById(SINGLETON_ID).orElseGet(() -> {
            // The singleton's id is assigned by hand; there is no sequence to generate it.
            AlertConfig fresh = new AlertConfig();
            fresh.setId(SINGLETON_ID);
            return fresh;
        });
        config.setEnabled(dto.enabled());
        config.setWebhookUrl(webhook);
        config.setWebhookSignSecret(webhookSignSecret);
        config.setWebhookMessageTemplate(dto.webhookMessageTemplate());
        config.setCompletionEvents(dto.completionEvents());
        config.setFormat(dto.format());
        config.setCategories(dto.categories());
        config.setCooldownMinutes(dto.cooldownMinutes());
        config.setLanguage(dto.language());
        config.setEmailEnabled(dto.emailEnabled());
        config.setSmtpHost(dto.smtpHost());
        config.setSmtpPort(dto.smtpPort());
        config.setSmtpSecurity(dto.smtpSecurity());
        config.setSmtpUsername(dto.smtpUsername());
        config.setSmtpPassword(smtpPassword);
        config.setEmailFrom(dto.emailFrom());
        config.setEmailRecipients(dto.emailRecipients());
        // The import writes through the repository, bypassing AlertConfigService.save, so the
        // page's rules are applied here instead. The key is all the page learns: the values in
        // the package (including the webhook) must not reach a view or a log.
        try {
            alertConfigService.validateImported(config);
        } catch (IllegalArgumentException e) {
            throw new ConfigPackageException("error.config.import.alertInvalid");
        }
        alertConfig.save(config);
    }

    private void saveOaAuthConfig(ConfigPackageDtos.OaAuthConfigDto dto, String secret) {
        OaAuthConfig config = oaAuthConfig.findById(SINGLETON_ID).orElseGet(() -> {
            OaAuthConfig fresh = new OaAuthConfig();
            fresh.setId(SINGLETON_ID);
            return fresh;
        });
        config.setEnabled(dto.enabled());
        config.setMode(dto.mode());
        config.setAdminUsers(dto.adminUsers());
        config.setOpsUsers(dto.opsUsers());
        config.setLoginEntryUrl(dto.loginEntryUrl());
        config.setLogoutRedirectUrl(dto.logoutRedirectUrl());
        config.setLocalLoginEnabled(dto.localLoginEnabled());
        config.setUserHeader(dto.userHeader());
        config.setAdminHeader(dto.adminHeader());
        config.setSecretHeaderName(dto.secretHeaderName());
        config.setSecretHeaderValue(secret);
        config.setValidateUrl(dto.validateUrl());
        config.setValidateMethod(dto.validateMethod());
        config.setTicketParam(dto.ticketParam());
        config.setLoginUrl(dto.loginUrl());
        config.setRequestFormat(dto.requestFormat());
        config.setUsernameField(dto.usernameField());
        config.setPasswordField(dto.passwordField());
        config.setSuccessField(dto.successField());
        config.setSuccessValue(dto.successValue());
        config.setUserField(dto.userField());
        config.setAdminField(dto.adminField());
        config.setAdminValue(dto.adminValue());
        config.setTimeoutMs(dto.timeoutMs());
        config.setAllowInsecureHttp(dto.allowInsecureHttp());
        try {
            oaAuthConfigService.validateImported(config);
        } catch (IllegalArgumentException e) {
            // Same reasoning as the alert row: the specific message key stays behind; the
            // package's URLs and header names never reach the flash.
            throw new ConfigPackageException("error.config.import.oaInvalid");
        }
        oaAuthConfig.save(config);
    }

    /** Returns {@code [inserted, kept]}. */
    private int[] mergeUsers(List<ConfigPackageDtos.AppUserDto> packageUsers) {
        int inserted = 0;
        int kept = 0;
        for (ConfigPackageDtos.AppUserDto dto : packageUsers) {
            Optional<AppUser> existing = users.findByUsername(dto.username());
            if (existing.isPresent()) {
                // The target's credentials win: the package's hash would sign in with a password
                // the person running the import may not even know.
                kept++;
                continue;
            }
            AppUser user = new AppUser();
            user.setUsername(dto.username());
            user.setPasswordHash(dto.passwordHash());
            // 导入即视为"此刻设定"：开了轮换时，导入账号不该在首登就被判过期——
            // 包里的哈希是导出方当时有效的口令，时间戳从导入时刻起算。
            user.setPasswordChangedAt(java.time.Instant.now());
            user.setRole(dto.role());
            users.save(user);
            inserted++;
        }
        if (users.countByRole(UserRole.ADMIN) == 0) {
            throw new ConfigPackageException("error.config.import.noAdmin");
        }
        return new int[] {inserted, kept};
    }

    /** Returns {@code [settingsWritten, httpsReset ? 1 : 0]}. */
    private int[] saveSystemSettings(List<ConfigPackageDtos.SystemSettingDto> settings,
                                     boolean requestSecure, List<String> warnings) {
        int written = 0;
        boolean httpsReset = false;
        for (ConfigPackageDtos.SystemSettingDto dto : settings) {
            if (dto.key() == null || dto.key().isBlank()) {
                continue;
            }
            // Machine state, not configuration: a package must not reset this installation's
            // one-time markers (e.g. the seeded local ops account) to another install's values.
            if (dto.key().startsWith("seed.") || dto.key().startsWith("ai.digest.")) {
                continue;
            }
            // Robot credentials are encrypted with the source deployment's key and are not
            // re-encrypted by the importer; they must be re-entered on the target page.
            if (dto.key().equals("ai.bridge.app-secret")
                    || dto.key().equals("ai.feishu-bridge.app-secret")
                    || dto.key().equals("ai.feishu-bridge.verification-token")
                    || dto.key().equals("ai.feishu-bridge.encrypt-key")) {
                continue;
            }
            String value = dto.value();
            if (REQUIRE_HTTPS.equals(dto.key()) && truthy(value) && !requestSecure) {
                // Restoring "must use HTTPS" while the very request carrying it arrived in the
                // clear would lock the administrator out of the page they are standing on.
                value = "false";
                httpsReset = true;
                if (!warnings.contains("warn.config.import.httpsReset")) {
                    warnings.add("warn.config.import.httpsReset");
                }
            }
            SystemSetting setting = systemSettings.findById(dto.key())
                    .orElseGet(() -> {
                        SystemSetting fresh = new SystemSetting();
                        fresh.setKey(dto.key());
                        return fresh;
                    });
            setting.setValue(value);
            setting.setUpdatedAt(Instant.now());
            systemSettings.save(setting);
            written++;
        }
        return new int[] {written, httpsReset ? 1 : 0};
    }

    /**
     * Restores the runtime state rows. A row whose project or task is not in the package is
     * skipped rather than aborting: the state is a cache of progress, and one orphan does not
     * justify refusing the configuration the operator actually came for.
     */
    private void importState(ConfigPackageDtos.State state,
                             Map<Long, Long> projectIds,
                             Map<Long, Long> taskIds,
                             Map<Long, String> projectSyncConfigs) {
        for (ConfigPackageDtos.SyncProgressDto dto : state.syncProgress()) {
            Long projectId = projectIds.get(dto.projectId());
            if (projectId == null) {
                continue;
            }
            SyncProgress progress = new SyncProgress();
            progress.setProjectId(projectId);
            progress.setObjectType(dto.objectType());
            progress.setObjectName(dto.objectName());
            progress.setLastSyncValue(dto.lastSyncValue());
            progress.setCursorColumn(dto.cursorColumn());
            progress.setCursorStrategy(dto.cursorStrategy());
            progress.setResumableLoad(dto.resumableLoad());
            progress.setInitialLoadDone(dto.initialLoadDone());
            // Without this marker a restored row whose cursor column is all NULL looks
            // "never loaded": keyed tables reload every poll and keyless ones fail every
            // cycle once the target holds the seeded rows.
            progress.setFullLoadWithoutCursor(Boolean.TRUE.equals(dto.fullLoadWithoutCursor()));
            progress.setRowsSyncedTotal(dto.rowsSyncedTotal());
            progress.setLastSyncTime(dto.lastSyncTime());
            progress.setFullLoadTotalRows(dto.fullLoadTotalRows());
            progress.setFullLoadCompletedAt(dto.fullLoadCompletedAt());
            syncProgress.save(progress);
        }
        for (ConfigPackageDtos.CdcPositionDto dto : state.cdcPositions()) {
            Long projectId = projectIds.get(dto.projectId());
            if (projectId == null) {
                continue;
            }
            CdcPosition position = new CdcPosition();
            position.setProjectId(projectId);
            position.setBinlogFile(dto.binlogFile());
            position.setBinlogPos(dto.binlogPos());
            position.setGtidSet(dto.gtidSet());
            position.setServerId(dto.serverId());
            position.setScn(dto.scn());
            position.setLsn(dto.lsn());
            position.setSchemaSignatures(dto.schemaSignatures());
            position.setProjectionSignature(dto.projectionSignature());
            // Without this the restored position looks like a crashed mid-baseline row and the
            // consumer re-runs the whole full load, writing every row a second time.
            position.setBaselineDone(Boolean.TRUE.equals(dto.baselineDone())
                    && keepsRestoredBaselineFlag(dto.projectId(), projectId,
                            captureStrategyOf(projectSyncConfigs.get(dto.projectId()))));
            if (Boolean.TRUE.equals(position.isBaselineDone())) {
                position.setExternalBaselineTables(dto.externalBaselineTables());
                // Keep the baseline scope and per-table replay floors: losing them makes a
                // restored MySQL project re-derive coverage from progress rows and replay
                // pre-baseline DDL/rows for tables that received a targeted baseline.
                position.setBaselineTables(dto.baselineTables());
                position.setBaselineTableAnchors(dto.baselineTableAnchors());
            }
            cdcPositions.save(position);
        }
        for (ConfigPackageDtos.MetadataSnapshotDto dto : state.metadataSnapshots()) {
            Long projectId = projectIds.get(dto.projectId());
            if (projectId == null) {
                continue;
            }
            MetadataSnapshot snapshot = new MetadataSnapshot();
            snapshot.setProjectId(projectId);
            snapshot.setObjectType(dto.objectType());
            snapshot.setObjectName(dto.objectName());
            snapshot.setSnapshotJson(dto.snapshotJson());
            snapshot.setContentHash(dto.contentHash());
            metadataSnapshots.save(snapshot);
        }
        for (ConfigPackageDtos.EtlCheckpointDto dto : state.etlCheckpoints()) {
            Long taskId = taskIds.get(dto.taskId());
            if (taskId == null) {
                continue;
            }
            EtlCheckpoint checkpoint = new EtlCheckpoint();
            checkpoint.setTaskId(taskId);
            checkpoint.setKeyType(dto.keyType());
            checkpoint.setKeyValue(dto.keyValue());
            etlCheckpoints.save(checkpoint);
        }
        for (ConfigPackageDtos.AlertStateDto dto : state.alertStates()) {
            AlertState alertState = new AlertState();
            alertState.setCategory(dto.category());
            Long projectId = dto.projectId();
            // Project 0 is "no project" (connection health) and stays 0; any other id has to
            // point at a restored project or the row is meaningless here.
            if (projectId != null && projectId != 0L) {
                projectId = projectIds.get(projectId);
                if (projectId == null) {
                    continue;
                }
            }
            alertState.setProjectId(projectId == null ? 0L : projectId);
            alertState.setObjectKey(dto.objectKey());
            alertState.setSubject(dto.subject());
            alertState.setActive(dto.active());
            alertState.setFirstSeenAt(dto.firstSeenAt());
            alertState.setLastNotifiedAt(dto.lastNotifiedAt());
            alertState.setLastEventAt(dto.lastEventAt());
            alertStates.save(alertState);
        }
    }

    /**
     * Whether a restored CDC position may keep its "baseline complete" flag.
     *
     * <p>Most positions are plain source coordinates — a binlog file/offset, an SCN, an LSN —
     * and mean the same thing on every instance. PostgreSQL's replication slot and YStream's
     * service are named after the project id ({@code prefix + id}), so when the import
     * renumbers the project the consumer asks the source for a resource name that has never
     * existed there. PostgreSQL treats a missing slot at a committed LSN as a purged stream
     * and parks the project until a human rebuilds the baseline; dropping the flag makes the
     * consumer create the fresh slot and run the baseline itself. YStream usually rebuilds on
     * its own, but the flag is dropped there too: an adopted service says nothing about a
     * position that arrived in a package. When the id is unchanged the resource name still
     * matches, so a genuine restart keeps resuming instead of paying for a full load.
     */
    static boolean keepsRestoredBaselineFlag(Long exportedProjectId, Long importedProjectId,
                                             CaptureStrategy strategy) {
        if (exportedProjectId == null || exportedProjectId.equals(importedProjectId)) {
            return true;
        }
        return strategy != CaptureStrategy.PG_LOGICAL_CDC
                && strategy != CaptureStrategy.YSTREAM_CDC;
    }

    /**
     * The project's capture strategy, read the way the runtime reads it: an absent or
     * unparseable config falls back to defaults, which is the polling path.
     */
    private CaptureStrategy captureStrategyOf(String syncConfig) {
        if (syncConfig == null || syncConfig.isBlank()) {
            return CaptureStrategy.POLLING;
        }
        try {
            return objectMapper.readValue(syncConfig, SyncConfig.class)
                    .getCaptureStrategyOrDefault();
        } catch (Exception e) {
            return CaptureStrategy.POLLING;
        }
    }

    /** Translation of every encrypted field, keyed by the package's own row ids. */
    private static final class Secrets {
        private final Map<Long, String> databasePassword = new HashMap<>();
        private final Map<Long, String> databaseMinerPassword = new HashMap<>();
        private final Map<Long, String> redisPassword = new HashMap<>();
        private final Map<Long, String> kafkaPassword = new HashMap<>();
        private final Map<Long, String> kafkaSecretKey = new HashMap<>();
        private final Map<Long, String> kafkaTruststorePassword = new HashMap<>();
        private final Map<Long, String> kafkaKeystorePassword = new HashMap<>();
        private final Map<Long, String> kafkaKeyPassword = new HashMap<>();
        private final Map<Long, String> migrationPassword = new HashMap<>();
        private final Map<Long, String> migrationApiKey = new HashMap<>();
        private final Map<Long, String> aiApiKey = new HashMap<>();
        private String alertWebhook;
        private String alertWebhookSignSecret;
        private String alertSmtpPassword;
        private String oaSecret;
    }

    /**
     * The value of an ETL workflow switch after this package is applied: a setting carried
     * by the package wins over the target's current value, matching saveSystemSettings'
     * later write. Without this, importing a package that enables HTTP/SCRIPT nodes while
     * the target instance currently has them off would reject the package halfway through.
     */
    private static boolean importedWorkflowSwitch(
            List<ConfigPackageDtos.SystemSettingDto> settings, String key,
            boolean fallback) {
        if (settings == null) {
            return fallback;
        }
        for (ConfigPackageDtos.SystemSettingDto dto : settings) {
            if (dto != null && key.equals(dto.key())) {
                String value = dto.value();
                if (value == null || value.isBlank()) {
                    return fallback;
                }
                String normalized = value.trim().toLowerCase(java.util.Locale.ROOT);
                if (normalized.equals("true") || normalized.equals("false")) {
                    return Boolean.parseBoolean(normalized);
                }
                return fallback;
            }
        }
        return fallback;
    }

    private static boolean truthy(String value) {
        if (value == null) {
            return false;
        }
        String normalized = value.trim().toLowerCase(java.util.Locale.ROOT);
        return normalized.equals("true") || normalized.equals("on")
                || normalized.equals("yes") || normalized.equals("1");
    }
}
