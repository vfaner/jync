package com.qqmu.jync.service.config;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.info.BuildProperties;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.cfg.DateTimeFeature;
import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.config.ConfigPackageDtos;
import com.qqmu.jync.model.AiProvider;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlCheckpoint;
import com.qqmu.jync.model.EtlTask;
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
import com.qqmu.jync.model.SystemSetting;
import com.qqmu.jync.repository.AiProviderRepository;
import com.qqmu.jync.repository.AlertConfigRepository;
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
import com.qqmu.jync.repository.ScheduledReportRepository;
import com.qqmu.jync.repository.SyncProgressRepository;
import com.qqmu.jync.repository.SystemSettingRepository;
import com.qqmu.jync.repository.AlertStateRepository;
import com.qqmu.jync.model.AlertState;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Builds a {@code .jync} package: a passphrase-sealed zip of the configuration tables.
 *
 * <p>A logical export rather than a SQL dump — the JSON is written and read by this application,
 * so the package moves between H2, MySQL, PostgreSQL and Oracle without a dialect in sight.
 *
 * <p>The whole read runs in one read-only transaction so the collections are a consistent
 * snapshot; serialization and encryption run outside it so a slow KDF does not hold a connection
 * open.
 */
@Service
public class ConfigExportService {

    /** Both singleton configuration rows are created with this id; there is no sequence. */
    private static final long SINGLETON_ID = 1L;

    /** What the caller writes to the browser, plus the figures the audit entry records. */
    public record ConfigPackage(byte[] bytes,
                                String filename,
                                int entryCount,
                                int databases,
                                int redisTargets,
                                int kafkaTargets,
                                int migrationConnections,
                                int projects,
                                int etlBatches,
                                int etlTasks,
                                int migrationTasks,
                                int aiProviders,
                                int users,
                                int systemSettings,
                                boolean includeState) {
    }

    private static final DateTimeFormatter FILENAME_STAMP =
            DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneId.systemDefault());

    private final TransactionTemplate readOnly;
    private final ObjectMapper json;
    private final ConfigPackageWriter writer;
    private final ConfigPackageCrypto packageCrypto;
    private final SyncProperties syncProperties;
    private final CryptoUtil cryptoUtil;
    private final ObjectProvider<BuildProperties> buildProperties;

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
    private final OaAuthConfigRepository oaAuthConfig;
    private final AppUserRepository users;
    private final SystemSettingRepository systemSettings;
    private final SyncProgressRepository syncProgress;
    private final CdcPositionRepository cdcPositions;
    private final MetadataSnapshotRepository metadataSnapshots;
    private final EtlCheckpointRepository etlCheckpoints;
    private final AlertStateRepository alertStates;
    private final ScheduledReportRepository scheduledReports;

    public ConfigExportService(PlatformTransactionManager transactionManager,
                               ObjectMapper objectMapper,
                               ConfigPackageWriter writer,
                               ConfigPackageCrypto packageCrypto,
                               SyncProperties syncProperties,
                               CryptoUtil cryptoUtil,
                               ObjectProvider<BuildProperties> buildProperties,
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
                               OaAuthConfigRepository oaAuthConfig,
                               AppUserRepository users,
                               SystemSettingRepository systemSettings,
                               SyncProgressRepository syncProgress,
                               CdcPositionRepository cdcPositions,
                               MetadataSnapshotRepository metadataSnapshots,
                               EtlCheckpointRepository etlCheckpoints,
                               AlertStateRepository alertStates,
                               ScheduledReportRepository scheduledReports) {
        this.readOnly = new TransactionTemplate(transactionManager);
        this.readOnly.setReadOnly(true);
        // The package format promises a readable ISO timestamp; the application's own mapper
        // writes epoch values for the pages' JavaScript.
        this.json = objectMapper.rebuild()
                .disable(DateTimeFeature.WRITE_DATES_AS_TIMESTAMPS)
                .build();
        this.writer = writer;
        this.packageCrypto = packageCrypto;
        this.syncProperties = syncProperties;
        this.cryptoUtil = cryptoUtil;
        this.buildProperties = buildProperties;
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
        this.oaAuthConfig = oaAuthConfig;
        this.users = users;
        this.systemSettings = systemSettings;
        this.syncProgress = syncProgress;
        this.cdcPositions = cdcPositions;
        this.metadataSnapshots = metadataSnapshots;
        this.etlCheckpoints = etlCheckpoints;
        this.alertStates = alertStates;
        this.scheduledReports = scheduledReports;
    }

    public ConfigPackage build(char[] passphrase, boolean includeState) {
        Snapshot snapshot = readOnly.execute(status -> read(includeState));

        Map<String, byte[]> entries = new TreeMap<>();
        entries.put("config/database-configs.json", json(snapshot.databaseConfigs()));
        entries.put("config/redis-targets.json", json(snapshot.redisTargets()));
        entries.put("config/kafka-targets.json", json(snapshot.kafkaTargets()));
        entries.put("config/migration-connections.json", json(snapshot.migrationConnections()));
        entries.put("config/projects.json", json(snapshot.projects()));
        entries.put("config/etl-batches.json", json(snapshot.etlBatches()));
        entries.put("config/etl-tasks.json", json(snapshot.etlTasks()));
        entries.put("config/etl-workflows.json", json(snapshot.etlWorkflows()));
        entries.put("config/migration-tasks.json", json(snapshot.migrationTasks()));
        entries.put("config/ai-providers.json", json(snapshot.aiProviders()));
        entries.put("config/alert-config.json", json(snapshot.alertConfig()));
        entries.put("config/oa-auth-config.json", json(snapshot.oaAuthConfig()));
        entries.put("config/app-users.json", json(snapshot.users()));
        entries.put("config/system-settings.json", json(snapshot.systemSettings()));
        entries.put("config/scheduled-reports.json", json(snapshot.scheduledReports()));
        if (includeState) {
            entries.put("state/sync-progress.json", json(snapshot.syncProgress()));
            entries.put("state/cdc-positions.json", json(snapshot.cdcPositions()));
            entries.put("state/metadata-snapshots.json", json(snapshot.metadataSnapshots()));
            entries.put("state/etl-checkpoints.json", json(snapshot.etlCheckpoints()));
            entries.put("state/alert-states.json", json(snapshot.alertStates()));
        }

        ConfigPackageDtos.Counts counts = new ConfigPackageDtos.Counts(
                snapshot.databaseConfigs().size(),
                snapshot.redisTargets().size(),
                snapshot.kafkaTargets().size(),
                snapshot.migrationConnections().size(),
                snapshot.projects().size(),
                snapshot.etlBatches().size(),
                snapshot.etlTasks().size(),
                snapshot.migrationTasks().size(),
                snapshot.aiProviders().size(),
                snapshot.users().size(),
                snapshot.systemSettings().size());
        BuildProperties build = buildProperties.getIfAvailable();
        entries.put("meta.json", json(new ConfigPackageDtos.Meta(
                ConfigPackageFormat.SCHEMA_VERSION,
                build == null ? "" : build.getVersion(),
                Instant.now(),
                includeState,
                new ConfigPackageDtos.SourceCrypto(syncProperties.getCryptoPassword(),
                        syncProperties.getCryptoSalt(), cryptoUtil.isUsingDefaultKey()),
                counts)));

        // The reader refuses a package whose entries unpack past the uncompressed cap, so an
        // export that would exceed it must fail here — otherwise the file the page just
        // downloaded can never be imported back.
        long uncompressed = 0;
        for (byte[] entry : entries.values()) {
            uncompressed += entry.length;
        }
        requireWithinUncompressedLimit(uncompressed);

        byte[] sealed = packageCrypto.encrypt(writer.zip(entries), passphrase, includeState);
        requireWithinPackageLimit(sealed.length);

        return new ConfigPackage(sealed,
                "jync-config-" + FILENAME_STAMP.format(Instant.now()) + ".jync",
                entries.size(),
                counts.databases(), counts.redisTargets(), counts.kafkaTargets(),
                counts.migrationConnections(),
                counts.projects(), counts.etlBatches(), counts.etlTasks(), counts.migrationTasks(),
                counts.aiProviders(), counts.users(), counts.systemSettings(),
                includeState);
    }

    /** A package this large is not a configuration export; refuse it before anything is written. */
    static void requireWithinPackageLimit(long size) {
        if (size > ConfigPackageFormat.MAX_PACKAGE_BYTES) {
            throw new ConfigPackageException("error.config.export.tooLarge");
        }
    }

    /** The same, for the sum of the entries before they are compressed and sealed. */
    static void requireWithinUncompressedLimit(long size) {
        if (size > ConfigPackageFormat.MAX_UNCOMPRESSED_BYTES) {
            throw new ConfigPackageException("error.config.export.tooLarge");
        }
    }

    private Snapshot read(boolean includeState) {
        return new Snapshot(
                databaseConfigs.findAll().stream().map(ConfigExportService::toDto).toList(),
                redisTargets.findAll().stream().map(ConfigExportService::toDto).toList(),
                kafkaTargets.findAll().stream().map(ConfigExportService::toDto).toList(),
                migrationConnections.findAll().stream().map(ConfigExportService::toDto).toList(),
                projects.findAll().stream().map(ConfigExportService::toDto).toList(),
                etlBatches.findAll().stream().map(ConfigExportService::toDto).toList(),
                etlTasks.findAll().stream().map(ConfigExportService::toDto).toList(),
                workflowDtos(),
                migrationTasks.findAll().stream().map(ConfigExportService::toDto).toList(),
                aiProviders.findAll().stream().map(ConfigExportService::toDto).toList(),
                alertConfig.findById(SINGLETON_ID)
                        .map(ConfigExportService::toDto)
                        .orElseGet(ConfigExportService::defaultAlertConfig),
                oaAuthConfig.findById(SINGLETON_ID)
                        .map(ConfigExportService::toDto)
                        .orElseGet(() -> toDto(new OaAuthConfig())),
                users.findAll().stream().map(ConfigExportService::toDto).toList(),
                systemSettings.findAll().stream()
                        .filter(row -> !row.getKey().startsWith("seed.")
                                        // 发送日期等运行态标记：随包带到新实例会让它当天漏发。
                                        && !row.getKey().startsWith("ai.digest.")
                                        // 钉钉/飞书机器人凭证：跨部署导入时不会重新加密（导入
                                        // 路径只写原值），带到新实例就是一段无法解密的密文；目标
                                        // 实例应在页面上重新填写。
                                        && !row.getKey().equals("ai.bridge.app-secret")
                                        && !row.getKey().equals("ai.feishu-bridge.app-secret")
                                        && !row.getKey().equals(
                                                "ai.feishu-bridge.verification-token")
                                        && !row.getKey().equals("ai.feishu-bridge.encrypt-key"))
                        .map(ConfigExportService::toDto).toList(),
                scheduledReports.findAllByOrderByIdAsc().stream()
                        .map(ConfigExportService::toDto).toList(),
                // The five state tables can hold millions of rows; query them only when
                // the package actually includes state (the default export is config only).
                includeState ? syncProgress.findAll().stream()
                        .map(ConfigExportService::toDto).toList() : List.of(),
                includeState ? cdcPositions.findAll().stream()
                        .map(ConfigExportService::toDto).toList() : List.of(),
                includeState ? metadataSnapshots.findAll().stream()
                        .map(ConfigExportService::toDto).toList() : List.of(),
                includeState ? etlCheckpoints.findAll().stream()
                        .map(ConfigExportService::toDto).toList() : List.of(),
                includeState ? alertStates.findAll().stream()
                        .map(ConfigExportService::toDto).toList() : List.of());
    }

    /** Workflows travel with their tasks: node task ids are remapped on import. */
    private java.util.List<ConfigPackageDtos.EtlWorkflowDto> workflowDtos() {
        java.util.List<EtlWorkflow> workflows = etlWorkflows.findAllByOrderByNameAsc();
        java.util.List<ConfigPackageDtos.EtlWorkflowDto> out = new java.util.ArrayList<>();
        if (workflows == null || workflows.isEmpty()) {
            return out;
        }
        java.util.List<Long> workflowIds = new java.util.ArrayList<>(workflows.size());
        for (EtlWorkflow workflow : workflows) {
            workflowIds.add(workflow.getId());
        }
        java.util.Map<Long, java.util.List<EtlWorkflowNode>> nodesByWorkflow =
                new java.util.HashMap<>();
        for (EtlWorkflowNode node : etlWorkflowNodes
                .findByWorkflowIdInOrderByWorkflowIdAscIdAsc(workflowIds)) {
            nodesByWorkflow.computeIfAbsent(node.getWorkflowId(),
                    k -> new java.util.ArrayList<>()).add(node);
        }
        java.util.Map<Long, java.util.List<EtlWorkflowEdge>> edgesByWorkflow =
                new java.util.HashMap<>();
        for (EtlWorkflowEdge edge : etlWorkflowEdges
                .findByWorkflowIdInOrderByWorkflowIdAscIdAsc(workflowIds)) {
            edgesByWorkflow.computeIfAbsent(edge.getWorkflowId(),
                    k -> new java.util.ArrayList<>()).add(edge);
        }
        for (EtlWorkflow workflow : workflows) {
            java.util.List<ConfigPackageDtos.EtlWorkflowNodeDto> nodes = new java.util.ArrayList<>();
            for (EtlWorkflowNode node : nodesByWorkflow.getOrDefault(workflow.getId(),
                    java.util.List.of())) {
                nodes.add(new ConfigPackageDtos.EtlWorkflowNodeDto(node.getId(),
                        node.getNodeName(), node.getTaskId(), node.getPosX(), node.getPosY(),
                        node.getRetryCount() == null ? 0 : node.getRetryCount(),
                        node.kindOrDefault(), node.getConditionExpr(),
                        node.getScriptConnectionId(), node.getScriptSql(),
                        node.getHttpMethod(), node.getHttpUrl(), node.getHttpBody(),
                        node.getNotifyMessage(), node.getDelaySeconds(),
                        node.getQueryOutputName(), node.getNotifyFormat(),
                        node.getHttpExpectStatus(), node.getHttpExtractName(),
                        node.getHttpExtractPath(), node.getHttpAssertPath(),
                        node.getHttpAssertValue(), node.getTimeoutSeconds(),
                        node.getNotifyChannel(), node.getVarName(), node.getVarValue(),
                        node.getBypassed()));
            }
            java.util.List<ConfigPackageDtos.EtlWorkflowEdgeDto> edges = new java.util.ArrayList<>();
            for (EtlWorkflowEdge edge : edgesByWorkflow.getOrDefault(workflow.getId(),
                    java.util.List.of())) {
                edges.add(new ConfigPackageDtos.EtlWorkflowEdgeDto(edge.getFromNodeId(),
                        edge.getToNodeId(), edge.conditionOrDefault()));
            }
            out.add(new ConfigPackageDtos.EtlWorkflowDto(workflow.getId(), workflow.getName(),
                    workflow.getDescription(), workflow.getCronExpression(),
                    workflow.getEnabled(), workflow.getOwnerUsername(), nodes, edges,
                    workflow.concurrencyPolicyOrDefault().name()));
        }
        return out;
    }

    private byte[] json(Object value) {
        try {
            return json.writeValueAsBytes(value);
        } catch (JacksonException e) {
            throw new ConfigPackageException("error.config.export.failed", e);
        }
    }

    // --- entity -> DTO -------------------------------------------------------------------

    private static ConfigPackageDtos.DatabaseConfigDto toDto(DatabaseConfig db) {
        return new ConfigPackageDtos.DatabaseConfigDto(db.getId(), db.getName(), db.getType(),
                db.getDialectFamily(), db.getRole(), db.getHost(), db.getPort(),
                db.getDatabaseName(), db.getSchemaName(), db.getUsername(), db.getPassword(),
                db.getMinerUsername(), db.getMinerPassword(), db.getCustomUrl(),
                db.getCustomDriver(), db.getCustomJarPath(), db.getExtraParams(),
                db.getPoolSize(), db.getOwnerUsername());
    }

    private static ConfigPackageDtos.RedisTargetDto toDto(RedisTarget target) {
        return new ConfigPackageDtos.RedisTargetDto(target.getId(), target.getName(),
                target.getHost(), target.getPort(), target.getDatabaseIndex(), target.getUsername(),
                target.getPasswordEnc(), target.isTlsEnabled(), target.isVerifyTls(),
                target.isClusterMode(), target.getConnectTimeoutMs(), target.getCommandTimeoutMs(),
                target.getDescription(), target.getOwnerUsername());
    }

    private static ConfigPackageDtos.KafkaTargetDto toDto(KafkaTarget target) {
        return new ConfigPackageDtos.KafkaTargetDto(target.getId(), target.getName(),
                target.getMqTypeOrDefault(), target.getProducerGroup(), target.getAccessKey(),
                target.getSecretKeyEnc(), target.getNamespace(), target.getTags(),
                target.getBootstrapServers(), target.getTopicTemplate(), target.getClientId(),
                target.getSecurityProtocol(), target.getSaslMechanism(), target.getSaslUsername(),
                target.getSaslPasswordEnc(), target.isSkipFullLoad(),
                target.isTombstoneDeletes(), target.getKeyMode(),
                target.getCompressionType(), target.getLingerMs(), target.getMaxRequestBytes(),
                target.getSslStoreType(), target.getSslTruststoreLocation(),
                target.getSslTruststorePasswordEnc(), target.getSslKeystoreLocation(),
                target.getSslKeystorePasswordEnc(), target.getSslKeyPasswordEnc(),
                target.getDescription(), target.getOwnerUsername(),
                target.isIncludeBefore(), target.effectiveBeforeMaxBytes());
    }

    private static ConfigPackageDtos.MigrationConnectionDto toDto(MigrationConnection connection) {
        return new ConfigPackageDtos.MigrationConnectionDto(connection.getId(),
                connection.getName(), connection.getKind(), connection.getBaseUrl(),
                connection.getDatabaseName(), connection.getSchemaName(), connection.getAuthType(),
                connection.getUsername(), connection.getPasswordEnc(), connection.getApiKeyEnc(),
                connection.getExtraParams(), connection.isVerifyTls(),
                connection.getConnectTimeoutMs(), connection.getRequestTimeoutMs(),
                connection.getDescription(), connection.getOwnerUsername());
    }

    private static ConfigPackageDtos.ProjectDto toDto(Project project) {
        return new ConfigPackageDtos.ProjectDto(project.getId(), project.getName(),
                project.getDescription(), project.getSourceDbId(),
                project.getSourceKindOrDefault(), project.getSourceKafkaId(),
                project.getTargetDbId(),
                project.getTargetKindOrDefault(), project.getTargetRedisId(),
                project.getTargetKafkaId(),
                project.getSyncConfig(),
                project.getEnabled(), project.getOwnerUsername());
    }

    private static ConfigPackageDtos.EtlBatchDto toDto(EtlBatch batch) {
        return new ConfigPackageDtos.EtlBatchDto(batch.getId(), batch.getName(),
                batch.getDescription(), batch.getSourceDbId(), batch.getTargetDbId(),
                batch.getTargetKindOrDefault(), batch.getCronExpression(), batch.getEnabled(), batch.getTimeoutSeconds(),
                batch.getOwnerUsername());
    }

    private static ConfigPackageDtos.EtlTaskDto toDto(EtlTask task) {
        return new ConfigPackageDtos.EtlTaskDto(task.getId(), task.getName(), task.getDescription(),
                task.getSourceDbId(), task.getTargetDbId(), task.getTargetKindOrDefault(),
                task.getBatchId(), task.getSourceSql(),
                task.getSourceCollection(), task.getSourceFilter(), task.getVariables(),
                task.getPreSql(),
                task.getPostSql(), task.getTargetTable(), task.getWriteModeOrDefault(),
                task.getRangeCondition(), task.getResumeKeyColumn(),
                task.getUpsertKeyColumns(), task.getCronExpression(),
                task.getEnabled(), task.getTimeoutSeconds(), task.getOwnerUsername());
    }

    private static ConfigPackageDtos.MigrationTaskDto toDto(MigrationTask task) {
        return new ConfigPackageDtos.MigrationTaskDto(task.getId(), task.getName(),
                task.getDescription(), task.getType(), task.getSourceConnectionId(),
                task.getTargetConnectionId(), task.getOptionsJson(), task.getCronExpression(),
                task.getEnabled(), task.getTimeoutSeconds(), task.getOwnerUsername());
    }

    private static ConfigPackageDtos.AiProviderDto toDto(AiProvider provider) {
        return new ConfigPackageDtos.AiProviderDto(provider.getId(), provider.getName(),
                provider.getProtocol(), provider.getBaseUrl(), provider.getModel(),
                provider.getApiKey(), provider.isEnabled(), provider.getMaxTokens(),
                provider.getReasoningEffort(), provider.getTimeoutSeconds());
    }

    private static ConfigPackageDtos.AlertConfigDto toDto(AlertConfig config) {
        return new ConfigPackageDtos.AlertConfigDto(config.isEnabled(), config.getWebhookUrl(),
                config.getFormat(), config.getCategories(), config.getCooldownMinutes(),
                config.getLanguage(), config.getEmailEnabled(), config.getSmtpHost(),
                config.getSmtpPort(), config.smtpSecurityOrDefault(), config.getSmtpUsername(),
                config.getSmtpPassword(), config.getEmailFrom(), config.getEmailRecipients(),
                config.getWebhookSignSecret(), config.getWebhookMessageTemplate(),
                config.getCompletionEvents());
    }

    private static ConfigPackageDtos.ScheduledReportDto toDto(
            com.qqmu.jync.model.ScheduledReport r) {
        return new ConfigPackageDtos.ScheduledReportDto(r.getId(), r.getName(),
                r.getDescription(), r.getEnabled(), r.periodOrDefault(), r.sendTimeOrDefault(),
                r.weekdayOrDefault(), r.monthDayOrDefault(), r.getZone(), r.scopeTypeOrDefault(),
                r.getScopeId(), r.webhookEnabledOrFalse(), r.emailEnabledOrFalse(),
                r.aiEnabledOrFalse(), r.getMessageTemplate(), r.includeSyncOrTrue(),
                r.includeEtlOrTrue(), r.includeAlertsOrTrue());
    }

    /** An installation that never opened the alerting page still exports a usable default. */
    private static ConfigPackageDtos.AlertConfigDto defaultAlertConfig() {
        return new ConfigPackageDtos.AlertConfigDto(false, null,
                com.qqmu.jync.model.AlertWebhookFormat.GENERIC, null, 30,
                AlertConfig.LANGUAGE_ZH_CN, null, null, null, null, null, null, null, null,
                null, null, null);
    }

    private static ConfigPackageDtos.OaAuthConfigDto toDto(OaAuthConfig config) {
        return new ConfigPackageDtos.OaAuthConfigDto(config.isEnabled(), config.getMode(),
                config.getAdminUsers(), config.getOpsUsers(), config.getLoginEntryUrl(),
                config.getLogoutRedirectUrl(),
                config.getLocalLoginEnabled(), config.getUserHeader(), config.getAdminHeader(),
                config.getSecretHeaderName(), config.getSecretHeaderValue(), config.getValidateUrl(),
                config.getValidateMethod(), config.getTicketParam(), config.getLoginUrl(),
                config.getRequestFormat(), config.getUsernameField(), config.getPasswordField(),
                config.getSuccessField(), config.getSuccessValue(), config.getUserField(),
                config.getAdminField(), config.getAdminValue(), config.getTimeoutMs(),
                config.isAllowInsecureHttp());
    }

    private static ConfigPackageDtos.AppUserDto toDto(AppUser user) {
        return new ConfigPackageDtos.AppUserDto(user.getUsername(), user.getPasswordHash(),
                user.getRole());
    }

    private static ConfigPackageDtos.SystemSettingDto toDto(SystemSetting setting) {
        return new ConfigPackageDtos.SystemSettingDto(setting.getKey(), setting.getValue());
    }

    private static ConfigPackageDtos.SyncProgressDto toDto(SyncProgress progress) {
        return new ConfigPackageDtos.SyncProgressDto(progress.getProjectId(),
                progress.getObjectType(), progress.getObjectName(), progress.getLastSyncValue(),
                progress.getCursorColumn(), progress.getCursorStrategy(), progress.getResumableLoad(),
                progress.getInitialLoadDone(), progress.getFullLoadWithoutCursor(),
                progress.getRowsSyncedTotal(), progress.getLastSyncTime(),
                progress.getFullLoadTotalRows(), progress.getFullLoadCompletedAt());
    }

    private static ConfigPackageDtos.CdcPositionDto toDto(CdcPosition position) {
        return new ConfigPackageDtos.CdcPositionDto(position.getProjectId(),
                position.getBinlogFile(), position.getBinlogPos(), position.getGtidSet(),
                position.getServerId(), position.getScn(), position.getLsn(),
                position.getSchemaSignatures(), position.getProjectionSignature(),
                position.isBaselineDone(), position.getExternalBaselineTables(),
                position.getBaselineTables(), position.getBaselineTableAnchors());
    }

    private static ConfigPackageDtos.MetadataSnapshotDto toDto(MetadataSnapshot snapshot) {
        return new ConfigPackageDtos.MetadataSnapshotDto(snapshot.getProjectId(),
                snapshot.getObjectType(), snapshot.getObjectName(), snapshot.getSnapshotJson(),
                snapshot.getContentHash());
    }

    private static ConfigPackageDtos.EtlCheckpointDto toDto(EtlCheckpoint checkpoint) {
        return new ConfigPackageDtos.EtlCheckpointDto(checkpoint.getTaskId(),
                checkpoint.getKeyType(), checkpoint.getKeyValue());
    }

    private static ConfigPackageDtos.AlertStateDto toDto(AlertState state) {
        return new ConfigPackageDtos.AlertStateDto(state.getCategory(), state.getProjectId(),
                state.getObjectKey(), state.getSubject(), state.isActive(),
                state.getFirstSeenAt(), state.getLastNotifiedAt(), state.getLastEventAt());
    }

    private record Snapshot(List<ConfigPackageDtos.DatabaseConfigDto> databaseConfigs,
                            List<ConfigPackageDtos.RedisTargetDto> redisTargets,
                            List<ConfigPackageDtos.KafkaTargetDto> kafkaTargets,
                            List<ConfigPackageDtos.MigrationConnectionDto> migrationConnections,
                            List<ConfigPackageDtos.ProjectDto> projects,
                            List<ConfigPackageDtos.EtlBatchDto> etlBatches,
                            List<ConfigPackageDtos.EtlTaskDto> etlTasks,
                            List<ConfigPackageDtos.EtlWorkflowDto> etlWorkflows,
                            List<ConfigPackageDtos.MigrationTaskDto> migrationTasks,
                            List<ConfigPackageDtos.AiProviderDto> aiProviders,
                            ConfigPackageDtos.AlertConfigDto alertConfig,
                            ConfigPackageDtos.OaAuthConfigDto oaAuthConfig,
                            List<ConfigPackageDtos.AppUserDto> users,
                            List<ConfigPackageDtos.SystemSettingDto> systemSettings,
                            List<ConfigPackageDtos.ScheduledReportDto> scheduledReports,
                            List<ConfigPackageDtos.SyncProgressDto> syncProgress,
                            List<ConfigPackageDtos.CdcPositionDto> cdcPositions,
                            List<ConfigPackageDtos.MetadataSnapshotDto> metadataSnapshots,
                            List<ConfigPackageDtos.EtlCheckpointDto> etlCheckpoints,
                            List<ConfigPackageDtos.AlertStateDto> alertStates) {
    }
}
