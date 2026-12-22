package com.qqmu.jync.service.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.TestPropertySource;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.AiProvider;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlCheckpoint;
import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowEdge;
import com.qqmu.jync.model.EtlWorkflowEdgeCondition;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.model.EtlWorkflowNodeKind;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.OaAuthConfig;
import com.qqmu.jync.model.Project;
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
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlCheckpointRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlWorkflowEdgeRepository;
import com.qqmu.jync.repository.EtlWorkflowNodeRepository;
import com.qqmu.jync.repository.EtlWorkflowRepository;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.repository.MetadataSnapshotRepository;
import com.qqmu.jync.repository.MigrationConnectionRepository;
import com.qqmu.jync.repository.MigrationTaskRepository;
import com.qqmu.jync.repository.OaAuthConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.RedisTargetRepository;
import com.qqmu.jync.repository.SyncProgressRepository;
import com.qqmu.jync.repository.SystemSettingRepository;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Importing a configuration package into a freshly created metadata database.
 *
 * <p>Two rules shape every test here. The target must be empty — an import into a database that
 * already holds projects would either duplicate them or silently adopt half of each — and the
 * ids in the package are the exporter's, so every write must insert fresh rows and remap the
 * references to them.
 */
@SpringBootTest
@TestPropertySource(properties = {
        "app.tls.enabled=false",
        "app.github-url=https://example.com/repo",
        "app.update-check.enabled=false",
        "sync.ai.enabled=false",
        "spring.datasource.url=jdbc:h2:mem:configimport;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.quartz.job-store-type=memory",
        "logging.file.name=target/configimport-logs/jync.log"
})
class ConfigImportServiceTest {

    private static final char[] PASSPHRASE = "import passphrase".toCharArray();

    @Autowired
    private ConfigExportService exportService;
    @Autowired
    private ConfigImportService importService;
    @Autowired
    private CryptoUtil cryptoUtil;
    @Autowired
    private SyncProperties syncProperties;
    @Autowired
    private com.qqmu.jync.service.settings.SystemSettingService settingService;
    @Autowired
    private com.qqmu.jync.service.settings.SystemTuningService systemTuning;
    // Mocked so an import in this test does not start real schedulers; the re-arm behaviour
    // itself is covered by ConfigImportRuntimeTest.
    @MockitoBean
    private ConfigImportRuntime runtime;

    @Autowired
    private DatabaseConfigRepository databaseConfigs;
    @Autowired
    private RedisTargetRepository redisTargets;
    @Autowired
    private KafkaTargetRepository kafkaTargets;
    @Autowired
    private MigrationConnectionRepository migrationConnections;
    @Autowired
    private ProjectRepository projects;
    @Autowired
    private EtlBatchRepository etlBatches;
    @Autowired
    private EtlTaskRepository etlTasks;
    @Autowired
    private EtlWorkflowRepository etlWorkflows;
    @Autowired
    private EtlWorkflowNodeRepository etlWorkflowNodes;
    @Autowired
    private EtlWorkflowEdgeRepository etlWorkflowEdges;
    @Autowired
    private MigrationTaskRepository migrationTasks;
    @Autowired
    private AiProviderRepository aiProviders;
    @Autowired
    private AlertConfigRepository alertConfig;
    @Autowired
    private OaAuthConfigRepository oaAuthConfig;
    @Autowired
    private AppUserRepository users;
    @Autowired
    private SystemSettingRepository systemSettings;
    @Autowired
    private SyncProgressRepository syncProgress;
    @Autowired
    private CdcPositionRepository cdcPositions;
    @Autowired
    private MetadataSnapshotRepository metadataSnapshots;
    @Autowired
    private EtlCheckpointRepository etlCheckpoints;
    @Autowired
    private AlertStateRepository alertStates;
    @Autowired
    private ChangeLogRepository changeLogs;

    @BeforeEach
    void clean() {
        wipeConfiguration();
        users.deleteAll();
    }

    private void wipeConfiguration() {
        alertStates.deleteAll();
        metadataSnapshots.deleteAll();
        cdcPositions.deleteAll();
        syncProgress.deleteAll();
        etlCheckpoints.deleteAll();
        migrationTasks.deleteAll();
        etlWorkflowEdges.deleteAll();
        etlWorkflowNodes.deleteAll();
        etlWorkflows.deleteAll();
        etlTasks.deleteAll();
        etlBatches.deleteAll();
        projects.deleteAll();
        redisTargets.deleteAll();
        kafkaTargets.deleteAll();
        migrationConnections.deleteAll();
        databaseConfigs.deleteAll();
        aiProviders.deleteAll();
        alertConfig.deleteAll();
        oaAuthConfig.deleteAll();
        systemSettings.deleteAll();
        changeLogs.deleteAll();
    }

    private ConfigExportService.ConfigPackage export(boolean includeState) {
        return exportService.build(PASSPHRASE, includeState);
    }

    private void seedAdmin() {
        users.save(user("admin", "hash-admin", UserRole.ADMIN));
    }

    @Test
    @DisplayName("a package restores into an empty database")
    void aPackageRestoresIntoAnEmptyDatabase() {
        seedAdmin();
        DatabaseConfig source = databaseConfigs.save(database("src"));
        DatabaseConfig target = databaseConfigs.save(database("dst"));
        Project project = new Project();
        project.setName("orders");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig("{\"tables\":[]}");
        project.setEnabled(true);
        projects.save(project);
        RedisTarget redis = new RedisTarget();
        redis.setName("cache");
        redis.setHost("redis.internal");
        redisTargets.save(redis);
        AiProvider ai = new AiProvider();
        ai.setName("assistant");
        ai.setBaseUrl("https://ai.example.com");
        ai.setApiKey(cryptoUtil.encrypt("ai-secret"));
        aiProviders.save(ai);
        EtlTask first = new EtlTask();
        first.setName("wf-first");
        first.setSourceDbId(source.getId());
        first.setTargetDbId(target.getId());
        first.setSourceSql("select 1");
        first.setTargetTable("t1");
        first = etlTasks.save(first);
        EtlTask second = new EtlTask();
        second.setName("wf-second");
        second.setSourceDbId(source.getId());
        second.setTargetDbId(target.getId());
        second.setSourceSql("select 1");
        second.setTargetTable("t2");
        second = etlTasks.save(second);
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setName("nightly");
        workflow.setOwnerUsername("admin");
        workflow.setEnabled(true);
        workflow = etlWorkflows.save(workflow);
        EtlWorkflowNode n1 = new EtlWorkflowNode();
        n1.setWorkflowId(workflow.getId());
        n1.setTaskId(first.getId());
        n1.setRetryCount(3);
        n1 = etlWorkflowNodes.save(n1);
        EtlWorkflowNode n2 = new EtlWorkflowNode();
        n2.setWorkflowId(workflow.getId());
        n2.setTaskId(second.getId());
        n2.setRetryCount(1);
        n2 = etlWorkflowNodes.save(n2);
        EtlWorkflowNode condition = new EtlWorkflowNode();
        condition.setWorkflowId(workflow.getId());
        condition.setKind(EtlWorkflowNodeKind.CONDITION);
        condition.setTaskId(EtlWorkflowNode.NO_TASK);
        condition.setNodeName("检查写入");
        condition.setConditionExpr("rowsWritten > 0");
        condition = etlWorkflowNodes.save(condition);
        EtlWorkflowNode script = new EtlWorkflowNode();
        script.setWorkflowId(workflow.getId());
        script.setKind(EtlWorkflowNodeKind.SCRIPT);
        script.setTaskId(EtlWorkflowNode.NO_TASK);
        script.setScriptConnectionId(source.getId());
        script.setScriptSql("UPDATE t1 SET flag = 1");
        etlWorkflowNodes.save(script);
        EtlWorkflowEdge toCondition = new EtlWorkflowEdge();
        toCondition.setWorkflowId(workflow.getId());
        toCondition.setFromNodeId(n1.getId());
        toCondition.setToNodeId(condition.getId());
        toCondition.setCondition(EtlWorkflowEdgeCondition.SUCCESS);
        etlWorkflowEdges.save(toCondition);
        EtlWorkflowEdge edge = new EtlWorkflowEdge();
        edge.setWorkflowId(workflow.getId());
        edge.setFromNodeId(n1.getId());
        edge.setToNodeId(n2.getId());
        edge.setCondition(EtlWorkflowEdgeCondition.FAILURE);
        etlWorkflowEdges.save(edge);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        users.deleteAll();

        ConfigImportService.ImportResult result =
                importService.importPackage(pkg, PASSPHRASE, true);

        assertThat(result.databases()).isEqualTo(2);
        assertThat(result.projects()).isEqualTo(1);
        assertThat(result.redisTargets()).isEqualTo(1);
        assertThat(result.aiProviders()).isEqualTo(1);
        assertThat(result.usersInserted()).isEqualTo(1);
        assertThat(databaseConfigs.findAll()).extracting(DatabaseConfig::getName)
                .containsExactlyInAnyOrder("src", "dst");
        assertThat(projects.findAll()).singleElement()
                .satisfies(restored -> {
                    assertThat(restored.getName()).isEqualTo("orders");
                    assertThat(restored.getSyncConfig()).isEqualTo("{\"tables\":[]}");
                    assertThat(restored.getEnabled()).isTrue();
                });
        assertThat(etlWorkflows.findAll()).singleElement()
                .satisfies(restored -> assertThat(restored.getName()).isEqualTo("nightly"));
        assertThat(etlWorkflowNodes.findAll()).extracting(EtlWorkflowNode::getRetryCount)
                .containsExactlyInAnyOrder(3, 1, 0, 0);
        // Built-in nodes keep their kind/config, and the script connection is remapped to the
        // id this database assigned instead of the exporter's id.
        Long restoredSourceId = databaseConfigs.findAll().stream()
                .filter(config -> "src".equals(config.getName()))
                .findFirst().orElseThrow().getId();
        assertThat(etlWorkflowNodes.findAll())
                .filteredOn(node -> node.kindOrDefault() == EtlWorkflowNodeKind.SCRIPT)
                .singleElement().satisfies(node -> {
                    assertThat(node.getTaskId()).isEqualTo(EtlWorkflowNode.NO_TASK);
                    assertThat(node.getScriptConnectionId()).isEqualTo(restoredSourceId);
                    assertThat(node.getScriptSql()).isEqualTo("UPDATE t1 SET flag = 1");
                });
        assertThat(etlWorkflowNodes.findAll())
                .filteredOn(node -> node.kindOrDefault() == EtlWorkflowNodeKind.CONDITION)
                .singleElement().satisfies(node -> {
                    assertThat(node.getTaskId()).isEqualTo(EtlWorkflowNode.NO_TASK);
                    assertThat(node.getNodeName()).isEqualTo("检查写入");
                    assertThat(node.getConditionExpr()).isEqualTo("rowsWritten > 0");
                });
        assertThat(etlWorkflowEdges.findAll()).extracting(EtlWorkflowEdge::getCondition)
                .containsExactlyInAnyOrder(EtlWorkflowEdgeCondition.FAILURE,
                        EtlWorkflowEdgeCondition.SUCCESS);
    }

    @Test
    @DisplayName("a built-in workflow node missing its payload is refused on import")
    void aBuiltInWorkflowNodeMissingItsPayloadIsRefusedOnImport() {
        seedAdmin();
        DatabaseConfig source = databaseConfigs.save(database("src"));
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setName("wf-broken");
        workflow.setOwnerUsername("admin");
        workflow.setEnabled(true);
        workflow = etlWorkflows.save(workflow);
        // Entity-level save bypasses the editor's validation, which is exactly how a
        // hand-edited package can arrive with a SCRIPT node that has no SQL.
        EtlWorkflowNode script = new EtlWorkflowNode();
        script.setWorkflowId(workflow.getId());
        script.setKind(EtlWorkflowNodeKind.SCRIPT);
        script.setTaskId(EtlWorkflowNode.NO_TASK);
        script.setScriptConnectionId(source.getId());
        etlWorkflowNodes.save(script);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        users.deleteAll();

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOfSatisfying(ConfigPackageException.class,
                        e -> assertThat(e.messageKey())
                                .isEqualTo("error.config.import.workflowNodeInvalid"));
    }

    @Test
    @DisplayName("an oversized built-in node payload is refused on import")
    void anOversizedBuiltInNodePayloadIsRefusedOnImport() {
        seedAdmin();
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setName("wf-oversized");
        workflow.setOwnerUsername("admin");
        workflow.setEnabled(true);
        workflow = etlWorkflows.save(workflow);
        // Entity-level save bypasses the editor's length caps — a hand-edited package could
        // otherwise import a message the editor refuses on the next save, making the
        // workflow uneditable through the UI.
        EtlWorkflowNode notify = new EtlWorkflowNode();
        notify.setWorkflowId(workflow.getId());
        notify.setKind(EtlWorkflowNodeKind.NOTIFY);
        notify.setTaskId(EtlWorkflowNode.NO_TASK);
        notify.setNotifyMessage("x".repeat(4_001));
        etlWorkflowNodes.save(notify);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        users.deleteAll();

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOfSatisfying(ConfigPackageException.class,
                        e -> assertThat(e.messageKey())
                                .isEqualTo("error.config.import.workflowNodeInvalid"));
    }

    @Test
    @DisplayName("a script node on a native Mongo connection is refused on import")
    void aScriptNodeOnANativeMongoConnectionIsRefusedOnImport() {
        seedAdmin();
        DatabaseConfig mongo = new DatabaseConfig();
        mongo.setName("mongo-native");
        mongo.setType(DatabaseType.MONGODB_NATIVE);
        mongo.setHost("localhost");
        mongo.setPort(27017);
        mongo.setDatabaseName("shop");
        mongo.setUsername("app");
        mongo.setPassword(cryptoUtil.encrypt("plain-password"));
        mongo = databaseConfigs.save(mongo);
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setName("wf-mongo-script");
        workflow.setOwnerUsername("admin");
        workflow.setEnabled(true);
        workflow = etlWorkflows.save(workflow);
        EtlWorkflowNode script = new EtlWorkflowNode();
        script.setWorkflowId(workflow.getId());
        script.setKind(EtlWorkflowNodeKind.SCRIPT);
        script.setTaskId(EtlWorkflowNode.NO_TASK);
        script.setScriptConnectionId(mongo.getId());
        script.setScriptSql("db.orders.updateMany({}, {$set:{flag:1}})");
        etlWorkflowNodes.save(script);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        users.deleteAll();

        // No JDBC exists behind a native Mongo source; the editor refuses this pairing and
        // the import must not let a hand-edited package slip past to fail on every run.
        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOfSatisfying(ConfigPackageException.class,
                        e -> assertThat(e.messageKey())
                                .isEqualTo("error.config.import.workflowNodeInvalid"));
    }

    @Test
    @DisplayName("an import invalidates the settings cache on this node")
    void anImportInvalidatesTheSettingsCacheOnThisNode() {
        seedAdmin();
        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        users.deleteAll();

        long before = settingService.revision();

        importService.importPackage(pkg, PASSPHRASE, true);

        // The package carries system_setting rows (including force-HTTPS). Writing them
        // straight through the repository used to leave the resolver's revision untouched,
        // so this node kept enforcing the old value for a whole TTL.
        assertThat(settingService.revision()).isGreaterThan(before);
    }

    @Test
    @DisplayName("references point at the ids this database assigned, not the package's")
    void referencesAreRemapped() {
        seedAdmin();
        DatabaseConfig source = databaseConfigs.save(database("src"));
        DatabaseConfig target = databaseConfigs.save(database("dst"));
        Project project = new Project();
        project.setName("orders");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig("{}");
        projects.save(project);
        long oldSourceId = source.getId();

        byte[] pkg = export(false).bytes();
        wipeConfiguration();

        importService.importPackage(pkg, PASSPHRASE, true);

        Long newSourceId = databaseConfigs.findAll().stream()
                .filter(db -> "src".equals(db.getName())).findFirst().orElseThrow().getId();
        Project restored = projects.findAll().get(0);
        assertThat(restored.getSourceDbId()).isEqualTo(newSourceId);
        assertThat(newSourceId).isNotEqualTo(oldSourceId);
        assertThat(databaseConfigs.findById(restored.getTargetDbId())).isPresent();
    }

    @Test
    @DisplayName("a database that already holds configuration refuses the package")
    void aPopulatedDatabaseRefusesTheImport() {
        seedAdmin();
        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        AiProvider existing = new AiProvider();
        existing.setName("keep-me");
        aiProviders.save(existing);

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOf(ConfigPackageException.class)
                .hasFieldOrPropertyWithValue("messageKey", "error.config.import.notEmpty");

        assertThat(aiProviders.findAll()).extracting(AiProvider::getName)
                .containsExactly("keep-me");
        // The user seeded for the export was never removed, and the refused import added none.
        assertThat(users.findAll()).extracting(AppUser::getUsername).containsExactly("admin");
    }

    @Test
    @DisplayName("a dangling reference aborts the import before anything is written")
    void aMissingReferenceRollsBackEverything() {
        seedAdmin();
        databaseConfigs.save(database("src"));
        Project project = new Project();
        project.setName("broken");
        project.setSourceDbId(999_999L);
        project.setTargetDbId(999_999L);
        project.setSyncConfig("{}");
        projects.save(project);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOf(ConfigPackageException.class)
                .hasFieldOrPropertyWithValue("messageKey", "error.config.import.referenceMissing");

        assertThat(databaseConfigs.findAll()).isEmpty();
        assertThat(projects.findAll()).isEmpty();
    }

    @Test
    @DisplayName("a Redis project without a Redis target is refused instead of importing unstartable")
    void aRedisProjectWithoutItsRedisTargetIsRefused() {
        seedAdmin();
        DatabaseConfig source = databaseConfigs.save(database("src"));
        Project project = new Project();
        project.setName("cache-without-target");
        project.setSourceDbId(source.getId());
        project.setTargetKind(SyncTargetKind.REDIS);
        project.setSyncConfig("{\"captureStrategy\":\"BINLOG_CDC\"}");
        projects.save(project);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOf(ConfigPackageException.class)
                .hasFieldOrPropertyWithValue("messageKey",
                        "error.config.import.targetKindInvalid");
        assertThat(projects.findAll()).isEmpty();
        assertThat(redisTargets.findAll()).isEmpty();
    }

    @Test
    @DisplayName("a JDBC project without a target database imports with a warning")
    void aJdbcProjectWithoutATargetDatabaseImportsWithAWarning() {
        seedAdmin();
        DatabaseConfig source = databaseConfigs.save(database("src"));
        Project project = new Project();
        project.setName("db-without-target");
        project.setSourceDbId(source.getId());
        project.setSyncConfig("{}");
        projects.save(project);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();

        // Not refused: the form lets a task be saved before a target is chosen, so such a
        // project is legitimately exportable. It just cannot start yet — say so, don't fail.
        ConfigImportService.ImportResult result =
                importService.importPackage(pkg, PASSPHRASE, true);
        assertThat(result.warningKeys()).contains("warn.config.import.targetMissing");
        assertThat(projects.findAll()).singleElement()
                .extracting(Project::getName).isEqualTo("db-without-target");
    }

    @Test
    @DisplayName("an imported cache project keeps only its Redis target")
    void anImportedCacheProjectDropsAStaleDatabaseTarget() {
        seedAdmin();
        DatabaseConfig source = databaseConfigs.save(database("src"));
        DatabaseConfig staleTarget = databaseConfigs.save(database("old-target"));
        RedisTarget target = new RedisTarget();
        target.setName("cache");
        target.setHost("redis.internal");
        RedisTarget saved = redisTargets.save(target);
        Project project = new Project();
        project.setName("cache");
        project.setSourceDbId(source.getId());
        project.setTargetKind(SyncTargetKind.REDIS);
        project.setTargetDbId(staleTarget.getId());
        project.setTargetRedisId(saved.getId());
        project.setSyncConfig("{\"captureStrategy\":\"BINLOG_CDC\"}");
        projects.save(project);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        importService.importPackage(pkg, PASSPHRASE, true);

        assertThat(projects.findAll()).singleElement().satisfies(restored -> {
            assertThat(restored.getTargetKind()).isEqualTo(SyncTargetKind.REDIS);
            assertThat(restored.getTargetDbId()).isNull();
            assertThat(restored.getTargetRedisId()).isNotNull();
        });
    }

    @Test
    @DisplayName("a package with a Kafka source writing to a Kafka target is refused")
    void kafkaSourceToKafkaTargetIsRefusedOnImport() {
        KafkaTarget kafka = new KafkaTarget();
        kafka.setName("loop-events");
        kafka.setBootstrapServers("localhost:9092");
        kafka = kafkaTargets.save(kafka);
        Project project = new Project();
        project.setName("loop");
        project.setSourceKind(com.qqmu.jync.model.SyncSourceKind.KAFKA);
        project.setSourceKafkaId(kafka.getId());
        project.setTargetKind(com.qqmu.jync.model.SyncTargetKind.KAFKA);
        project.setTargetKafkaId(kafka.getId());
        project.setSyncConfig("{\"kafkaSourceTopic\":\"events\"}");
        projects.save(project);
        users.save(user("admin", "hash", UserRole.ADMIN));

        byte[] pkg = export(false).bytes();
        wipeConfiguration();

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOf(ConfigPackageException.class)
                .hasFieldOrPropertyWithValue("messageKey",
                        "error.config.import.kafkaSourceLoop");
    }

    @Test
    @DisplayName("a Kafka source project keeps its source kind and remapped Kafka id")
    void kafkaSourceProjectRoundTrips() {
        DatabaseConfig target = databaseConfigs.save(database("dst"));
        KafkaTarget kafka = new KafkaTarget();
        kafka.setName("source-events");
        kafka.setBootstrapServers("localhost:9092");
        kafka.setIncludeBefore(true);
        kafka.setBeforeMaxBytes(4096);
        kafka = kafkaTargets.save(kafka);
        Project project = new Project();
        project.setName("kafka source");
        project.setSourceKind(com.qqmu.jync.model.SyncSourceKind.KAFKA);
        project.setSourceKafkaId(kafka.getId());
        project.setTargetKind(com.qqmu.jync.model.SyncTargetKind.JDBC);
        project.setTargetDbId(target.getId());
        project.setSyncConfig("{\"kafkaSourceTopic\":\"events\","
                + "\"kafkaSourceConsumerGroup\":\"shared-group\"}");
        projects.save(project);
        users.save(user("admin", "hash", UserRole.ADMIN));

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        importService.importPackage(pkg, PASSPHRASE, true);

        Long restoredKafkaId = kafkaTargets.findAll().get(0).getId();
        assertThat(kafkaTargets.findAll().get(0).isIncludeBefore()).isTrue();
        assertThat(kafkaTargets.findAll().get(0).effectiveBeforeMaxBytes()).isEqualTo(4096);
        assertThat(projects.findAll()).singleElement().satisfies(restored -> {
            assertThat(restored.getSourceKindOrDefault())
                    .isEqualTo(com.qqmu.jync.model.SyncSourceKind.KAFKA);
            assertThat(restored.getSourceKafkaId()).isEqualTo(restoredKafkaId);
            assertThat(restored.getSourceDbId()).isNull();
            // An imported installation must not join the source installation's group.
            assertThat(restored.getSyncConfig()).doesNotContain("shared-group");
        });
    }

    @Test
    @DisplayName("Kafka ETL batches and tasks keep their target kind and remapped target id")
    void kafkaEtlTargetsRoundTrip() {
        DatabaseConfig source = databaseConfigs.save(database("src"));
        KafkaTarget kafka = new KafkaTarget();
        kafka.setName("events");
        kafka.setBootstrapServers("localhost:9092");
        kafka = kafkaTargets.save(kafka);

        EtlBatch batch = new EtlBatch();
        batch.setName("kafka batch");
        batch.setSourceDbId(source.getId());
        batch.setTargetKind(EtlTargetKind.KAFKA);
        batch.setTargetDbId(kafka.getId());
        batch.setEnabled(false);
        batch = etlBatches.save(batch);

        EtlTask task = new EtlTask();
        task.setName("orders");
        task.setSourceDbId(source.getId());
        task.setTargetKind(EtlTargetKind.KAFKA);
        task.setTargetDbId(kafka.getId());
        task.setBatchId(batch.getId());
        task.setSourceSql("select 1");
        task.setTargetTable("jync.orders");
        task.setWriteMode(com.qqmu.jync.model.EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id");
        task.setEnabled(false);
        etlTasks.save(task);
        users.save(user("admin", "hash", UserRole.ADMIN));

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        importService.importPackage(pkg, PASSPHRASE, true);

        Long restoredKafkaId = kafkaTargets.findAll().get(0).getId();
        assertThat(etlBatches.findAll()).singleElement().satisfies(restored -> {
            assertThat(restored.getTargetKindOrDefault()).isEqualTo(EtlTargetKind.KAFKA);
            assertThat(restored.getTargetDbId()).isEqualTo(restoredKafkaId);
        });
        assertThat(etlTasks.findAll()).singleElement().satisfies(restored -> {
            assertThat(restored.getTargetKindOrDefault()).isEqualTo(EtlTargetKind.KAFKA);
            assertThat(restored.getTargetDbId()).isEqualTo(restoredKafkaId);
        });
    }

    @Test
    @DisplayName("users merge by username and the target keeps its own credentials")
    void usersMergeByUsername() {
        DatabaseConfig source = databaseConfigs.save(database("src"));
        etlTask(source);
        users.save(user("ops", "source-hash", UserRole.VIEWER));
        users.save(user("new", "new-hash", UserRole.VIEWER));

        byte[] pkg = export(false).bytes();
        // The target survives the wipe: only configuration is cleared before an import.
        wipeConfiguration();
        users.deleteAll();
        users.save(user("ops", "target-hash", UserRole.ADMIN));

        ConfigImportService.ImportResult result =
                importService.importPackage(pkg, PASSPHRASE, true);

        assertThat(result.usersKept()).isEqualTo(1);
        assertThat(result.usersInserted()).isEqualTo(1);
        assertThat(users.findByUsername("ops")).get()
                .satisfies(kept -> {
                    assertThat(kept.getPasswordHash()).isEqualTo("target-hash");
                    assertThat(kept.getRole()).isEqualTo(UserRole.ADMIN);
                });
        assertThat(users.findByUsername("new")).isPresent();
    }

    @Test
    @DisplayName("an import that would leave no administrator is rolled back")
    void anImportMayNotLeaveWithoutAnAdmin() {
        DatabaseConfig source = databaseConfigs.save(database("src"));
        etlTask(source);
        users.save(user("viewer", "hash", UserRole.VIEWER));

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        users.deleteAll();

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOf(ConfigPackageException.class)
                .hasFieldOrPropertyWithValue("messageKey", "error.config.import.noAdmin");

        assertThat(databaseConfigs.findAll()).isEmpty();
        assertThat(users.findAll()).isEmpty();
    }

    @Test
    @DisplayName("the singleton pages are overwritten, not duplicated")
    void singletonsAreOverwritten() {
        seedAdmin();
        AlertConfig config = new AlertConfig();
        config.setId(1L);
        config.setEnabled(true);
        config.setWebhookUrl(cryptoUtil.encrypt("https://hook.example.com/one"));
        // The email channel travels with the singleton, password included (re-encrypted
        // under the target instance's key — same rule as the webhook secret).
        config.setEmailEnabled(true);
        config.setSmtpHost("smtp.example.com");
        config.setSmtpPort(465);
        config.setSmtpSecurity(com.qqmu.jync.model.SmtpSecurity.SSL);
        config.setSmtpUsername("alert");
        config.setSmtpPassword(cryptoUtil.encrypt("mail-pass-123"));
        config.setEmailFrom("jync@example.com");
        config.setEmailRecipients("ops@example.com");
        alertConfig.save(config);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        AlertConfig existing = new AlertConfig();
        existing.setId(1L);
        existing.setEnabled(false);
        alertConfig.save(existing);

        importService.importPackage(pkg, PASSPHRASE, true);

        assertThat(alertConfig.findAll()).singleElement()
                .satisfies(restored -> {
                    assertThat(restored.isEnabled()).isTrue();
                    assertThat(cryptoUtil.decrypt(restored.getWebhookUrl()))
                            .isEqualTo("https://hook.example.com/one");
                    assertThat(restored.emailEnabledOrFalse()).isTrue();
                    assertThat(restored.getSmtpHost()).isEqualTo("smtp.example.com");
                    assertThat(restored.getSmtpPort()).isEqualTo(465);
                    assertThat(restored.getSmtpSecurity())
                            .isEqualTo(com.qqmu.jync.model.SmtpSecurity.SSL);
                    assertThat(restored.getEmailFrom()).isEqualTo("jync@example.com");
                    assertThat(restored.getEmailRecipients()).isEqualTo("ops@example.com");
                    assertThat(cryptoUtil.decrypt(restored.getSmtpPassword()))
                            .isEqualTo("mail-pass-123");
                });
    }

    /**
     * The import writes the singleton rows straight through the repository, so without its own
     * validation a package could install settings the page refuses: alerting enabled with no
     * webhook, or a cooldown the evaluator would read as zero. Both leave the alert loop in a
     * state only a hand-edited database can produce.
     */
    @Test
    @DisplayName("an enabled alert config from a package without a webhook is refused")
    void anEnabledAlertConfigFromAPackageWithoutAWebhookIsRefused() {
        seedAdmin();
        AlertConfig config = new AlertConfig();
        config.setId(1L);
        config.setEnabled(true);
        alertConfig.save(config);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOf(ConfigPackageException.class)
                .hasFieldOrPropertyWithValue("messageKey", "error.config.import.alertInvalid");
        assertThat(alertConfig.findAll()).isEmpty();
    }

    @Test
    @DisplayName("an alert cooldown outside the page's range is refused on import")
    void anOutOfRangeAlertCooldownIsRefusedOnImport() {
        seedAdmin();
        AlertConfig config = new AlertConfig();
        config.setId(1L);
        config.setCooldownMinutes(-1);
        alertConfig.save(config);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOf(ConfigPackageException.class)
                .hasFieldOrPropertyWithValue("messageKey", "error.config.import.alertInvalid");
        assertThat(alertConfig.findAll()).isEmpty();
    }

    @Test
    @DisplayName("the alert language travels in the package and defaults when the source has none")
    void theAlertLanguageTravelsInThePackage() {
        seedAdmin();
        AlertConfig config = new AlertConfig();
        config.setId(1L);
        config.setLanguage(AlertConfig.LANGUAGE_EN);
        alertConfig.save(config);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        importService.importPackage(pkg, PASSPHRASE, true);

        assertThat(alertConfig.findAll()).singleElement()
                .satisfies(restored ->
                        assertThat(restored.getLanguage()).isEqualTo(AlertConfig.LANGUAGE_EN));
    }

    @Test
    @DisplayName("an external-auth row that would let nobody in is refused on import")
    void anExternalAuthRowThatLocksEverybodyOutIsRefusedOnImport() {
        seedAdmin();
        OaAuthConfig oa = new OaAuthConfig();
        oa.setId(1L);
        oa.setEnabled(false);
        oa.setLocalLoginEnabled(false);
        oaAuthConfig.save(oa);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOf(ConfigPackageException.class)
                .hasFieldOrPropertyWithValue("messageKey", "error.config.import.oaInvalid");
        assertThat(oaAuthConfig.findAll()).isEmpty();
    }

    @Test
    @DisplayName("an imported external-auth timeout is clamped to the range the login path allows")
    void anImportedExternalAuthTimeoutIsClamped() {
        seedAdmin();
        OaAuthConfig oa = new OaAuthConfig();
        oa.setId(1L);
        oa.setTimeoutMs(1);
        oaAuthConfig.save(oa);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        importService.importPackage(pkg, PASSPHRASE, true);

        assertThat(oaAuthConfig.findAll()).singleElement()
                .satisfies(restored -> {
                    assertThat(restored.getTimeoutMs())
                            .isEqualTo(com.qqmu.jync.service.auth.oa.OaAuthConfigService.MIN_TIMEOUT_MS);
                    // The package never carries the timestamp; an import is a write of the row,
                    // so it must record when, exactly as a page save does.
                    assertThat(restored.getUpdatedAt()).isNotNull();
                });
    }

    @Test
    @DisplayName("runtime tuning and per-target threshold overrides round-trip through the package")
    void runtimeTuningOverridesRoundTrip() {
        seedAdmin();
        systemSettings.save(setting("sync.incremental-parallel-min-rows", "5000"));
        systemSettings.save(setting("sync.incremental-parallel-min-rows-by-target.OPENGAUSS",
                "7000"));
        systemSettings.save(setting("sync.etl.batch-parallelism", "4"));

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        importService.importPackage(pkg, PASSPHRASE, true);

        assertThat(systemSettings.findById("sync.incremental-parallel-min-rows")).get()
                .satisfies(row -> assertThat(row.getValue()).isEqualTo("5000"));
        assertThat(systemSettings.findById(
                "sync.incremental-parallel-min-rows-by-target.OPENGAUSS")).get()
                .satisfies(row -> assertThat(row.getValue()).isEqualTo("7000"));
        assertThat(systemSettings.findById("sync.etl.batch-parallelism")).get()
                .satisfies(row -> assertThat(row.getValue()).isEqualTo("4"));
        // The import refreshes runtime tuning immediately instead of waiting for the 30s poll.
        assertThat(syncProperties.getIncrementalParallelMinRows()).isEqualTo(5000);
        assertThat(syncProperties.incrementalParallelMinRowsFor(
                com.qqmu.jync.model.DatabaseType.OPENGAUSS)).isEqualTo(7000);
        assertThat(syncProperties.getEtl().getBatchParallelism()).isEqualTo(4);
        // Restore the shared test context's runtime tuning for later tests.
        wipeConfiguration();
        systemTuning.refresh();
    }

    @Test
    @DisplayName("a forced-HTTPS setting survives only if the import itself arrived over HTTPS")
    void httpsIsResetWhenTheImportIsPlaintext() {
        seedAdmin();
        systemSettings.save(setting("security.require-https", "true"));

        byte[] pkg = export(false).bytes();
        wipeConfiguration();

        ConfigImportService.ImportResult plaintext =
                importService.importPackage(pkg, PASSPHRASE, false);

        assertThat(plaintext.httpsReset()).isTrue();
        assertThat(plaintext.warningKeys()).contains("warn.config.import.httpsReset");
        assertThat(systemSettings.findById("security.require-https")).get()
                .satisfies(setting -> assertThat(setting.getValue()).isEqualTo("false"));

        wipeConfiguration();
        systemSettings.save(setting("security.require-https", "true"));
        byte[] again = export(false).bytes();
        wipeConfiguration();

        ConfigImportService.ImportResult secure =
                importService.importPackage(again, PASSPHRASE, true);

        assertThat(secure.httpsReset()).isFalse();
        assertThat(systemSettings.findById("security.require-https")).get()
                .satisfies(setting -> assertThat(setting.getValue()).isEqualTo("true"));
    }

    @Test
    @DisplayName("sync state follows only when the package carries it")
    void stateFollowsTheFlag() {
        seedAdmin();
        DatabaseConfig source = databaseConfigs.save(database("src"));
        Project project = new Project();
        project.setName("orders");
        project.setSourceDbId(source.getId());
        project.setSyncConfig("{}");
        projects.save(project);
        SyncProgress progress = new SyncProgress();
        progress.setProjectId(project.getId());
        progress.setObjectType(ObjectType.TABLE);
        progress.setObjectName("orders");
        syncProgress.save(progress);

        ConfigExportService.ConfigPackage withoutState = export(false);
        wipeConfiguration();
        assertThat(importService.importPackage(withoutState.bytes(), PASSPHRASE, true).stateImported())
                .isFalse();
        assertThat(syncProgress.findAll()).isEmpty();

        wipeConfiguration();
        source = databaseConfigs.save(database("src"));
        project = new Project();
        project.setName("orders");
        project.setSourceDbId(source.getId());
        project.setSyncConfig("{}");
        projects.save(project);
        progress = new SyncProgress();
        progress.setProjectId(project.getId());
        progress.setObjectType(ObjectType.TABLE);
        progress.setObjectName("orders");
        syncProgress.save(progress);
        EtlTask task = etlTask(source);
        EtlCheckpoint checkpoint = new EtlCheckpoint();
        checkpoint.setTaskId(task.getId());
        checkpoint.setKeyType(0);
        checkpoint.setKeyValue("42");
        etlCheckpoints.save(checkpoint);

        byte[] withState = export(true).bytes();
        wipeConfiguration();

        ConfigImportService.ImportResult result =
                importService.importPackage(withState, PASSPHRASE, true);

        assertThat(result.stateImported()).isTrue();
        Long newProjectId = projects.findAll().get(0).getId();
        assertThat(syncProgress.findAll()).singleElement()
                .satisfies(restored -> assertThat(restored.getProjectId()).isEqualTo(newProjectId));
        Long newTaskId = etlTasks.findAll().get(0).getId();
        assertThat(etlCheckpoints.findAll()).singleElement()
                .satisfies(restored -> assertThat(restored.getTaskId()).isEqualTo(newTaskId));
    }

    @Test
    @DisplayName("a restored CDC position keeps its baseline flag")
    void aRestoredCdcPositionKeepsItsBaselineFlag() {
        // The flag is what tells a restart that the full baseline already ran. Losing it on
        // import makes every consumer re-run the whole baseline and write its rows a second time.
        seedAdmin();
        DatabaseConfig source = databaseConfigs.save(database("src"));
        Project project = new Project();
        project.setName("orders");
        project.setSourceDbId(source.getId());
        project.setSyncConfig("{}");
        projects.save(project);
        CdcPosition position = new CdcPosition();
        position.setProjectId(project.getId());
        position.setBinlogFile("mysql-bin.000042");
        position.setBinlogPos(1234L);
        position.setBaselineDone(true);
        position.setExternalBaselineTableNames(java.util.List.of("ORDERS"));
        position.setBaselineTableNames(java.util.List.of("ORDERS"));
        position.setBaselineTableAnchors("ORDERS\tmysql-bin.000042:1000");
        cdcPositions.save(position);

        byte[] pkg = export(true).bytes();
        wipeConfiguration();

        importService.importPackage(pkg, PASSPHRASE, true);

        Long newProjectId = projects.findAll().get(0).getId();
        assertThat(cdcPositions.findAll()).singleElement().satisfies(restored -> {
            assertThat(restored.getProjectId()).isEqualTo(newProjectId);
            assertThat(restored.getBinlogFile()).isEqualTo("mysql-bin.000042");
            assertThat(restored.getBinlogPos()).isEqualTo(1234L);
            assertThat(restored.isBaselineDone()).isTrue();
            assertThat(restored.getExternalBaselineTables()).isEqualTo("ORDERS");
            assertThat(restored.getBaselineTables()).isEqualTo("ORDERS");
            assertThat(restored.getBaselineTableAnchors())
                    .isEqualTo("ORDERS\tmysql-bin.000042:1000");
        });
    }

    @Test
    @DisplayName("a renumbered project drops the baseline flag only where the source resource is named after it")
    void aRenumberedProjectDropsTheBaselineFlagForIdNamedResources() {
        // PostgreSQL's replication slot name and YStream's service name embed the project
        // id. Import renumbers projects, so the consumer would ask the source for a slot
        // name it never had; PgLogicalCdcConsumer treats a missing slot at a committed LSN
        // as a purged stream and parks the project for a manual rebuild. Dropping the flag
        // makes it create the new slot and run the baseline instead. Binlog/SCN/LSN
        // positions are plain source coordinates, so they stay valid across the renumber
        // and re-running their baseline is exactly the full load this restore avoids.
        seedAdmin();
        DatabaseConfig source = databaseConfigs.save(database("src"));
        long pgExportId = savePositionedProject(source, "orders-pg",
                "{\"captureStrategy\":\"PG_LOGICAL_CDC\"}",
                position -> position.setLsn("0/16B3748"));
        long binlogExportId = savePositionedProject(source, "orders-binlog",
                "{\"captureStrategy\":\"BINLOG_CDC\"}", position -> {
                    position.setBinlogFile("mysql-bin.000042");
                    position.setBinlogPos(1234L);
                });
        long ystreamExportId = savePositionedProject(source, "orders-ystream",
                "{\"captureStrategy\":\"YSTREAM_CDC\"}",
                position -> position.setLsn("0/2A"));

        byte[] pkg = export(true).bytes();
        wipeConfiguration();

        importService.importPackage(pkg, PASSPHRASE, true);

        // The premise of the test: the import really did assign different ids.
        assertThat(projects.findAll()).extracting(Project::getId)
                .doesNotContain(pgExportId, binlogExportId, ystreamExportId);

        Map<String, CdcPosition> byProjectName = new HashMap<>();
        Map<Long, String> names = projects.findAll().stream()
                .collect(Collectors.toMap(Project::getId, Project::getName));
        for (CdcPosition restored : cdcPositions.findAll()) {
            byProjectName.put(names.get(restored.getProjectId()), restored);
        }

        assertThat(byProjectName.get("orders-pg").isBaselineDone())
                .as("the restored PG position cannot belong to the new slot name").isFalse();
        assertThat(byProjectName.get("orders-pg").getLsn()).isEqualTo("0/16B3748");
        assertThat(byProjectName.get("orders-ystream").isBaselineDone())
                .as("the YStream service name embeds the project id too").isFalse();
        assertThat(byProjectName.get("orders-binlog").isBaselineDone())
                .as("a binlog position is portable across instances").isTrue();
        assertThat(byProjectName.get("orders-binlog").getBinlogFile())
                .isEqualTo("mysql-bin.000042");
    }

    @Test
    @DisplayName("the change log of the exporting database is not part of the package")
    void theChangeLogStaysOutOfTheImport() {
        seedAdmin();
        ChangeLog log = new ChangeLog();
        log.setProjectId(1L);
        log.setObjectType(ObjectType.TABLE);
        log.setChangeType(ChangeType.INSERT);
        log.setOccurredAt(Instant.now());
        changeLogs.save(log);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        ChangeLog kept = new ChangeLog();
        kept.setProjectId(2L);
        kept.setObjectType(ObjectType.TABLE);
        kept.setChangeType(ChangeType.UPDATE);
        kept.setOccurredAt(Instant.now());
        changeLogs.save(kept);

        importService.importPackage(pkg, PASSPHRASE, true);

        assertThat(changeLogs.findAll()).singleElement()
                .satisfies(remaining -> assertThat(remaining.getProjectId()).isEqualTo(2L));
    }

    @Test
    @DisplayName("secrets are re-encrypted with this deployment's key")
    void secretsAreTranslatedToTheTargetKey() {
        String sourcePassword = syncProperties.getCryptoPassword();
        String sourceSalt = syncProperties.getCryptoSalt();
        try {
            DatabaseConfig db = database("src");
            db.setPassword(cryptoUtil.encrypt("db-secret"));
            databaseConfigs.save(db);
            seedAdmin();

            byte[] pkg = export(false).bytes();
            wipeConfiguration();
            users.deleteAll();

            cryptoUtil.rotateTo("target-key-material", "fedcba9876543210");
            importService.importPackage(pkg, PASSPHRASE, true);

            DatabaseConfig restored = databaseConfigs.findAll().get(0);
            assertThat(restored.getPassword()).isNotEqualTo("db-secret");
            assertThat(cryptoUtil.decrypt(restored.getPassword())).isEqualTo("db-secret");
        } finally {
            cryptoUtil.rotateTo(sourcePassword, sourceSalt);
        }
    }

    @Test
    @DisplayName("an invalid cron in a package is refused before anything is written")
    void anInvalidCronIsRefused() {
        seedAdmin();
        DatabaseConfig source = databaseConfigs.save(database("src"));
        EtlTask task = etlTask(source);
        task.setCronExpression("not-a-valid-cron");
        etlTasks.save(task);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        users.deleteAll();

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOf(ConfigPackageException.class)
                .hasFieldOrPropertyWithValue("messageKey", "error.config.import.cronInvalid");
        assertThat(databaseConfigs.findAll()).isEmpty();
        assertThat(etlTasks.findAll()).isEmpty();
    }

    @Test
    @DisplayName("an IoTDB ETL task with a non-APPEND mode is refused")
    void anIotdbEtlTaskMustUseAppend() {
        seedAdmin();
        DatabaseConfig source = databaseConfigs.save(database("src"));
        DatabaseConfig iotdb = database("iot-target");
        iotdb.setType(DatabaseType.IOTDB);
        iotdb.setPort(6667);
        iotdb = databaseConfigs.save(iotdb);
        EtlTask task = etlTask(source);
        task.setTargetDbId(iotdb.getId());
        task.setWriteMode(com.qqmu.jync.model.EtlWriteMode.OVERWRITE);
        etlTasks.save(task);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        users.deleteAll();

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOf(ConfigPackageException.class)
                .hasFieldOrPropertyWithValue("messageKey", "error.etl.iotdb.writeMode");
        assertThat(etlTasks.findAll()).isEmpty();
    }

    @Test
    @DisplayName("a wrong passphrase and a foreign file are refused by name")
    void badPackagesAreRefused() {
        assertThatThrownBy(() -> importService.importPackage(
                new byte[] {'P', 'K', 3, 4}, PASSPHRASE, true))
                .isInstanceOf(ConfigPackageException.class)
                .hasFieldOrPropertyWithValue("messageKey", "error.config.import.badFormat");

        seedAdmin();
        byte[] pkg = export(false).bytes();
        assertThatThrownBy(() -> importService.importPackage(pkg, "wrong passphrase".toCharArray(), true))
                .isInstanceOf(ConfigPackageException.class)
                .hasFieldOrPropertyWithValue("messageKey", "error.config.import.badPassphrase");
    }

    @Test
    @DisplayName("a package written with the shipped default key says so in its warnings")
    void theDefaultSourceKeyIsCalledOut() {
        seedAdmin();
        ConfigImportService.ImportResult result =
                importService.importPackage(export(false).bytes(), PASSPHRASE, true);

        if (cryptoUtil.isUsingDefaultKey()) {
            assertThat(result.warningKeys()).contains("warn.config.import.defaultSourceKey");
        }
    }

    @Test
    @DisplayName("a committed import re-arms the running process")
    void aCommittedImportRearmsTheRuntime() {
        seedAdmin();
        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        users.deleteAll();

        importService.importPackage(pkg, PASSPHRASE, true);

        verify(runtime).rearm();
    }

    @Test
    @DisplayName("a refused import leaves the running process alone")
    void aRefusedImportDoesNotRearmTheRuntime() {
        seedAdmin();
        databaseConfigs.save(database("existing"));
        byte[] pkg = export(false).bytes();

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOf(ConfigPackageException.class);

        verify(runtime, never()).rearm();
    }

    // --- fixtures ------------------------------------------------------------------------

    @Test
    @DisplayName("a connection pool size survives export and import")
    void poolSizeSurvivesExportAndImport() {
        seedAdmin();
        DatabaseConfig src = database("pooled");
        src.setPoolSize(12);
        databaseConfigs.save(src);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        users.deleteAll();
        importService.importPackage(pkg, PASSPHRASE, true);

        assertThat(databaseConfigs.findAll()).singleElement()
                .satisfies(db -> assertThat(db.getPoolSize()).isEqualTo(12));
    }

    @Test
    @DisplayName("duplicate connection names in a package are refused")
    void duplicateConnectionNamesAreRefused() {
        seedAdmin();
        databaseConfigs.save(database("dup"));
        databaseConfigs.save(database("dup"));

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        users.deleteAll();

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOf(ConfigPackageException.class)
                .hasFieldOrPropertyWithValue("messageKey",
                        "error.config.import.connectionInvalid");
        assertThat(databaseConfigs.findAll()).isEmpty();
    }

    @Test
    @DisplayName("a workflow cycle in a package is refused")
    void aWorkflowCycleIsRefused() {
        seedAdmin();
        DatabaseConfig source = databaseConfigs.save(database("src"));
        EtlTask task = etlTask(source);
        task = etlTasks.save(task);
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setName("cyclic");
        workflow.setOwnerUsername("admin");
        workflow.setEnabled(true);
        workflow = etlWorkflows.save(workflow);
        EtlWorkflowNode a = new EtlWorkflowNode();
        a.setWorkflowId(workflow.getId());
        a.setNodeName("a");
        a.setKind(EtlWorkflowNodeKind.TASK);
        a.setTaskId(task.getId());
        a = etlWorkflowNodes.save(a);
        EtlWorkflowNode b = new EtlWorkflowNode();
        b.setWorkflowId(workflow.getId());
        b.setNodeName("b");
        b.setKind(EtlWorkflowNodeKind.TASK);
        b.setTaskId(task.getId());
        b = etlWorkflowNodes.save(b);
        EtlWorkflowEdge ab = new EtlWorkflowEdge();
        ab.setWorkflowId(workflow.getId());
        ab.setFromNodeId(a.getId());
        ab.setToNodeId(b.getId());
        ab.setCondition(EtlWorkflowEdgeCondition.SUCCESS);
        etlWorkflowEdges.save(ab);
        EtlWorkflowEdge ba = new EtlWorkflowEdge();
        ba.setWorkflowId(workflow.getId());
        ba.setFromNodeId(b.getId());
        ba.setToNodeId(a.getId());
        ba.setCondition(EtlWorkflowEdgeCondition.SUCCESS);
        etlWorkflowEdges.save(ba);

        byte[] pkg = export(false).bytes();
        wipeConfiguration();
        users.deleteAll();

        assertThatThrownBy(() -> importService.importPackage(pkg, PASSPHRASE, true))
                .isInstanceOf(ConfigPackageException.class)
                .hasFieldOrPropertyWithValue("messageKey", "error.etl.workflow.cycle");
        assertThat(etlWorkflows.findAll()).isEmpty();
    }

    private DatabaseConfig database(String name) {
        DatabaseConfig db = new DatabaseConfig();
        db.setName(name);
        db.setType(DatabaseType.MYSQL);
        db.setHost("localhost");
        db.setPort(3306);
        db.setDatabaseName(name);
        db.setUsername("app");
        db.setPassword(cryptoUtil.encrypt("plain-password"));
        return db;
    }

    /** Saves a project with the given stored config plus a baseline-complete CDC position. */
    private long savePositionedProject(DatabaseConfig source, String name, String syncConfig,
                                       java.util.function.Consumer<CdcPosition> positionParts) {
        Project project = new Project();
        project.setName(name);
        project.setSourceDbId(source.getId());
        project.setSyncConfig(syncConfig);
        projects.save(project);
        CdcPosition position = new CdcPosition();
        position.setProjectId(project.getId());
        position.setBaselineDone(true);
        positionParts.accept(position);
        cdcPositions.save(position);
        return project.getId();
    }

    private EtlTask etlTask(DatabaseConfig source) {
        EtlTask task = new EtlTask();
        task.setName("nightly");
        task.setSourceDbId(source.getId());
        task.setTargetDbId(source.getId());
        task.setSourceSql("select 1");
        task.setTargetTable("t");
        return etlTasks.save(task);
    }

    private static AppUser user(String name, String hash, UserRole role) {
        AppUser user = new AppUser();
        user.setUsername(name);
        user.setPasswordHash(hash);
        user.setRole(role);
        return user;
    }

    private static SystemSetting setting(String key, String value) {
        SystemSetting setting = new SystemSetting();
        setting.setKey(key);
        setting.setValue(value);
        setting.setUpdatedAt(Instant.now());
        return setting;
    }
}
