package com.qqmu.jync.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.AlertStateRepository;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.ChunkCheckpointRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.SyncProgressRepository;
import com.qqmu.jync.repository.TaskMetricSampleRepository;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.metadata.MetadataReaderFactory;
import com.qqmu.jync.service.metadata.MetadataSnapshotService;
import com.qqmu.jync.service.projection.redis.RedisProjectionPolicy;
import com.qqmu.jync.service.task.SyncScheduler;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskRunner;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * Enabling extra targets must choose the log strategy the source actually supports. Forcing
 * binlog made every non-MySQL source unstartable; a source with no log engine at all must be
 * refused up front instead of persisting a strategy that can only fail on start.
 */
class ProjectServiceFanoutTest {

    private ProjectRepository projectRepository;
    private DatabaseConfigRepository databaseConfigRepository;
    private SyncContextFactory contextFactory;
    private SyncTaskStore taskStore;
    private CdcPositionStore positionStore;
    private SyncProgressRepository progressRepository;
    private com.qqmu.jync.repository.FanoutProgressRepository fanoutProgressRepository;
    private com.qqmu.jync.repository.FanoutPositionRepository fanoutPositionRepository;
    private ProjectService service;

    @BeforeEach
    void setUp() {
        projectRepository = mock(ProjectRepository.class);
        databaseConfigRepository = mock(DatabaseConfigRepository.class);
        contextFactory = mock(SyncContextFactory.class);
        taskStore = mock(SyncTaskStore.class);
        positionStore = mock(CdcPositionStore.class);
        progressRepository = mock(SyncProgressRepository.class);
        fanoutProgressRepository = mock(com.qqmu.jync.repository.FanoutProgressRepository.class);
        fanoutPositionRepository = mock(com.qqmu.jync.repository.FanoutPositionRepository.class);
        service = new ProjectService(projectRepository, databaseConfigRepository,
                progressRepository, mock(ChangeLogRepository.class),
                mock(ChunkCheckpointRepository.class), mock(DataSourceManager.class),
                mock(MetadataReaderFactory.class), mock(MetadataSnapshotService.class),
                contextFactory, mock(SyncScheduler.class), mock(SyncTaskRunner.class),
                taskStore, mock(SyncEngine.class), mock(SyncLockService.class),
                mock(AdminAuditService.class), mock(CdcConsumerManager.class),
                mock(SyncStateWriter.class), positionStore,
                mock(TaskMetricSampleRepository.class), mock(AlertStateRepository.class),
                new SyncProperties(), mock(RedisProjectionPolicy.class));
        when(taskStore.find(anyLong())).thenReturn(Optional.empty());
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        org.springframework.test.util.ReflectionTestUtils.setField(service, "fanoutProgress",
                fanoutProgressRepository);
        org.springframework.test.util.ReflectionTestUtils.setField(service, "fanoutPositions",
                fanoutPositionRepository);
    }

    private static com.qqmu.jync.model.FanoutProgress fanoutRow(long targetId, boolean done) {
        com.qqmu.jync.model.FanoutProgress row = new com.qqmu.jync.model.FanoutProgress();
        row.setProjectId(1L);
        row.setTargetDbId(targetId);
        row.setObjectType(com.qqmu.jync.model.ObjectType.TABLE);
        row.setObjectName("orders");
        row.setInitialLoadDone(done);
        row.setRowsSyncedTotal(done ? 10L : 0L);
        row.setLastSyncTime(done ? java.time.Instant.parse("2026-11-26T07:00:00Z") : null);
        return row;
    }

    @Test
    void tableProgressAggregatesEveryFanoutTarget() {
        Project project = project(DatabaseType.MYSQL);
        project.setEnabled(false);
        SyncConfig config = givenConfig(CaptureStrategy.BINLOG_CDC);
        config.getTables().add("orders");
        config.setFanoutTargetDbIds(List.of(3L));
        org.mockito.Mockito.when(fanoutProgressRepository.findByProjectId(1L))
                .thenReturn(List.of(fanoutRow(2L, true), fanoutRow(3L, true)));

        List<ProjectService.TableSyncStatus> statuses =
                service.findTableSyncStatuses(1L, config);

        assertThat(statuses).hasSize(1);
        ProjectService.TableSyncStatus status = statuses.get(0);
        assertThat(status.targetsDone()).isEqualTo(2);
        assertThat(status.targetsTotal()).isEqualTo(2);
        assertThat(status.state()).isEqualTo(ProjectService.SyncState.COMPLETED);
        assertThat(status.rowsSyncedTotal()).isEqualTo(10L);
    }

    @Test
    void aPartlyLoadedFanoutTableIsNotReportedComplete() {
        Project project = project(DatabaseType.MYSQL);
        project.setEnabled(false);
        SyncConfig config = givenConfig(CaptureStrategy.BINLOG_CDC);
        config.getTables().add("orders");
        config.setFanoutTargetDbIds(List.of(3L));
        org.mockito.Mockito.when(fanoutProgressRepository.findByProjectId(1L))
                .thenReturn(List.of(fanoutRow(2L, true), fanoutRow(3L, false)));

        ProjectService.TableSyncStatus status =
                service.findTableSyncStatuses(1L, config).get(0);

        assertThat(status.targetsDone()).isEqualTo(1);
        assertThat(status.state()).isEqualTo(ProjectService.SyncState.INCOMPLETE);
    }

    private Project project(DatabaseType sourceType) {
        Project project = new Project();
        project.setId(1L);
        project.setName("fan");
        project.setSourceDbId(5L);
        project.setTargetDbId(2L);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        DatabaseConfig source = new DatabaseConfig();
        source.setId(5L);
        source.setName("src");
        source.setType(sourceType);
        when(databaseConfigRepository.findById(5L)).thenReturn(Optional.of(source));
        return project;
    }

    private SyncConfig givenConfig(CaptureStrategy strategy) {
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(strategy);
        when(contextFactory.parseConfig(any())).thenReturn(config);
        return config;
    }

    private SyncConfig savedConfig() {
        ArgumentCaptor<SyncConfig> captured = ArgumentCaptor.forClass(SyncConfig.class);
        verify(contextFactory).serializeConfig(captured.capture());
        return captured.getValue();
    }

    @Test
    void aPollingMysqlProjectSwitchesToBinlog() {
        project(DatabaseType.MYSQL);
        givenConfig(CaptureStrategy.POLLING);

        service.configureFanout(1L, List.of(3L));

        SyncConfig saved = savedConfig();
        assertThat(saved.getCaptureStrategy()).isEqualTo(CaptureStrategy.BINLOG_CDC);
        assertThat(saved.getFanoutTargetDbIds()).containsExactly(3L);
        verify(positionStore).delete(1L);
    }

    @Test
    void aPollingPostgresProjectSwitchesToItsOwnLogEngine() {
        project(DatabaseType.POSTGRESQL);
        givenConfig(CaptureStrategy.POLLING);

        service.configureFanout(1L, List.of(3L));

        assertThat(savedConfig().getCaptureStrategy())
                .isEqualTo(CaptureStrategy.PG_LOGICAL_CDC);
    }

    @Test
    void anExistingLogStrategyIsKept() {
        project(DatabaseType.POSTGRESQL);
        givenConfig(CaptureStrategy.PG_LOGICAL_CDC);

        service.configureFanout(1L, List.of(3L));

        assertThat(savedConfig().getCaptureStrategy())
                .isEqualTo(CaptureStrategy.PG_LOGICAL_CDC);
    }

    @Test
    void aSourceWithoutALogEngineIsRefused() {
        project(DatabaseType.MONGODB);
        givenConfig(CaptureStrategy.POLLING);

        assertThatThrownBy(() -> service.configureFanout(1L, List.of(3L)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.fanout.requires.binlog");
        verify(positionStore, never()).delete(anyLong());
    }

    @Test
    void removingEveryExtraTargetAlsoDropsTheAnchor() {
        Project project = project(DatabaseType.MYSQL);
        SyncConfig config = givenConfig(CaptureStrategy.BINLOG_CDC);
        config.setFanoutTargetDbIds(new java.util.ArrayList<>(List.of(3L)));

        service.configureFanout(1L, List.of());

        assertThat(savedConfig().getFanoutTargetDbIds()).isEmpty();
        verify(positionStore).delete(1L);
        verify(fanoutPositionRepository).deleteByProjectIdAndTargetDbId(1L, 3L);
        verify(fanoutProgressRepository).deleteByProjectIdAndTargetDbId(1L, 3L);
    }

    @Test
    void anUnchangedTargetKeepsItsPositionAndProgress() {
        project(DatabaseType.MYSQL);
        SyncConfig config = givenConfig(CaptureStrategy.BINLOG_CDC);
        config.setFanoutTargetDbIds(new java.util.ArrayList<>(List.of(3L)));

        service.configureFanout(1L, List.of(3L));

        verify(fanoutPositionRepository, never())
                .deleteByProjectIdAndTargetDbId(anyLong(), anyLong());
        verify(fanoutProgressRepository, never())
                .deleteByProjectIdAndTargetDbId(anyLong(), anyLong());
    }

    @Test
    void aRedisTransportRequiresAConfiguredSingleNodeTarget() {
        project(DatabaseType.MYSQL);
        givenConfig(CaptureStrategy.BINLOG_CDC);
        var redisTargets = mock(com.qqmu.jync.service.projection.redis.RedisTargetService.class);
        when(redisTargets.find(9L)).thenReturn(Optional.empty());
        org.springframework.test.util.ReflectionTestUtils.setField(service, "redisTargets",
                redisTargets);

        assertThatThrownBy(() -> service.configureFanout(1L, List.of(3L), "REDIS", 9L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.fanout.redisTarget.invalid");
        verify(positionStore, never()).delete(anyLong());
    }

    @Test
    void aClusterRedisTargetIsRefusedAsTheRelay() {
        project(DatabaseType.MYSQL);
        givenConfig(CaptureStrategy.BINLOG_CDC);
        var redisTargets = mock(com.qqmu.jync.service.projection.redis.RedisTargetService.class);
        com.qqmu.jync.model.RedisTarget cluster = new com.qqmu.jync.model.RedisTarget();
        cluster.setId(9L);
        cluster.setName("redis-cluster");
        cluster.setClusterMode(true);
        when(redisTargets.find(9L)).thenReturn(Optional.of(cluster));
        org.springframework.test.util.ReflectionTestUtils.setField(service, "redisTargets",
                redisTargets);

        assertThatThrownBy(() -> service.configureFanout(1L, List.of(3L), "REDIS", 9L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.fanout.redisTarget.cluster");
    }

    @Test
    void theChosenRedisRelayIsSavedWithTheExtraTargets() {
        project(DatabaseType.MYSQL);
        givenConfig(CaptureStrategy.BINLOG_CDC);
        var redisTargets = mock(com.qqmu.jync.service.projection.redis.RedisTargetService.class);
        com.qqmu.jync.model.RedisTarget redis = new com.qqmu.jync.model.RedisTarget();
        redis.setId(9L);
        redis.setName("redis-1");
        when(redisTargets.find(9L)).thenReturn(Optional.of(redis));
        org.springframework.test.util.ReflectionTestUtils.setField(service, "redisTargets",
                redisTargets);

        service.configureFanout(1L, List.of(3L), "redis", 9L);

        SyncConfig saved = savedConfig();
        assertThat(saved.getFanoutTransport()).isEqualTo("REDIS");
        assertThat(saved.getFanoutRedisTargetId()).isEqualTo(9L);
        verify(positionStore).delete(1L);
    }

    @Test
    void kafkaFanoutTargetsAreSavedEvenWithoutAnExtraJdbcTarget() {
        project(DatabaseType.MYSQL);
        givenConfig(CaptureStrategy.BINLOG_CDC);
        com.qqmu.jync.repository.KafkaTargetRepository kafkaRepository =
                mock(com.qqmu.jync.repository.KafkaTargetRepository.class);
        com.qqmu.jync.model.KafkaTarget kafka = new com.qqmu.jync.model.KafkaTarget();
        kafka.setId(8L);
        kafka.setName("events");
        when(kafkaRepository.findById(8L)).thenReturn(Optional.of(kafka));
        org.springframework.test.util.ReflectionTestUtils.setField(service,
                "kafkaTargetRepository", kafkaRepository);

        service.configureFanout(1L, List.of(), List.of(8L), "SPOOL", null);

        SyncConfig saved = savedConfig();
        assertThat(saved.getFanoutKafkaTargetIds()).containsExactly(8L);
        assertThat(saved.getFanoutTargetDbIds()).isEmpty();
        assertThat(saved.getFanoutTransport()).isEqualTo("SPOOL");
        verify(positionStore).delete(1L);
    }

    @Test
    void rocketMqFanoutTargetsAreAcceptedToo() {
        project(DatabaseType.MYSQL);
        givenConfig(CaptureStrategy.BINLOG_CDC);
        com.qqmu.jync.repository.KafkaTargetRepository kafkaRepository =
                mock(com.qqmu.jync.repository.KafkaTargetRepository.class);
        com.qqmu.jync.model.KafkaTarget rocket = new com.qqmu.jync.model.KafkaTarget();
        rocket.setId(8L);
        rocket.setName("rocket-events");
        rocket.setMqType(com.qqmu.jync.model.MqType.ROCKETMQ);
        when(kafkaRepository.findById(8L)).thenReturn(Optional.of(rocket));
        org.springframework.test.util.ReflectionTestUtils.setField(service,
                "kafkaTargetRepository", kafkaRepository);

        service.configureFanout(1L, List.of(), List.of(8L), "SPOOL", null);

        assertThat(savedConfig().getFanoutKafkaTargetIds()).containsExactly(8L);
    }

    @Test
    void anUnchangedTargetListDoesNotResetTheAnchor() {
        Project project = project(DatabaseType.MYSQL);
        project.setSyncConfig("{}");
        SyncConfig config = givenConfig(CaptureStrategy.BINLOG_CDC);
        config.setFanoutTargetDbIds(new java.util.ArrayList<>(List.of(3L)));

        service.configureFanout(1L, List.of(3L));

        verify(positionStore, never()).delete(anyLong());
    }
}
