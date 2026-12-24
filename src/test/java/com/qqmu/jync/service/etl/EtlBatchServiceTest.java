package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.test.util.ReflectionTestUtils;

import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.connection.DataSourceManager;

/**
 * Batch settings are the head of the group: name, one connection pair, one cron. The rules that
 * matter are the ones a form can violate after the batch already owns members — moving the pair
 * silently, enabling an empty group, or deleting a batch whose tables are mid-run.
 */
class EtlBatchServiceTest {

    private final EtlBatchRepository batchRepository = mock(EtlBatchRepository.class);
    private final EtlBatchRunRepository batchRunRepository = mock(EtlBatchRunRepository.class);
    private final EtlTaskRepository taskRepository = mock(EtlTaskRepository.class);
    private final DatabaseConfigService databaseConfigService = mock(DatabaseConfigService.class);
    private final EtlTaskService taskService = mock(EtlTaskService.class);
    private final EtlCheckpointStore checkpointStore = mock(EtlCheckpointStore.class);
    private final DataSourceManager dataSourceManager = mock(DataSourceManager.class);
    private final EtlExecutionGuard guard = new EtlExecutionGuard();
    private final com.qqmu.jync.service.metadata.ConnectionCatalogService catalogService =
            mock(com.qqmu.jync.service.metadata.ConnectionCatalogService.class);
    private final com.qqmu.jync.service.converter.SqlDialectFactory dialectFactory =
            mock(com.qqmu.jync.service.converter.SqlDialectFactory.class);
    private final ApplicationEventPublisher events = mock(ApplicationEventPublisher.class);

    private EtlBatchService service;

    @BeforeEach
    void setUp() {
        service = new EtlBatchService(batchRepository, batchRunRepository, mock(EtlProgressStore.class), new EtlRunControl(0), taskRepository, databaseConfigService,
                taskService, checkpointStore, dataSourceManager, guard, catalogService,
                dialectFactory, Runnable::run, events);
        // The creation path builds each member's default SELECT through the source dialect.
        when(dialectFactory.forType(any(), any(), any()))
                .thenReturn(new com.qqmu.jync.service.converter.GenericSqlDialect());
    }

    @Test
    void nameIsRequired() {
        assertThatThrownBy(() -> service.saveSettings(new EtlBatch(), AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.batch.name.required");
        verify(batchRepository, never()).save(any());
    }

    @Test
    void nameIsCapped() {
        EtlBatch form = form();
        form.setName("x".repeat(129));

        assertThatThrownBy(() -> service.saveSettings(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.batch.name.tooLong");
    }

    @Test
    void bothConnectionsAreRequired() {
        EtlBatch form = form();
        form.setSourceDbId(null);

        assertThatThrownBy(() -> service.saveSettings(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.connection.required");
    }

    @Test
    void theSourceAndTargetMustDiffer() {
        DatabaseConfig same = config(1L, DatabaseType.MYSQL);
        when(databaseConfigService.findById(1L)).thenReturn(Optional.of(same));
        EtlBatch form = form();
        form.setTargetDbId(1L);

        assertThatThrownBy(() -> service.saveSettings(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.same.database");
    }

    @Test
    void aNativeMongoSourceCannotBeUsedForABatch() {
        DatabaseConfig mongo = config(1L, DatabaseType.MONGODB_NATIVE);
        DatabaseConfig target = config(2L, DatabaseType.MYSQL);
        when(databaseConfigService.findById(1L)).thenReturn(Optional.of(mongo));
        when(databaseConfigService.findById(2L)).thenReturn(Optional.of(target));

        assertThatThrownBy(() -> service.saveSettings(form(), AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.batch.sourceJdbcOnly");
        verify(batchRepository, never()).save(any());
    }

    @Test
    void aReadOnlyConnectionCannotBeTheBatchTarget() {
        DatabaseConfig source = config(1L, DatabaseType.MYSQL);
        DatabaseConfig target = config(2L, DatabaseType.MONGODB);
        when(databaseConfigService.findById(1L)).thenReturn(Optional.of(source));
        when(databaseConfigService.findById(2L)).thenReturn(Optional.of(target));

        assertThatThrownBy(() -> service.saveSettings(form(), AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.target.readOnly");
    }

    @Test
    void anInvalidCronIsRejected() {
        EtlBatch form = form();
        form.setCronExpression("every night");

        assertThatThrownBy(() -> service.saveSettings(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.cron.invalid");
    }

    @Test
    void enablingRequiresACron() {
        EtlBatch batch = batch(5L);
        batch.setCronExpression(null);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));

        assertThatThrownBy(() -> service.setEnabled(5L, true, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.cron.required");
    }

    /**
     * Same gap as a standalone task: a batch row from before save-time validation can hold an
     * unparseable cron. The scheduler then refuses the trigger, but the page keeps showing the
     * batch as scheduled and none of its tables ever runs again.
     */
    @Test
    void enablingRejectsACronTheSchedulerCannotParse() {
        EtlBatch batch = batch(5L);
        batch.setCronExpression("every night");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L))
                .thenReturn(List.of(member(9L, 5L)));

        assertThatThrownBy(() -> service.setEnabled(5L, true, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.cron.invalid");
    }

    @Test
    void enablingRequiresAtLeastOneTable() {
        EtlBatch batch = batch(5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of());

        assertThatThrownBy(() -> service.setEnabled(5L, true, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.batch.empty");
    }

    @Test
    void parallelismIsValidatedAndSaved() {
        EtlBatch form = form();
        form.setParallelism(9);
        assertThatThrownBy(() -> service.saveSettings(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.batch.parallelism.invalid");
        form.setParallelism(0);
        assertThatThrownBy(() -> service.saveSettings(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.batch.parallelism.invalid");

        EtlBatch stored = batch(5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(stored));
        when(batchRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));
        EtlBatch edit = form();
        edit.setId(5L);
        edit.setParallelism(4);
        EtlBatch saved = service.saveSettings(edit, AccessGuard.system());
        assertThat(saved.getParallelism()).isEqualTo(4);
    }

    @Test
    void editingSettingsNeverMovesTheBatchToOtherConnections() {
        EtlBatch stored = batch(5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(stored));
        when(batchRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        EtlBatch edit = form();
        edit.setId(5L);
        edit.setName("renamed");
        edit.setSourceDbId(3L);
        edit.setTargetDbId(4L);

        EtlBatch saved = service.saveSettings(edit, AccessGuard.system());

        assertThat(saved.getSourceDbId()).isEqualTo(1L);
        assertThat(saved.getTargetDbId()).isEqualTo(2L);
        assertThat(saved.getName()).isEqualTo("renamed");
    }

    /**
     * Clearing the cron of a running batch leaves {@code enabled=true} on a batch the scheduler
     * just cancelled, and nothing re-registers it: the page keeps claiming the batch is scheduled
     * while it silently never runs again. Enabling requires a cron, so editing must not remove it.
     */
    @Test
    void anEnabledBatchCannotLoseItsCron() {
        EtlBatch stored = batch(5L);
        stored.setEnabled(true);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(stored));

        EtlBatch edit = form();
        edit.setId(5L);
        edit.setDescription("renamed");
        edit.setCronExpression(" ");

        assertThatThrownBy(() -> service.saveSettings(edit, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.cron.required");
        verify(batchRepository, never()).save(any());
    }

    /**
     * A batch run loaded its member list when it started; deleting a member mid-run makes the
     * runner execute a row that no longer exists and clears the checkpoint of a task that is
     * still writing one. {@link EtlBatchService#delete} refuses in this state; so must removal.
     */
    @Test
    void removingAMemberIsRefusedWhileTheBatchRuns() {
        EtlBatch batch = batch(5L);
        EtlTask member = member(7L, 5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findById(7L)).thenReturn(Optional.of(member));
        guard.tryAcquire("batch:5");

        assertThatThrownBy(() -> service.removeMember(5L, 7L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.batch.running");
        verify(taskRepository, never()).delete(any());
    }

    @Test
    void deletingABatchRemovesItsMembersAndTheirCheckpoints() {
        EtlBatch batch = batch(5L);
        EtlTask first = member(7L, 5L);
        EtlTask second = member(8L, 5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(first, second));

        service.delete(5L, AccessGuard.system());

        verify(checkpointStore).clear(7L);
        verify(checkpointStore).clear(8L);
        verify(taskRepository).deleteAll(List.of(first, second));
        verify(batchRepository).delete(batch);
        verify(events).publishEvent(any(EtlBatchChangedEvent.class));
    }

    @Test
    void deletingIsRefusedWhileAMemberRuns() {
        EtlBatch batch = batch(5L);
        EtlTask running = member(7L, 5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(running));
        guard.tryAcquire(7L);

        assertThatThrownBy(() -> service.delete(5L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.batch.memberRunning");
        verify(batchRepository, never()).delete(any());
    }

    @Test
    void deletingIsRefusedWhileTheBatchItselfRuns() {
        EtlBatch batch = batch(5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        guard.tryAcquire("batch:5");

        assertThatThrownBy(() -> service.delete(5L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.batch.running");
    }

    // ── 批量修改导入模式 ────────────────────────────────────────────────────────

    @Test
    void bulkWriteModeAppliesSharedKeysAndClearsEachCheckpoint() {
        EtlBatch batch = batch(5L);
        EtlTask first = member(7L, 5L);
        first.setTargetTable("t1");
        EtlTask second = member(8L, 5L);
        second.setTargetTable("t2");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(first, second));
        stubConnections();

        int changed = service.setMembersWriteMode(5L, EtlWriteMode.UPSERT, "id",
                AccessGuard.system());

        assertThat(changed).isEqualTo(2);
        assertThat(first.getWriteMode()).isEqualTo(EtlWriteMode.UPSERT);
        assertThat(first.getUpsertKeyColumns()).isEqualTo("id");
        assertThat(second.getUpsertKeyColumns()).isEqualTo("id");
        verify(checkpointStore).clear(7L);
        verify(checkpointStore).clear(8L);
        verify(taskRepository).save(first);
        verify(taskRepository).save(second);
        // Bulk mode must not wake the scheduler/workflow listeners once per member.
        verify(events, never()).publishEvent(any(EtlTaskChangedEvent.class));
    }

    @Test
    void bulkUpsertUsesEachTablesPrimaryKeyWhenNoKeysAreGiven() {
        EtlBatch batch = batch(5L);
        EtlTask first = member(7L, 5L);
        first.setTargetTable("t1");
        EtlTask second = member(8L, 5L);
        second.setTargetTable("t2");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(first, second));
        when(catalogService.primaryKeys(1L, List.of("t1", "t2")))
                .thenReturn(Map.of("t1", List.of("id"), "t2", List.of("code")));
        stubConnections();

        service.setMembersWriteMode(5L, EtlWriteMode.UPSERT, null, AccessGuard.system());

        assertThat(first.getUpsertKeyColumns()).isEqualTo("id");
        assertThat(second.getUpsertKeyColumns()).isEqualTo("code");
    }

    @Test
    void bulkUpsertNamesTablesWithoutAPrimaryKey() {
        EtlBatch batch = batch(5L);
        EtlTask first = member(7L, 5L);
        first.setTargetTable("t1");
        EtlTask second = member(8L, 5L);
        second.setTargetTable("t2");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(first, second));
        when(catalogService.primaryKeys(1L, List.of("t1", "t2")))
                .thenReturn(Map.of("t1", List.of("id"), "t2", List.of()));
        stubConnections();

        assertThatThrownBy(() -> service.setMembersWriteMode(5L, EtlWriteMode.UPSERT, null,
                AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("error.etl.batch.upsertKeys.missing")
                .hasMessageContaining("t2");
        verify(taskRepository, never()).save(any());
    }

    @Test
    void bulkModeRefusesRangeOverwriteWhichNeedsAPerTableRange() {
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch(5L)));

        assertThatThrownBy(() -> service.setMembersWriteMode(5L,
                EtlWriteMode.RANGE_OVERWRITE, null, AccessGuard.system()))
                .hasMessage("error.etl.batch.rangeMode");
    }

    @Test
    void bulkModeIsRefusedWhileTheBatchRuns() {
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch(5L)));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L))
                .thenReturn(List.of(member(7L, 5L)));
        stubConnections();
        guard.tryAcquire("batch:5");

        assertThatThrownBy(() -> service.setMembersWriteMode(5L, EtlWriteMode.UPSERT, "id",
                AccessGuard.system()))
                .hasMessage("error.etl.batch.running");
    }

    @Test
    void bulkModeIsRefusedWhileAMemberRuns() {
        EtlBatch batch = batch(5L);
        EtlTask running = member(7L, 5L);
        running.setTargetTable("t1");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(running));
        stubConnections();
        guard.tryAcquire(7L);

        assertThatThrownBy(() -> service.setMembersWriteMode(5L, EtlWriteMode.UPSERT, "id",
                AccessGuard.system()))
                .hasMessage("error.etl.batch.memberRunning");
        verify(taskRepository, never()).save(any());
    }

    @Test
    void bulkModeWritesNothingWhenTheModeAndKeysAlreadyMatch() {
        EtlBatch batch = batch(5L);
        EtlTask member = member(7L, 5L);
        member.setWriteMode(EtlWriteMode.UPSERT);
        member.setUpsertKeyColumns("id");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(member));
        stubConnections();

        int changed = service.setMembersWriteMode(5L, EtlWriteMode.UPSERT, "id",
                AccessGuard.system());

        assertThat(changed).isZero();
        verify(taskRepository, never()).save(any());
    }

    @Test
    void bulkModeDoesNotResetASeriesForACaseOnlyKeyDifference() {
        EtlBatch batch = batch(5L);
        EtlTask member = member(7L, 5L);
        member.setWriteMode(EtlWriteMode.UPSERT);
        member.setUpsertKeyColumns("ID");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(member));
        stubConnections();

        int changed = service.setMembersWriteMode(5L, EtlWriteMode.UPSERT, "id",
                AccessGuard.system());

        assertThat(changed).isZero();
        assertThat(member.getUpsertKeyColumns()).isEqualTo("ID");
        verify(taskRepository, never()).save(any());
        verify(checkpointStore, never()).clear(any());
    }

    // ── 克隆批次 ────────────────────────────────────────────────────────────────

    @Test
    void cloningCopiesSettingsAndMembersIntoADisabledBatch() {
        EtlBatch original = batch(5L);
        original.setDescription("prod load");
        original.setParallelism(3);
        EtlTask first = member(7L, 5L);
        first.setName("t1");
        first.setTargetTable("t1");
        first.setSourceSql("select * from t1");
        first.setWriteMode(EtlWriteMode.UPSERT);
        first.setUpsertKeyColumns("id");
        EtlTask second = member(8L, 5L);
        second.setName("t2");
        second.setTargetTable("t2");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(original));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(first, second));
        when(batchRepository.save(any())).thenAnswer(invocation -> {
            EtlBatch saved = invocation.getArgument(0);
            saved.setId(9L);
            return saved;
        });
        stubConnections();

        Long copyId = service.clone(5L, "nightly copy", null, null, AccessGuard.system());

        assertThat(copyId).isEqualTo(9L);
        ArgumentCaptor<EtlBatch> savedBatch = ArgumentCaptor.forClass(EtlBatch.class);
        verify(batchRepository).save(savedBatch.capture());
        assertThat(savedBatch.getValue().getName()).isEqualTo("nightly copy");
        assertThat(savedBatch.getValue().getDescription()).isEqualTo("prod load");
        assertThat(savedBatch.getValue().getEnabled()).isFalse();
        assertThat(savedBatch.getValue().getSourceDbId()).isEqualTo(1L);
        assertThat(savedBatch.getValue().getParallelism()).isEqualTo(3);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> savedTasks = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(savedTasks.capture());
        List<EtlTask> copies = savedTasks.getValue();
        assertThat(copies).hasSize(2);
        assertThat(copies).allSatisfy(task -> {
            assertThat(task.getBatchId()).isEqualTo(9L);
            assertThat(task.getEnabled()).isFalse();
            assertThat(task.getSourceDbId()).isEqualTo(1L);
            assertThat(task.getTargetDbId()).isEqualTo(2L);
        });
        assertThat(copies.get(0).getWriteMode()).isEqualTo(EtlWriteMode.UPSERT);
        assertThat(copies.get(0).getUpsertKeyColumns()).isEqualTo("id");
        verify(events).publishEvent(any(EtlBatchChangedEvent.class));
    }

    @Test
    void cloningCanPointTheCopyAtAnotherSource() {
        EtlBatch original = batch(5L);
        EtlTask member = member(7L, 5L);
        member.setTargetTable("t1");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(original));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(member));
        when(batchRepository.save(any())).thenAnswer(invocation -> {
            EtlBatch saved = invocation.getArgument(0);
            saved.setId(9L);
            return saved;
        });
        when(databaseConfigService.findById(1L))
                .thenReturn(Optional.of(config(1L, DatabaseType.MYSQL)));
        when(databaseConfigService.findById(2L))
                .thenReturn(Optional.of(config(2L, DatabaseType.MYSQL)));
        when(databaseConfigService.findById(3L))
                .thenReturn(Optional.of(config(3L, DatabaseType.MYSQL)));

        service.clone(5L, "nightly copy", 3L, null, AccessGuard.system());

        ArgumentCaptor<EtlBatch> savedBatch = ArgumentCaptor.forClass(EtlBatch.class);
        verify(batchRepository).save(savedBatch.capture());
        assertThat(savedBatch.getValue().getSourceDbId()).isEqualTo(3L);
        assertThat(savedBatch.getValue().getTargetDbId()).isEqualTo(2L);
    }

    @Test
    void cloningAKafkaBatchKeepsTheKafkaTargetKindAndId() {
        EtlBatch original = batch(5L);
        original.setTargetKind(EtlTargetKind.KAFKA);
        original.setTargetDbId(11L);
        EtlTask member = member(7L, 5L);
        member.setTargetTable("orders");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(original));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(member));
        when(batchRepository.save(any())).thenAnswer(invocation -> {
            EtlBatch saved = invocation.getArgument(0);
            saved.setId(9L);
            return saved;
        });
        when(databaseConfigService.findById(1L))
                .thenReturn(Optional.of(config(1L, DatabaseType.MYSQL)));
        KafkaTarget target = new KafkaTarget();
        target.setId(11L);
        target.setName("events");
        com.qqmu.jync.service.kafka.KafkaTargetService kafka =
                mock(com.qqmu.jync.service.kafka.KafkaTargetService.class);
        when(kafka.find(11L)).thenReturn(Optional.of(target));
        ReflectionTestUtils.setField(service, "kafkaTargets", kafka);

        service.clone(5L, "nightly copy", null, null, AccessGuard.system());

        ArgumentCaptor<EtlBatch> savedBatch = ArgumentCaptor.forClass(EtlBatch.class);
        verify(batchRepository).save(savedBatch.capture());
        assertThat(savedBatch.getValue().getTargetKindOrDefault())
                .isEqualTo(EtlTargetKind.KAFKA);
        assertThat(savedBatch.getValue().getTargetDbId()).isEqualTo(11L);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> savedTasks = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(savedTasks.capture());
        assertThat(savedTasks.getValue()).singleElement().satisfies(task -> {
            assertThat(task.getTargetKindOrDefault()).isEqualTo(EtlTargetKind.KAFKA);
            assertThat(task.getTargetDbId()).isEqualTo(11L);
        });
    }

    @Test
    void cloningOntoAnIotdbTargetRefusesNonAppendMembers() {
        EtlBatch original = batch(5L);
        EtlTask member = member(7L, 5L);
        member.setTargetTable("t1");
        member.setWriteMode(EtlWriteMode.OVERWRITE);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(original));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(member));
        when(databaseConfigService.findById(1L))
                .thenReturn(Optional.of(config(1L, DatabaseType.MYSQL)));
        when(databaseConfigService.findById(2L))
                .thenReturn(Optional.of(config(2L, DatabaseType.IOTDB)));

        assertThatThrownBy(() -> service.clone(5L, "nightly copy", null, null,
                AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.iotdb.writeMode");
        verify(batchRepository, never()).save(any());
        verify(taskRepository, never()).saveAll(any());
    }

    @Test
    void cloningRequiresAName() {
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch(5L)));

        assertThatThrownBy(() -> service.clone(5L, " ", null, null, AccessGuard.system()))
                .hasMessage("error.etl.batch.name.required");
        verify(batchRepository, never()).save(any());
    }

    // ── 新建批次时指定导入模式 ──────────────────────────────────────────────────

    @Test
    void createAppliesTheChosenModeToEveryGeneratedMember() {
        stubConnections();
        stubCatalog("t1", "t2");
        stubSaveReturnsTheBatch();

        service.createWithTables(form(), List.of("t1", "t2"),
                EtlWriteMode.APPEND, null, AccessGuard.system());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> saved = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(saved.capture());
        assertThat(saved.getValue()).hasSize(2)
                .allSatisfy(task -> assertThat(task.getWriteMode()).isEqualTo(EtlWriteMode.APPEND))
                .allSatisfy(task -> assertThat(task.getUpsertKeyColumns()).isNull());
    }

    @Test
    void createAppliesAppendToAnIotdbTarget() {
        when(databaseConfigService.findById(1L))
                .thenReturn(Optional.of(config(1L, DatabaseType.MYSQL)));
        when(databaseConfigService.findById(2L))
                .thenReturn(Optional.of(config(2L, DatabaseType.IOTDB)));
        stubCatalog("t1");
        stubSaveReturnsTheBatch();

        service.createWithTables(form(), List.of("t1"), EtlWriteMode.APPEND, null,
                AccessGuard.system());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> saved = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(saved.capture());
        assertThat(saved.getValue()).singleElement().satisfies(
                task -> assertThat(task.getWriteMode()).isEqualTo(EtlWriteMode.APPEND));
    }

    @Test
    void createWithUpsertAndNoKeysUsesEachTablesPrimaryKey() {
        stubConnections();
        stubCatalog("t1", "t2");
        stubSaveReturnsTheBatch();
        when(catalogService.primaryKeys(1L, List.of("t1", "t2")))
                .thenReturn(Map.of("t1", List.of("id"), "t2", List.of("code")));

        service.createWithTables(form(), List.of("t1", "t2"),
                EtlWriteMode.UPSERT, null, AccessGuard.system());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> saved = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(saved.capture());
        assertThat(saved.getValue()).extracting(EtlTask::getUpsertKeyColumns)
                .containsExactly("id", "code");
        assertThat(saved.getValue()).allSatisfy(
                task -> assertThat(task.getWriteMode()).isEqualTo(EtlWriteMode.UPSERT));
    }

    @Test
    void createWithSharedUpsertKeysUsesThemForEveryTable() {
        stubConnections();
        stubCatalog("t1", "t2");
        stubSaveReturnsTheBatch();

        service.createWithTables(form(), List.of("t1", "t2"),
                EtlWriteMode.UPSERT, " tenant, id ", AccessGuard.system());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> saved = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(saved.capture());
        assertThat(saved.getValue()).extracting(EtlTask::getUpsertKeyColumns)
                .containsOnly("tenant,id");
        verify(catalogService, never()).primaryKeys(any(), any());
    }

    @Test
    void createWithUpsertNamesTablesWithoutAPrimaryKey() {
        stubConnections();
        stubCatalog("t1", "t2");
        when(catalogService.primaryKeys(1L, List.of("t1", "t2")))
                .thenReturn(Map.of("t1", List.of("id"), "t2", List.of()));

        assertThatThrownBy(() -> service.createWithTables(form(), List.of("t1", "t2"),
                EtlWriteMode.UPSERT, null, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("error.etl.batch.upsertKeys.missing")
                .hasMessageContaining("t2");
        verify(batchRepository, never()).save(any());
        verify(taskRepository, never()).saveAll(any());
    }

    @Test
    void createRefusesRangeOverwriteWhichNeedsAPerTableRange() {
        assertThatThrownBy(() -> service.createWithTables(form(), List.of("t1"),
                EtlWriteMode.RANGE_OVERWRITE, null, AccessGuard.system()))
                .hasMessage("error.etl.batch.rangeMode");
    }

    /**
     * The key field is hidden but not disabled outside upsert mode, so a value typed before
     * switching away is still submitted. It must not block the create, mirroring the
     * single-task form's rule.
     */
    @Test
    void createIgnoresStaleKeysWhenTheModeIsNotUpsert() {
        stubConnections();
        stubCatalog("t1");
        stubSaveReturnsTheBatch();

        service.createWithTables(form(), List.of("t1"), EtlWriteMode.OVERWRITE,
                "not a valid key!", AccessGuard.system());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> saved = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(saved.capture());
        assertThat(saved.getValue().get(0).getWriteMode()).isEqualTo(EtlWriteMode.OVERWRITE);
        assertThat(saved.getValue().get(0).getUpsertKeyColumns()).isNull();
    }

    @Test
    void bulkModeIgnoresStaleKeysWhenTheModeIsNotUpsert() {
        EtlBatch batch = batch(5L);
        EtlTask member = member(7L, 5L);
        member.setTargetTable("t1");
        member.setWriteMode(EtlWriteMode.APPEND);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(member));
        stubConnections();

        int changed = service.setMembersWriteMode(5L, EtlWriteMode.OVERWRITE,
                "not a valid key!", AccessGuard.system());

        assertThat(changed).isEqualTo(1);
        assertThat(member.getWriteMode()).isEqualTo(EtlWriteMode.OVERWRITE);
    }

    // ── 加表继承批次写入模式 ────────────────────────────────────────────────────

    @Test
    void addingTablesFollowsAnUpsertBatchsModeAndSharedKeys() {
        EtlBatch batch = batch(5L);
        EtlTask existing = member(7L, 5L);
        existing.setTargetTable("t1");
        existing.setWriteMode(EtlWriteMode.UPSERT);
        existing.setUpsertKeyColumns("id");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(existing));
        stubConnections();
        stubCatalog("t1", "t2");

        service.addTables(5L, List.of("t2"), AccessGuard.system());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> saved = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(saved.capture());
        assertThat(saved.getValue()).singleElement().satisfies(task -> {
            assertThat(task.getWriteMode()).isEqualTo(EtlWriteMode.UPSERT);
            assertThat(task.getUpsertKeyColumns()).isEqualTo("id");
        });
        verify(catalogService, never()).primaryKeys(any(), any());
    }

    @Test
    void addingTablesToAnUpsertBatchDerivesEachNewTablesKeyWhenMembersDiffer() {
        EtlBatch batch = batch(5L);
        EtlTask first = member(7L, 5L);
        first.setTargetTable("t1");
        first.setWriteMode(EtlWriteMode.UPSERT);
        first.setUpsertKeyColumns("id");
        EtlTask second = member(8L, 5L);
        second.setTargetTable("t2");
        second.setWriteMode(EtlWriteMode.UPSERT);
        second.setUpsertKeyColumns("code");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(first, second));
        stubConnections();
        stubCatalog("t1", "t2", "t3");
        when(catalogService.primaryKeys(1L, List.of("t3")))
                .thenReturn(Map.of("t3", List.of("uuid")));

        service.addTables(5L, List.of("t3"), AccessGuard.system());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> saved = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(saved.capture());
        assertThat(saved.getValue()).singleElement().satisfies(task -> {
            assertThat(task.getWriteMode()).isEqualTo(EtlWriteMode.UPSERT);
            assertThat(task.getUpsertKeyColumns()).isEqualTo("uuid");
        });
    }

    @Test
    void addingTablesTreatsKeysThatDifferOnlyByCaseAsShared() {
        EtlBatch batch = batch(5L);
        EtlTask first = member(7L, 5L);
        first.setTargetTable("t1");
        first.setWriteMode(EtlWriteMode.UPSERT);
        first.setUpsertKeyColumns("ID");
        EtlTask second = member(8L, 5L);
        second.setTargetTable("t2");
        second.setWriteMode(EtlWriteMode.UPSERT);
        second.setUpsertKeyColumns("id");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(first, second));
        stubConnections();
        stubCatalog("t1", "t2", "t3");

        service.addTables(5L, List.of("t3"), AccessGuard.system());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> saved = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(saved.capture());
        assertThat(saved.getValue()).singleElement().satisfies(task -> {
            assertThat(task.getWriteMode()).isEqualTo(EtlWriteMode.UPSERT);
            assertThat(task.getUpsertKeyColumns()).isEqualTo("ID");
        });
        verify(catalogService, never()).primaryKeys(any(), any());
    }

    @Test
    void addingKeylessTablesFallsBackToOverwriteInsteadOfRefusingTheSelection() {
        EtlBatch batch = batch(5L);
        EtlTask first = member(7L, 5L);
        first.setTargetTable("t1");
        first.setWriteMode(EtlWriteMode.UPSERT);
        first.setUpsertKeyColumns("id");
        EtlTask second = member(8L, 5L);
        second.setTargetTable("t2");
        second.setWriteMode(EtlWriteMode.UPSERT);
        second.setUpsertKeyColumns("code");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(first, second));
        stubConnections();
        stubCatalog("t1", "t2", "t3", "audit");
        when(catalogService.primaryKeys(1L, List.of("t3", "audit")))
                .thenReturn(Map.of("t3", List.of("id"), "audit", List.of()));

        EtlBatchService.AddedTables added = service.addTables(5L,
                List.of("t3", "audit"), AccessGuard.system());

        assertThat(added.count()).isEqualTo(2);
        // Only the keyless table falls back; the other still inherits upsert.
        assertThat(added.overwriteTables()).containsExactly("audit");
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> saved = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(saved.capture());
        assertThat(saved.getValue()).extracting(EtlTask::getTargetTable, EtlTask::getWriteMode)
                .containsExactly(tuple("t3", EtlWriteMode.UPSERT),
                        tuple("audit", EtlWriteMode.OVERWRITE));
        assertThat(saved.getValue().get(0).getUpsertKeyColumns()).isEqualTo("id");
        assertThat(saved.getValue().get(1).getUpsertKeyColumns()).isNull();
    }

    @Test
    void addingOnlyKeylessTablesFallsBackToOverwriteEntirely() {
        EtlBatch batch = batch(5L);
        EtlTask first = member(7L, 5L);
        first.setTargetTable("t1");
        first.setWriteMode(EtlWriteMode.UPSERT);
        first.setUpsertKeyColumns("id");
        EtlTask second = member(8L, 5L);
        second.setTargetTable("t2");
        second.setWriteMode(EtlWriteMode.UPSERT);
        second.setUpsertKeyColumns("code");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(first, second));
        stubConnections();
        stubCatalog("t1", "t2", "audit");
        when(catalogService.primaryKeys(1L, List.of("audit")))
                .thenReturn(Map.of("audit", List.of()));

        EtlBatchService.AddedTables added = service.addTables(5L,
                List.of("audit"), AccessGuard.system());

        assertThat(added.overwriteTables()).containsExactly("audit");
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> saved = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(saved.capture());
        assertThat(saved.getValue()).singleElement().satisfies(task -> {
            assertThat(task.getWriteMode()).isEqualTo(EtlWriteMode.OVERWRITE);
            assertThat(task.getUpsertKeyColumns()).isNull();
        });
    }

    @Test
    void addingTablesKeepsOverwriteWhenTheBatchHasMixedModes() {
        EtlBatch batch = batch(5L);
        EtlTask first = member(7L, 5L);
        first.setTargetTable("t1");
        first.setWriteMode(EtlWriteMode.UPSERT);
        first.setUpsertKeyColumns("id");
        EtlTask second = member(8L, 5L);
        second.setTargetTable("t2");
        second.setWriteMode(EtlWriteMode.APPEND);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(first, second));
        stubConnections();
        stubCatalog("t1", "t2", "t3");

        service.addTables(5L, List.of("t3"), AccessGuard.system());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> saved = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(saved.capture());
        assertThat(saved.getValue()).singleElement().satisfies(task -> {
            assertThat(task.getWriteMode()).isEqualTo(EtlWriteMode.OVERWRITE);
            assertThat(task.getUpsertKeyColumns()).isNull();
        });
    }

    @Test
    void addingTablesToARangeOverwriteBatchKeepsOverwrite() {
        EtlBatch batch = batch(5L);
        EtlTask existing = member(7L, 5L);
        existing.setTargetTable("t1");
        existing.setWriteMode(EtlWriteMode.RANGE_OVERWRITE);
        existing.setRangeCondition("dt >= '2026-01-01'");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(existing));
        stubConnections();
        stubCatalog("t1", "t2");

        service.addTables(5L, List.of("t2"), AccessGuard.system());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> saved = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(saved.capture());
        assertThat(saved.getValue()).singleElement().satisfies(task -> {
            assertThat(task.getWriteMode()).isEqualTo(EtlWriteMode.OVERWRITE);
            assertThat(task.getRangeCondition()).isNull();
        });
    }

    @Test
    void bulkUpsertFallsBackToTheMembersNameWhenTheTargetWasRenamed() {
        EtlBatch batch = batch(5L);
        EtlTask member = member(7L, 5L);
        member.setName("orders");
        member.setTargetTable("orders_archive");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(member));
        when(catalogService.primaryKeys(1L, List.of("orders_archive")))
                .thenReturn(Map.of("orders_archive", List.of()));
        when(catalogService.primaryKeys(1L, List.of("orders")))
                .thenReturn(Map.of("orders", List.of("id")));
        stubConnections();

        service.setMembersWriteMode(5L, EtlWriteMode.UPSERT, null, AccessGuard.system());

        assertThat(member.getWriteMode()).isEqualTo(EtlWriteMode.UPSERT);
        assertThat(member.getUpsertKeyColumns()).isEqualTo("id");
    }

    @Test
    void creatingAKafkaBatchBuildsKeyedUpsertMembers() {
        EtlBatch form = form();
        form.setTargetKind(EtlTargetKind.KAFKA);
        form.setTargetDbId(11L);
        when(databaseConfigService.findById(1L))
                .thenReturn(Optional.of(config(1L, DatabaseType.MYSQL)));
        stubCatalog("t1");
        KafkaTarget target = new KafkaTarget();
        target.setId(11L);
        target.setName("events");
        com.qqmu.jync.service.kafka.KafkaTargetService kafka =
                mock(com.qqmu.jync.service.kafka.KafkaTargetService.class);
        when(kafka.find(11L)).thenReturn(Optional.of(target));
        ReflectionTestUtils.setField(service, "kafkaTargets", kafka);
        when(batchRepository.save(any())).thenAnswer(invocation -> {
            EtlBatch saved = invocation.getArgument(0);
            saved.setId(9L);
            return saved;
        });

        service.createWithTables(form, List.of("t1"), EtlWriteMode.UPSERT, "id",
                AccessGuard.system());

        ArgumentCaptor<EtlBatch> savedBatch = ArgumentCaptor.forClass(EtlBatch.class);
        verify(batchRepository).save(savedBatch.capture());
        assertThat(savedBatch.getValue().getTargetKindOrDefault())
                .isEqualTo(EtlTargetKind.KAFKA);
        assertThat(savedBatch.getValue().getTargetDbId()).isEqualTo(11L);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> savedTasks = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(savedTasks.capture());
        assertThat(savedTasks.getValue()).singleElement().satisfies(task -> {
            assertThat(task.getTargetKindOrDefault()).isEqualTo(EtlTargetKind.KAFKA);
            assertThat(task.getTargetDbId()).isEqualTo(11L);
            assertThat(task.getTargetTable()).isEqualTo("t1");
            assertThat(task.getWriteMode()).isEqualTo(EtlWriteMode.UPSERT);
            assertThat(task.getUpsertKeyColumns()).isEqualTo("id");
        });
    }

    @Test
    void aKafkaBatchOnlyAcceptsUpsert() {
        EtlBatch form = form();
        form.setTargetKind(EtlTargetKind.KAFKA);
        form.setTargetDbId(11L);

        assertThatThrownBy(() -> service.createWithTables(form, List.of("t1"),
                EtlWriteMode.APPEND, null, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.kafka.batchMode");
        verify(batchRepository, never()).save(any());
    }

    @Test
    void addingTablesToAKafkaBatchKeepsTheKafkaTargetKind() {
        EtlBatch batch = batch(5L);
        batch.setTargetKind(EtlTargetKind.KAFKA);
        batch.setTargetDbId(11L);
        EtlTask existing = member(7L, 5L);
        existing.setTargetKind(EtlTargetKind.KAFKA);
        existing.setTargetTable("t1");
        existing.setWriteMode(EtlWriteMode.UPSERT);
        existing.setUpsertKeyColumns("id");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(existing));
        when(databaseConfigService.findById(1L))
                .thenReturn(Optional.of(config(1L, DatabaseType.MYSQL)));
        stubCatalog("t1", "t2");
        KafkaTarget target = new KafkaTarget();
        target.setId(11L);
        target.setName("events");
        com.qqmu.jync.service.kafka.KafkaTargetService kafka =
                mock(com.qqmu.jync.service.kafka.KafkaTargetService.class);
        when(kafka.find(11L)).thenReturn(Optional.of(target));
        ReflectionTestUtils.setField(service, "kafkaTargets", kafka);

        service.addTables(5L, List.of("t2"), AccessGuard.system());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<EtlTask>> saved = ArgumentCaptor.forClass(List.class);
        verify(taskRepository).saveAll(saved.capture());
        assertThat(saved.getValue()).singleElement().satisfies(task -> {
            assertThat(task.getTargetKindOrDefault()).isEqualTo(EtlTargetKind.KAFKA);
            assertThat(task.getTargetDbId()).isEqualTo(11L);
            assertThat(task.getWriteMode()).isEqualTo(EtlWriteMode.UPSERT);
            assertThat(task.getUpsertKeyColumns()).isEqualTo("id");
        });
    }

    @Test
    void aKafkaBatchRefusesADatabaseWriteMode() {
        EtlBatch batch = batch(5L);
        batch.setTargetKind(EtlTargetKind.KAFKA);
        batch.setTargetDbId(11L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));

        assertThatThrownBy(() -> service.setMembersWriteMode(5L, EtlWriteMode.APPEND, null,
                AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.kafka.batchMode");
        verify(taskRepository, never()).saveAll(any());
    }

    @Test
    void anIotdbBatchOnlyAcceptsAppend() {
        when(databaseConfigService.findById(1L))
                .thenReturn(Optional.of(config(1L, DatabaseType.MYSQL)));
        when(databaseConfigService.findById(2L))
                .thenReturn(Optional.of(config(2L, DatabaseType.IOTDB)));

        assertThatThrownBy(() -> service.createWithTables(form(), List.of("t1"),
                EtlWriteMode.OVERWRITE, null, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.iotdb.writeMode");
        verify(batchRepository, never()).save(any());
    }

    @Test
    void anIotdbBatchRefusesChangingMembersToANonAppendMode() {
        EtlBatch batch = batch(5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(databaseConfigService.findById(2L))
                .thenReturn(Optional.of(config(2L, DatabaseType.IOTDB)));

        assertThatThrownBy(() -> service.setMembersWriteMode(5L, EtlWriteMode.UPSERT, null,
                AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.iotdb.writeMode");
        verify(taskRepository, never()).saveAll(any());
    }

    @Test
    void addCustomMemberSavesAnIncompleteTaskAsMarkedDraft() {
        EtlBatch batch = batch(5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of());
        when(taskRepository.save(any())).thenAnswer(invocation -> {
            EtlTask saved = invocation.getArgument(0);
            saved.setId(11L);
            return saved;
        });
        EtlTask form = new EtlTask();
        form.setName("custom draft");

        EtlTask saved = service.addCustomMember(5L, form, AccessGuard.system());

        assertThat(saved.getId()).isEqualTo(11L);
        assertThat(saved.getBatchId()).isEqualTo(5L);
        assertThat(saved.getSourceDbId()).isEqualTo(1L);
        assertThat(saved.getTargetDbId()).isEqualTo(2L);
        assertThat(saved.getSourceSql()).isEqualTo(EtlTask.DRAFT_PLACEHOLDER);
        assertThat(saved.getTargetTable()).isEqualTo(EtlTask.DRAFT_PLACEHOLDER);
        assertThat(saved.isDraft()).isTrue();
        assertThat(saved.getEnabled()).isFalse();
        assertThat(saved.getOwnerUsername()).isEqualTo(batch.getOwnerUsername());
        verify(events).publishEvent(any(EtlTaskChangedEvent.class));
        verify(events).publishEvent(any(EtlBatchChangedEvent.class));
    }

    @Test
    void addCustomMemberAcceptsBlankTargetDraftsWithoutDuplicateTargetNoise() {
        EtlBatch batch = batch(5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        EtlTask existing = member(7L, 5L);
        existing.setName("draft one");
        existing.setSourceSql("");
        existing.setTargetTable("");
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(existing));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));
        EtlTask form = new EtlTask();
        form.setName("draft two");
        form.setSourceSql(" ");

        EtlTask saved = service.addCustomMember(5L, form, AccessGuard.system());

        assertThat(saved.getName()).isEqualTo("draft two");
        assertThat(saved.isDraft()).isTrue();
    }

    @Test
    void addCustomMemberRejectsACompleteTaskWritingAnExistingTarget() {
        EtlBatch batch = batch(5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        stubConnections();
        EtlTask existing = member(7L, 5L);
        existing.setName("orders");
        existing.setTargetTable("orders");
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(existing));
        EtlTask form = new EtlTask();
        form.setName("orders-custom");
        form.setSourceSql("select * from src");
        form.setTargetTable("orders");
        form.setWriteMode(EtlWriteMode.OVERWRITE);

        assertThatThrownBy(() -> service.addCustomMember(5L, form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.batch.duplicateTarget");
        verify(taskRepository, never()).save(any());
    }

    @Test
    void copyTaskIntoBatchCopiesAStandaloneTaskWithoutMovingIt() {
        EtlBatch batch = batch(5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        stubConnections();
        EtlTask standalone = new EtlTask();
        standalone.setId(7L);
        standalone.setName("orders");
        standalone.setSourceDbId(1L);
        standalone.setTargetDbId(2L);
        standalone.setTargetKind(EtlTargetKind.JDBC);
        standalone.setSourceSql("select * from orders");
        standalone.setTargetTable("orders_copy");
        standalone.setWriteMode(EtlWriteMode.UPSERT);
        standalone.setUpsertKeyColumns("id");
        standalone.setCronExpression("0 0 3 * * *");
        standalone.setEnabled(true);
        when(taskRepository.findById(7L)).thenReturn(Optional.of(standalone));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of());
        when(taskRepository.save(any())).thenAnswer(invocation -> {
            EtlTask saved = invocation.getArgument(0);
            saved.setId(11L);
            return saved;
        });

        EtlTask copy = service.copyTaskIntoBatch(5L, 7L, AccessGuard.system());

        assertThat(copy.getId()).isEqualTo(11L);
        assertThat(copy.getBatchId()).isEqualTo(5L);
        assertThat(copy.getName()).isEqualTo("orders");
        assertThat(copy.getSourceSql()).isEqualTo("select * from orders");
        assertThat(copy.getTargetTable()).isEqualTo("orders_copy");
        assertThat(copy.getUpsertKeyColumns()).isEqualTo("id");
        assertThat(copy.getEnabled()).isFalse();
        assertThat(copy.getCronExpression()).isNull();
        assertThat(standalone.getBatchId()).isNull();
        assertThat(standalone.getEnabled()).isTrue();
        verify(events).publishEvent(any(EtlTaskChangedEvent.class));
        verify(events).publishEvent(any(EtlBatchChangedEvent.class));
    }

    @Test
    void addCustomMemberRefusesADraftOnAnEnabledBatch() {
        EtlBatch batch = batch(5L);
        batch.setEnabled(true);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of());
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));
        EtlTask form = new EtlTask();
        form.setName("draft while enabled");

        assertThatThrownBy(() -> service.addCustomMember(5L, form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.batch.draftWhileEnabled");
        verify(taskRepository, never()).save(any());
    }

    @Test
    void copyableTasksOffersOnlyTasksTheActorCanEdit() {
        EtlBatch batch = batch(5L);
        batch.setOwnerUsername("alice");
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        EtlTaskRepository.CopyOption mine = mock(EtlTaskRepository.CopyOption.class);
        when(mine.getName()).thenReturn("mine");
        when(mine.getOwnerUsername()).thenReturn("alice");
        EtlTaskRepository.CopyOption legacyMine = mock(EtlTaskRepository.CopyOption.class);
        when(legacyMine.getName()).thenReturn("legacy mine");
        when(legacyMine.getOwnerUsername()).thenReturn("alice");
        EtlTaskRepository.CopyOption other = mock(EtlTaskRepository.CopyOption.class);
        when(other.getName()).thenReturn("other");
        when(other.getOwnerUsername()).thenReturn("bob");
        when(taskRepository.findStandaloneCopyOptionsWithoutKind(1L, 2L))
                .thenReturn(List.of(legacyMine, other));
        when(taskRepository.findStandaloneCopyOptionsByKind(1L, 2L, EtlTargetKind.JDBC))
                .thenReturn(List.of(mine));

        List<EtlTaskRepository.CopyOption> options =
                service.copyableTasks(5L,
                        AccessGuard.of("alice", com.qqmu.jync.model.UserRole.OPS));

        assertThat(options).extracting(EtlTaskRepository.CopyOption::getName)
                .containsExactly("legacy mine", "mine");
    }

    @Test
    void copyTaskIntoBatchRefusesTaskFromAnotherConnectionPair() {
        EtlBatch batch = batch(5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        EtlTask standalone = new EtlTask();
        standalone.setId(7L);
        standalone.setName("orders");
        standalone.setSourceDbId(1L);
        standalone.setTargetDbId(3L);
        when(taskRepository.findById(7L)).thenReturn(Optional.of(standalone));

        assertThatThrownBy(() -> service.copyTaskIntoBatch(5L, 7L, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.batch.copy.connections");
        verify(taskRepository, never()).save(any());
    }

    @Test
    void copyTaskIntoBatchRefusesABatchMemberInsteadOfStandaloneTask() {
        EtlBatch batch = batch(5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        EtlTask member = member(7L, 9L);
        when(taskRepository.findById(7L)).thenReturn(Optional.of(member));

        assertThatThrownBy(() -> service.copyTaskIntoBatch(5L, 7L, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.batch.copy.member");
        verify(taskRepository, never()).save(any());
    }

    @Test
    void precheckMembersReportsDraftsAndChecksCompleteMembers() {
        EtlBatch batch = batch(5L);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        EtlTask draft = member(7L, 5L);
        draft.setName("draft");
        draft.setSourceSql("");
        draft.setTargetTable("");
        EtlTask complete = member(8L, 5L);
        complete.setName("orders");
        complete.setSourceSql("select * from orders");
        complete.setTargetTable("orders");
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(draft, complete));
        EtlPrecheckService precheck = mock(EtlPrecheckService.class);
        ReflectionTestUtils.setField(service, "precheckService", precheck);
        EtlPrecheckResult passed = new EtlPrecheckResult(List.of(
                new EtlPrecheckResult.Check(EtlPrecheckResult.Level.OK,
                        "etl.precheck.source.ok", "1")), List.of());
        when(precheck.check(eq(complete), any(), any(EtlConnections.class))).thenReturn(passed);

        List<EtlBatchService.MemberPrecheck> results =
                service.precheckMembers(5L, AccessGuard.system());

        assertThat(results).hasSize(2);
        assertThat(results.get(0).result().checks())
                .extracting(EtlPrecheckResult.Check::code)
                .containsExactly("etl.precheck.draft");
        assertThat(results.get(1).result()).isSameAs(passed);
        verify(precheck, never()).check(eq(draft), any(), any(EtlConnections.class));
    }

    @Test
    void draftMembersBlockEnablingAndSubmittingABatch() {
        EtlBatch batch = batch(5L);
        batch.setEnabled(false);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        EtlTask draft = member(7L, 5L);
        draft.setName("draft member");
        draft.setSourceSql("");
        draft.setTargetTable("");
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(draft));

        assertThatThrownBy(() -> service.setEnabled(5L, true, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("error.etl.batch.memberDraft")
                .hasMessageContaining("draft member");

        when(batchRepository.existsById(5L)).thenReturn(true);
        assertThatThrownBy(() -> service.submit(5L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("error.etl.batch.memberDraft")
                .hasMessageContaining("draft member");
        assertThat(guard.isRunning("batch:5")).isFalse();
    }

    private void stubCatalog(String... tables) {
        when(catalogService.listTables(1L))
                .thenReturn(new com.qqmu.jync.service.metadata.ConnectionCatalogService.Tables(
                        "public", List.of(tables)));
    }

    private void stubSaveReturnsTheBatch() {
        when(batchRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));
    }

    private void stubConnections() {
        when(databaseConfigService.findById(1L))
                .thenReturn(Optional.of(config(1L, DatabaseType.MYSQL)));
        when(databaseConfigService.findById(2L))
                .thenReturn(Optional.of(config(2L, DatabaseType.MYSQL)));
    }

    private static DatabaseConfig config(Long id, DatabaseType type) {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(id);
        config.setType(type);
        return config;
    }

    private static EtlBatch form() {
        EtlBatch batch = new EtlBatch();
        batch.setName("nightly");
        batch.setSourceDbId(1L);
        batch.setTargetDbId(2L);
        batch.setCronExpression("0 0 3 * * *");
        return batch;
    }

    private static EtlBatch batch(Long id) {
        EtlBatch batch = form();
        batch.setId(id);
        return batch;
    }

    private static EtlTask member(Long id, Long batchId) {
        EtlTask task = new EtlTask();
        task.setId(id);
        task.setBatchId(batchId);
        task.setName("t" + id);
        task.setSourceSql("select 1");
        task.setTargetTable("t" + id);
        return task;
    }
}
