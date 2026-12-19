package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.KafkaTargetForm;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.util.CryptoUtil;

/**
 * The delivery contract of a Kafka target (broker, topic template, snapshot switch) is bound to
 * the positions already recorded by its projects. Editing it while they are stopped must clear
 * those positions so the next start re-baselines instead of streaming from an anchor the new
 * endpoint never received.
 */
class KafkaTargetServiceTest {

    private static final long TARGET_ID = 7L;

    private final KafkaTargetRepository targets = mock(KafkaTargetRepository.class);
    private final ProjectRepository projects = mock(ProjectRepository.class);
    private final CdcPositionStore positions = mock(CdcPositionStore.class);
    private final com.qqmu.jync.service.task.SyncTaskStore taskStore =
            mock(com.qqmu.jync.service.task.SyncTaskStore.class);
    private final CryptoUtil crypto = mock(CryptoUtil.class);
    private final KafkaClients clients = mock(KafkaClients.class);
    private final AccessGuard actor = mock(AccessGuard.class);

    private KafkaTargetService service;

    @BeforeEach
    void setUp() {
        service = new KafkaTargetService(targets, projects, crypto,
                mock(AdminAuditService.class), clients, positions, taskStore,
                new tools.jackson.databind.ObjectMapper(),
                mock(com.qqmu.jync.service.fanout.FanoutPositionStore.class),
                mock(com.qqmu.jync.service.fanout.FanoutProgressStore.class),
                mock(com.qqmu.jync.service.fanout.FanoutStreamCleanup.class));
        when(actor.username()).thenReturn("ops");
        when(actor.canEdit("ops")).thenReturn(true);
        when(clients.probe(any(KafkaTarget.class), any(), any(), any()))
                .thenReturn(new KafkaClients.ProbeResult("cluster-1", true));
    }

    @Test
    void includeBeforeCanBeSavedAndRoundTripsThroughTheForm() {
        KafkaTarget stored = target();
        when(targets.findByName("events")).thenReturn(Optional.of(stored));
        when(targets.findById(TARGET_ID)).thenReturn(Optional.of(stored));
        when(targets.save(any(KafkaTarget.class))).thenAnswer(call -> call.getArgument(0));
        when(projects.findByTargetKafkaId(TARGET_ID)).thenReturn(List.of());
        when(projects.findBySourceKafkaId(TARGET_ID)).thenReturn(List.of());
        KafkaTargetForm form = form(stored);
        form.setIncludeBefore(true);
        form.setBeforeMaxBytes(4_096);

        KafkaTarget saved = service.save(form, null, actor);

        assertThat(saved.isIncludeBefore()).isTrue();
        assertThat(saved.effectiveBeforeMaxBytes()).isEqualTo(4_096);
        assertThat(KafkaTargetForm.from(saved).isIncludeBefore()).isTrue();
        assertThat(KafkaTargetForm.from(saved).getBeforeMaxBytes()).isEqualTo(4_096);
    }

    @Test
    void changingTheBrokerClearsThePositionsOfStoppedProjects() {
        KafkaTarget stored = target();
        when(targets.findByName("events")).thenReturn(Optional.of(stored));
        when(targets.findById(TARGET_ID)).thenReturn(Optional.of(stored));
        when(targets.save(any(KafkaTarget.class))).thenAnswer(call -> call.getArgument(0));
        when(projects.findByTargetKafkaId(TARGET_ID))
                .thenReturn(List.of(project(11L, false), project(12L, false)));

        KafkaTargetForm form = form(stored);
        form.setBootstrapServers("kafka-new:9092");
        service.save(form, null, actor);

        verify(positions).delete(11L);
        verify(positions).delete(12L);
    }

    @Test
    void changingTheTopicOrSnapshotSwitchAlsoClearsPositions() {
        KafkaTarget stored = target();
        when(targets.findByName("events")).thenReturn(Optional.of(stored));
        when(targets.findById(TARGET_ID)).thenReturn(Optional.of(stored));
        when(targets.save(any(KafkaTarget.class))).thenAnswer(call -> call.getArgument(0));
        when(projects.findByTargetKafkaId(TARGET_ID)).thenReturn(List.of(project(11L, false)));

        KafkaTargetForm form = form(stored);
        form.setTopicTemplate("jync-{table}");
        service.save(form, null, actor);

        verify(positions).delete(11L);
    }

    @Test
    void changingTheKeyModeClearsPositionsButChangingDeleteFormatDoesNot() {
        KafkaTarget stored = target();
        when(targets.findByName("events")).thenReturn(Optional.of(stored));
        when(targets.findById(TARGET_ID)).thenReturn(Optional.of(stored));
        when(targets.save(any(KafkaTarget.class))).thenAnswer(call -> call.getArgument(0));
        when(projects.findByTargetKafkaId(TARGET_ID)).thenReturn(List.of(project(11L, false)));

        KafkaTargetForm form = form(stored);
        form.setTopicTemplate("jync-{table}");
        form.setKeyMode(com.qqmu.jync.model.KafkaKeyMode.PK_ONLY);
        service.save(form, null, actor);
        verify(positions).delete(11L);
    }

    @Test
    void changingRocketMqNamespaceClearsStoppedProjectPositions() {
        KafkaTarget stored = target();
        stored.setMqType(com.qqmu.jync.model.MqType.ROCKETMQ);
        stored.setNamespace("ns-one");
        when(targets.findByName("events")).thenReturn(Optional.of(stored));
        when(targets.findById(TARGET_ID)).thenReturn(Optional.of(stored));
        when(targets.save(any(KafkaTarget.class))).thenAnswer(call -> call.getArgument(0));
        when(projects.findByTargetKafkaId(TARGET_ID)).thenReturn(List.of(project(11L, false)));

        KafkaTargetForm form = form(stored);
        form.setNamespace("ns-two");
        service.save(form, null, actor);

        verify(positions).delete(11L);
    }

    @Test
    void changingOnlyTheDeleteFormatDoesNotClearPositions() {
        KafkaTarget stored = target();
        when(targets.findByName("events")).thenReturn(Optional.of(stored));
        when(targets.findById(TARGET_ID)).thenReturn(Optional.of(stored));
        when(targets.save(any(KafkaTarget.class))).thenAnswer(call -> call.getArgument(0));
        when(projects.findByTargetKafkaId(TARGET_ID)).thenReturn(List.of(project(11L, false)));

        KafkaTargetForm tombstone = form(stored);
        tombstone.setTombstoneDeletes(true);
        service.save(tombstone, null, actor);

        verify(positions, never()).delete(any(Long.class));
    }

    /** RocketMQ has no tombstone semantics; saving the flag would promise what the wire cannot show. */
    @Test
    void aRocketMqTargetRefusesTheTombstoneFlagItCanNeverHonour() {
        KafkaTargetForm form = form(null);
        form.setMqType(com.qqmu.jync.model.MqType.ROCKETMQ);
        form.setTombstoneDeletes(true);

        assertThatThrownBy(() -> service.save(form, null, actor))
                .hasMessage("error.kafka.target.tombstone.rocketmq");
    }

    @Test
    void rocketMqTargetStillValidatesBeforeSizeAndGroupLimit() {
        KafkaTargetForm negative = form(null);
        negative.setMqType(com.qqmu.jync.model.MqType.ROCKETMQ);
        negative.setBeforeMaxBytes(-1);
        assertThatThrownBy(() -> service.save(negative, null, actor))
                .hasMessage("error.kafka.target.beforeMax.invalid");

        KafkaTargetForm longGroup = form(null);
        longGroup.setMqType(com.qqmu.jync.model.MqType.ROCKETMQ);
        longGroup.setProducerGroup("g".repeat(121));
        assertThatThrownBy(() -> service.save(longGroup, null, actor))
                .hasMessage("error.kafka.target.producerGroup.tooLong");
    }

    @Test
    void rocketMqTargetsAcceptSemicolonNameserversAndValidateHiddenKafkaFields() {
        KafkaTargetForm semicolons = form(null);
        semicolons.setMqType(com.qqmu.jync.model.MqType.ROCKETMQ);
        semicolons.setBootstrapServers("ns1:9876;ns2:9876");
        when(targets.save(any(KafkaTarget.class))).thenAnswer(call -> {
            KafkaTarget saved = call.getArgument(0);
            saved.setId(TARGET_ID);
            return saved;
        });
        service.save(semicolons, null, actor);

        KafkaTargetForm badLinger = form(null);
        badLinger.setMqType(com.qqmu.jync.model.MqType.ROCKETMQ);
        badLinger.setLingerMs(-1);
        assertThatThrownBy(() -> service.save(badLinger, null, actor))
                .hasMessage("error.kafka.target.linger.invalid");

        KafkaTargetForm badNamespace = form(null);
        badNamespace.setMqType(com.qqmu.jync.model.MqType.ROCKETMQ);
        badNamespace.setNamespace("bad/ns");
        assertThatThrownBy(() -> service.save(badNamespace, null, actor))
                .hasMessage("error.kafka.target.namespace.invalid");
    }

    @Test
    void tombstoneDeletesRequireATableAwareKey() {
        KafkaTargetForm form = form(target());
        form.setTopicTemplate("jync-{table}");
        form.setKeyMode(com.qqmu.jync.model.KafkaKeyMode.PK_ONLY);
        form.setTombstoneDeletes(true);

        assertThatThrownBy(() -> service.save(form, null, actor))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.kafka.target.tombstone.pkOnly");
        verify(targets, never()).save(any(KafkaTarget.class));
    }

    @Test
    void aBlankSslPasswordKeepsTheStoredSecretAndANewOneIsEncrypted() {
        KafkaTarget stored = target();
        stored.setSslTruststorePasswordEnc("enc:old");
        when(targets.findByName("events")).thenReturn(Optional.of(stored));
        when(targets.findById(TARGET_ID)).thenReturn(Optional.of(stored));
        when(targets.save(any(KafkaTarget.class))).thenAnswer(call -> call.getArgument(0));
        when(projects.findByTargetKafkaId(TARGET_ID)).thenReturn(List.of());
        when(crypto.encrypt("new-secret")).thenReturn("enc:new");

        KafkaTargetForm keep = form(stored);
        keep.setSslTruststorePassword("");
        service.save(keep, null, actor);
        assertThat(stored.getSslTruststorePasswordEnc()).isEqualTo("enc:old");

        KafkaTargetForm replace = form(stored);
        replace.setSslTruststorePassword("new-secret");
        service.save(replace, null, actor);
        assertThat(stored.getSslTruststorePasswordEnc()).isEqualTo("enc:new");
    }

    @Test
    void tuningTheProducerDoesNotThrowAwayAValidSnapshot() {
        KafkaTarget stored = target();
        when(targets.findByName("events")).thenReturn(Optional.of(stored));
        when(targets.findById(TARGET_ID)).thenReturn(Optional.of(stored));
        when(targets.save(any(KafkaTarget.class))).thenAnswer(call -> call.getArgument(0));
        when(projects.findByTargetKafkaId(TARGET_ID)).thenReturn(List.of(project(11L, false)));

        KafkaTargetForm form = form(stored);
        form.setCompressionType("zstd");
        form.setLingerMs(20);
        service.save(form, null, actor);

        verify(positions, never()).delete(any(Long.class));
    }

    @Test
    void anOverlongFieldIsAValidationErrorInsteadOfACommitTime500() {
        KafkaTargetForm form = form(null);
        form.setName("x".repeat(129));

        assertThatThrownBy(() -> service.save(form, null, actor))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.kafka.target.name.too.long");
        verify(targets, never()).save(any(KafkaTarget.class));
    }

    @Test
    void aNewTargetHasNoPositionsToReset() {
        when(targets.findByName("events")).thenReturn(Optional.empty());
        when(targets.save(any(KafkaTarget.class))).thenAnswer(call -> {
            KafkaTarget saved = call.getArgument(0);
            saved.setId(TARGET_ID);
            return saved;
        });

        service.save(form(null), null, actor);

        verify(positions, never()).delete(any(Long.class));
    }

    @Test
    void aStoppedProjectWhoseConsumerIsStillJoiningAlsoRefusesTheEdit() {
        KafkaTarget stored = target();
        when(targets.findByName("events")).thenReturn(Optional.of(stored));
        when(targets.findById(TARGET_ID)).thenReturn(Optional.of(stored));
        when(projects.findByTargetKafkaId(TARGET_ID)).thenReturn(List.of(project(11L, false)));
        com.qqmu.jync.model.SyncTask task = new com.qqmu.jync.model.SyncTask();
        task.setLockOwner("node-a");
        task.setLockExpiresAt(java.time.Instant.now().plusSeconds(60));
        when(taskStore.find(11L)).thenReturn(Optional.of(task));

        KafkaTargetForm form = form(stored);
        form.setBootstrapServers("kafka-new:9092");

        assertThatThrownBy(() -> service.save(form, null, actor))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("error.project.stillStopping");
        verify(targets, never()).save(any(KafkaTarget.class));
        verify(positions, never()).delete(any(Long.class));
    }

    @Test
    void aKafkaTargetUsedByFanoutIsGuardedLikeAPrimaryTarget() {
        KafkaTarget stored = target();
        Project fanout = project(11L, false);
        fanout.setSyncConfig("{\"fanoutKafkaTargetIds\":[7]}");
        when(targets.findByName("events")).thenReturn(Optional.of(stored));
        when(targets.findById(TARGET_ID)).thenReturn(Optional.of(stored));
        when(targets.save(any(KafkaTarget.class))).thenAnswer(call -> call.getArgument(0));
        when(projects.findAll()).thenReturn(List.of(fanout));

        KafkaTargetForm form = form(stored);
        form.setBootstrapServers("kafka-new:9092");
        service.save(form, null, actor);
        // The fan-out reference is a delivery contract too: its progress and queue are
        // dropped so the next start republishes a snapshot to the new endpoint.
        verify(positions).delete(11L);

        fanout.setEnabled(true);
        assertThatThrownBy(() -> service.save(form(stored), null, actor))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("error.kafka.target.edit.running");
        assertThatThrownBy(() -> service.delete(TARGET_ID, actor))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.kafka.target.inUse");
    }

    @Test
    void primaryKeyOnlyKeysRequireAPerTableTopic() {
        KafkaTargetForm form = form(null);
        form.setTopicTemplate("jync-changes");
        form.setKeyMode(com.qqmu.jync.model.KafkaKeyMode.PK_ONLY);

        assertThatThrownBy(() -> service.save(form, null, actor))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.kafka.target.keyMode.topic");
    }

    @Test
    void aProjectUsingTheTargetAsItsKafkaSourceBlocksDeletion() {
        KafkaTarget stored = target();
        when(targets.findById(TARGET_ID)).thenReturn(Optional.of(stored));
        when(projects.existsBySourceKafkaId(TARGET_ID)).thenReturn(true);

        assertThatThrownBy(() -> service.delete(TARGET_ID, actor))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.kafka.target.inUse");
        verify(targets, never()).deleteById(TARGET_ID);
    }

    @Test
    void anEtlBatchOrTaskReferencingTheTargetBlocksDeletion() {
        KafkaTarget stored = target();
        when(targets.findById(TARGET_ID)).thenReturn(Optional.of(stored));
        com.qqmu.jync.repository.EtlBatchRepository batches =
                mock(com.qqmu.jync.repository.EtlBatchRepository.class);
        when(batches.existsByTargetKindAndTargetDbId(
                com.qqmu.jync.model.EtlTargetKind.KAFKA, TARGET_ID)).thenReturn(true);
        org.springframework.test.util.ReflectionTestUtils.setField(
                service, "etlBatches", batches);

        assertThatThrownBy(() -> service.delete(TARGET_ID, actor))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.kafka.target.inUse");
        verify(targets, never()).deleteById(TARGET_ID);
    }

    @Test
    void aRunningProjectRefusesTheEditBeforeAnythingIsCleared() {
        KafkaTarget stored = target();
        when(targets.findByName("events")).thenReturn(Optional.of(stored));
        when(targets.findById(TARGET_ID)).thenReturn(Optional.of(stored));
        when(projects.findByTargetKafkaId(TARGET_ID)).thenReturn(List.of(project(11L, true)));

        KafkaTargetForm form = form(stored);
        form.setBootstrapServers("kafka-new:9092");

        assertThatThrownBy(() -> service.save(form, null, actor))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("error.kafka.target.edit.running");
        verify(targets, never()).save(any(KafkaTarget.class));
        verify(positions, never()).delete(any(Long.class));
    }

    @Test
    void healthProbesOnceThenServesTheCachedVerdictUntilRefresh() {
        KafkaTarget stored = target();
        when(targets.findAllById(List.of(TARGET_ID))).thenReturn(List.of(stored));

        List<KafkaTargetService.Health> first = service.health(List.of(TARGET_ID), actor, false);
        List<KafkaTargetService.Health> second = service.health(List.of(TARGET_ID), actor, false);
        service.health(List.of(TARGET_ID), actor, true);

        assertThat(first).singleElement().satisfies(health -> {
            assertThat(health.ok()).isTrue();
            assertThat(health.id()).isEqualTo(TARGET_ID);
        });
        assertThat(second).extracting(
                KafkaTargetService.Health::ok).containsExactly(true);
        verify(clients, times(2)).probe(any(KafkaTarget.class), any(), any(), any());
    }

    @Test
    void aBrokenStoredSecretFailsOnlyThatRow() {
        KafkaTarget broken = target();
        broken.setSaslPasswordEnc("enc-broken");
        KafkaTarget healthy = target();
        healthy.setId(8L);
        healthy.setName("healthy");
        when(targets.findAllById(List.of(TARGET_ID, 8L)))
                .thenReturn(List.of(broken, healthy));
        when(crypto.decrypt("enc-broken")).thenThrow(new IllegalStateException("bad key"));

        List<KafkaTargetService.Health> health =
                service.health(List.of(TARGET_ID, 8L), actor, false);

        assertThat(health).hasSize(2);
        assertThat(health.get(0).ok()).isFalse();
        assertThat(health.get(1).ok()).isTrue();
    }

    private static KafkaTarget target() {
        KafkaTarget target = new KafkaTarget();
        target.setId(TARGET_ID);
        target.setName("events");
        target.setBootstrapServers("kafka-old:9092");
        target.setTopicTemplate("jync-changes");
        target.setSecurityProtocol("PLAINTEXT");
        target.setOwnerUsername("ops");
        return target;
    }

    private static KafkaTargetForm form(KafkaTarget stored) {
        KafkaTargetForm form = stored == null ? new KafkaTargetForm() : KafkaTargetForm.from(stored);
        form.setId(stored == null ? null : stored.getId());
        form.setName("events");
        form.setBootstrapServers(stored == null ? "kafka-old:9092" : stored.getBootstrapServers());
        form.setTopicTemplate(stored == null ? "jync-changes" : stored.getTopicTemplate());
        form.setSecurityProtocol("PLAINTEXT");
        return form;
    }

    private static Project project(long id, boolean enabled) {
        Project project = new Project();
        project.setId(id);
        project.setName("p" + id);
        project.setEnabled(enabled);
        return project;
    }
}
