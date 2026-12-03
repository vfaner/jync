package com.qqmu.jync.service.cluster;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.ClusterNode;
import com.qqmu.jync.repository.ClusterNodeRepository;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.etl.EtlScheduler;
import com.qqmu.jync.service.settings.ClusterEnabledResolver;
import com.qqmu.jync.service.settings.SystemSettingKey;
import com.qqmu.jync.service.settings.SystemSettingService;

class ClusterNodeServiceTest {

    private final ClusterNodeRepository repository = mock(ClusterNodeRepository.class);
    private final CdcConsumerManager cdcConsumers = mock(CdcConsumerManager.class);
    private final EtlScheduler etlScheduler = mock(EtlScheduler.class);
    private final SystemSettingService settings = mock(SystemSettingService.class);
    private final SyncProperties properties = new SyncProperties();
    private final NodeState state = new NodeState();
    private final NodeIdentity identity =
            new NodeIdentity("db-node-1", 8443, "abcdef123456", "2.6.0");

    private ClusterNodeService service() {
        // The production constructor; the reconcile test bumps the revision to bypass the cache.
        return new ClusterNodeService(repository, identity, state,
                new ClusterEnabledResolver(settings, ""), properties,
                cdcConsumers, etlScheduler);
    }

    private void enableRegistry() {
        when(settings.findBoolean(SystemSettingKey.CLUSTER_ENABLED))
                .thenReturn(Optional.of(true));
    }

    @Test
    void withTheRegistryOffNoRowIsWritten() {
        service().heartbeatOnce();

        verify(repository, never()).save(any());
    }

    @Test
    void withTheRegistryOnAHeartbeatWritesThisNode() {
        enableRegistry();
        when(repository.findById(identity.registryId())).thenReturn(Optional.empty());

        service().heartbeatOnce();

        ArgumentCaptor<ClusterNode> saved = ArgumentCaptor.forClass(ClusterNode.class);
        verify(repository).save(saved.capture());
        ClusterNode node = saved.getValue();
        // The registry key carries the process suffix, just like the lease owner id.
        assertThat(node.getNodeId()).isEqualTo(identity.registryId());
        assertThat(identity.registryId()).isEqualTo("db-node-1:8443:abcdef123456");
        assertThat(node.getHost()).isEqualTo("db-node-1");
        assertThat(node.getPort()).isEqualTo(8443);
        assertThat(node.getVersion()).isEqualTo("2.6.0");
        assertThat(node.getState()).isEqualTo("ACTIVE");
        assertThat(node.getHeartbeatAt()).isNotNull();
        assertThat(node.getStartedAt()).isEqualTo(identity.startedAt());
    }

    @Test
    void aLaterHeartbeatMovesTheStartTimeToThisProcessAndKeepsTheState() {
        enableRegistry();
        ClusterNode existing = new ClusterNode();
        existing.setNodeId(identity.registryId());
        existing.setStartedAt(Instant.now().minusSeconds(3600));
        when(repository.findById(identity.registryId())).thenReturn(Optional.of(existing));
        state.drain();

        service().heartbeatOnce();

        ArgumentCaptor<ClusterNode> saved = ArgumentCaptor.forClass(ClusterNode.class);
        verify(repository).save(saved.capture());
        assertThat(saved.getValue().getStartedAt()).isEqualTo(identity.startedAt());
        assertThat(saved.getValue().getState()).isEqualTo("DRAINING");
    }

    @Test
    void drainStopsNewWorkAndMarksTheNodeDraining() {
        enableRegistry();
        when(repository.findById(identity.registryId())).thenReturn(Optional.empty());

        service().drain();

        assertThat(state.state()).isEqualTo(NodeState.State.DRAINING);
        verify(cdcConsumers).stopAll();
        verify(etlScheduler).shutdown();
        ArgumentCaptor<ClusterNode> saved = ArgumentCaptor.forClass(ClusterNode.class);
        verify(repository).save(saved.capture());
        assertThat(saved.getValue().getState()).isEqualTo("DRAINING");
    }

    @Test
    void onlineRequiresAHeartbeatInsideThreeIntervals() {
        properties.getCluster().setHeartbeatMs(10_000);
        ClusterNode fresh = node("fresh", Instant.now(), "ACTIVE");
        ClusterNode stale = node("stale", Instant.now().minusSeconds(31), "ACTIVE");
        ClusterNode stopped = node("stopped", Instant.now(), "STOPPED");
        ClusterNode draining = node("draining", Instant.now(), "DRAINING");

        ClusterNodeService service = service();
        assertThat(service.online(fresh)).isTrue();
        assertThat(service.online(stale)).isFalse();
        assertThat(service.online(stopped)).isFalse();
        assertThat(service.online(draining)).isFalse();
        assertThat(service.online(node("never", null, "ACTIVE"))).isFalse();
    }

    @Test
    void nodesAreListedOldestFirst() {
        ClusterNode older = node("a", Instant.now(), "ACTIVE");
        ClusterNode newer = node("b", Instant.now(), "ACTIVE");
        when(repository.findAllByOrderByStartedAtAsc()).thenReturn(List.of(older, newer));

        assertThat(service().nodes()).containsExactly(older, newer);
    }

    @Test
    void reconcileStartsAndStopsTheHeartbeatWithTheSharedSwitch() {
        when(repository.findById(identity.registryId())).thenReturn(Optional.empty());
        enableRegistry();
        ClusterNodeService service = service();

        service.reconcile();
        verify(repository).save(any());
        // Rows from the old per-process key are removed on every registry start.
        verify(repository).deleteStaleRows(eq("db-node-1"),
                eq("db-node-1:8443:abcdef123456"), any());

        when(settings.findBoolean(SystemSettingKey.CLUSTER_ENABLED))
                .thenReturn(Optional.of(false));
        when(settings.revision()).thenReturn(1L);
        service.reconcile();
        verify(repository).deleteById(identity.registryId());
    }

    /**
     * The registry row stores the serving port (HTTPS 8443 here), while the stable registry
     * key uses the HTTP port (8080). Stale per-process rows from the same logical node carry
     * the serving port, so cleanup must match both or they survive for the pruning week.
     */
    @Test
    void staleRowCleanupMatchesBothTheServingAndRegistryPorts() {
        NodeIdentity tlsIdentity = new NodeIdentity("db-node-1", 8443, 8080,
                "abcdef123456", "2.6.0");
        when(repository.findById(tlsIdentity.registryId())).thenReturn(Optional.empty());
        enableRegistry();
        ClusterNodeService service = new ClusterNodeService(repository, tlsIdentity, state,
                new ClusterEnabledResolver(settings, ""), properties, cdcConsumers, etlScheduler);

        service.reconcile();

        verify(repository).deleteStaleRows(eq("db-node-1"),
                eq("db-node-1:8080:abcdef123456"), any());
        ArgumentCaptor<ClusterNode> saved = ArgumentCaptor.forClass(ClusterNode.class);
        verify(repository).save(saved.capture());
        assertThat(saved.getValue().getPort()).isEqualTo(8443);
        assertThat(saved.getValue().getNodeId()).isEqualTo("db-node-1:8080:abcdef123456");
    }

    private static ClusterNode node(String id, Instant heartbeat, String status) {
        ClusterNode node = new ClusterNode();
        node.setNodeId(id);
        node.setHeartbeatAt(heartbeat);
        node.setState(status);
        return node;
    }
}
