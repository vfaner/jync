package com.qqmu.jync.service.ai.support.tools;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.ClusterNode;
import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.cluster.ClusterLeaseService;
import com.qqmu.jync.service.cluster.ClusterNodeService;
import com.qqmu.jync.service.cluster.NodeIdentity;
import com.qqmu.jync.service.cluster.NodeState;
import com.qqmu.jync.service.settings.ClusterEnabledResolver;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

class ClusterStatusToolTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final ClusterNodeService nodes = mock(ClusterNodeService.class);
    private final ClusterLeaseService leases = mock(ClusterLeaseService.class);
    private final ClusterEnabledResolver enabled = mock(ClusterEnabledResolver.class);
    private final NodeState state = mock(NodeState.class);
    private final NodeIdentity identity = mock(NodeIdentity.class);

    @BeforeEach
    void stubIdentity() {
        when(identity.id()).thenReturn("db-node-1:8443:abcdef123456");
        when(identity.registryId()).thenReturn("db-node-1:8080");
        when(identity.host()).thenReturn("db-node-1");
        when(identity.port()).thenReturn(8443);
        when(identity.registryPort()).thenReturn(8080);
        when(identity.version()).thenReturn("2.6.0");
        when(identity.startedAt()).thenReturn(Instant.now().minusSeconds(3600));
    }

    private ClusterStatusTool tool() {
        when(nodes.identity()).thenReturn(identity);
        when(nodes.heartbeatIntervalMs()).thenReturn(10_000L);
        when(state.state()).thenReturn(NodeState.State.ACTIVE);
        return new ClusterStatusTool(nodes, leases, enabled, state);
    }

    private ToolContext admin() {
        AccessGuard actor = mock(AccessGuard.class);
        when(actor.isAdmin()).thenReturn(true);
        return new ToolContext(actor, "en");
    }

    @Test
    void anOperatorCannotReadTheClusterPageState() throws Exception {
        AccessGuard actor = mock(AccessGuard.class);
        when(actor.isAdmin()).thenReturn(false);

        Object result = tool().execute(mapper.readTree("{}"), new ToolContext(actor, "zh"));

        assertThat(((Map<?, ?>) result).get("error")).isEqualTo("error.accessDenied");
    }

    @Test
    void reportsTheRegistryThisNodeAndEachPeerWithItsLiveness() throws Exception {
        when(enabled.effective()).thenReturn(
                new ClusterEnabledResolver.Effective(true, ClusterEnabledResolver.Source.DATABASE));
        ClusterNode mine = node(identity.registryId(), "db-node-1", 8443, "ACTIVE",
                Instant.now().minusSeconds(5));
        ClusterNode peer = node("db-node-2:8080", "db-node-2", 8080, "ACTIVE",
                Instant.now().minusSeconds(120));
        when(nodes.nodes()).thenReturn(List.of(mine, peer));
        when(nodes.online(mine)).thenReturn(true);
        when(nodes.online(peer)).thenReturn(false);
        String owner = identity.id();
        when(leases.activeLeases()).thenReturn(List.of(
                new ClusterLeaseService.LeaseView("SYNC", "orders", owner,
                        Instant.now().plusSeconds(30), true)));

        String json = mapper.writeValueAsString(tool().execute(mapper.readTree("{}"), admin()));
        JsonNode out = mapper.readTree(json);

        assertThat(out.path("registryEnabled").asBoolean()).isTrue();
        assertThat(out.path("registrySource").asString()).isEqualTo("DATABASE");
        assertThat(out.path("heartbeatMs").asLong()).isEqualTo(10_000);
        assertThat(out.path("thisNode").path("node").asString()).isEqualTo("node-1");
        assertThat(out.path("thisNode").path("registered").asBoolean()).isTrue();
        assertThat(out.path("thisNode").path("state").asString()).isEqualTo("ACTIVE");

        assertThat(out.path("nodes")).hasSize(2);
        assertThat(out.path("nodes").get(0).path("node").asString()).isEqualTo("node-1");
        assertThat(out.path("nodes").get(0).path("isThisNode").asBoolean()).isTrue();
        assertThat(out.path("nodes").get(0).path("online").asBoolean()).isTrue();
        assertThat(out.path("nodes").get(1).path("node").asString()).isEqualTo("node-2");
        assertThat(out.path("nodes").get(1).path("isThisNode").asBoolean()).isFalse();
        assertThat(out.path("nodes").get(1).path("online").asBoolean()).isFalse();
        assertThat(out.path("nodes").get(1).path("heartbeatSecondsAgo").asLong())
                .isGreaterThanOrEqualTo(119);

        assertThat(out.path("leases")).hasSize(1);
        assertThat(out.path("leases").get(0).path("kind").asString()).isEqualTo("SYNC");
        assertThat(out.path("leases").get(0).path("ownerNode").asString()).isEqualTo("node-1");
        assertThat(out.path("leases").get(0).path("expiresInSeconds").asLong()).isBetween(25L, 30L);

        // Host names, ports and lease-owner ids stay on this side of the AI data boundary.
        assertThat(json).doesNotContain("db-node-1").doesNotContain("abcdef123456");
    }

    @Test
    void anUnknownLeaseOwnerBecomesAFlagNotTheRawHostAndPort() throws Exception {
        when(enabled.effective()).thenReturn(
                new ClusterEnabledResolver.Effective(true, ClusterEnabledResolver.Source.DATABASE));
        when(nodes.nodes()).thenReturn(List.of());
        when(leases.activeLeases()).thenReturn(List.of(
                new ClusterLeaseService.LeaseView("ETL", "batch-a",
                        "secret-host.internal:9999:abcdef", Instant.now().plusSeconds(30), true)));

        String json = mapper.writeValueAsString(tool().execute(mapper.readTree("{}"), admin()));
        JsonNode out = mapper.readTree(json);

        assertThat(out.path("leases").get(0).path("ownerNode").asString())
                .isEqualTo("unregistered");
        assertThat(json).doesNotContain("secret-host.internal").doesNotContain("9999");
    }

    @Test
    void withTheRegistryOffItStillShowsLeasesAndExplainsThatLeasesAreTheAuthority() throws Exception {
        when(enabled.effective()).thenReturn(
                new ClusterEnabledResolver.Effective(false, ClusterEnabledResolver.Source.DEFAULT));
        when(nodes.nodes()).thenReturn(List.of());
        when(leases.activeLeases()).thenReturn(List.of());

        String json = mapper.writeValueAsString(tool().execute(mapper.readTree("{}"), admin()));
        JsonNode out = mapper.readTree(json);

        assertThat(out.path("registryEnabled").asBoolean()).isFalse();
        assertThat(out.path("registrySource").asString()).isEqualTo("DEFAULT");
        assertThat(out.path("nodes")).isEmpty();
        assertThat(out.path("leases")).isEmpty();
        assertThat(out.path("note").asString()).contains("visibility only");
    }

    private static ClusterNode node(String id, String host, int port, String status,
                                    Instant heartbeat) {
        ClusterNode node = new ClusterNode();
        node.setNodeId(id);
        node.setHost(host);
        node.setPort(port);
        node.setVersion("2.6.0");
        node.setState(status);
        node.setHeartbeatAt(heartbeat);
        node.setStartedAt(Instant.now().minusSeconds(3600));
        return node;
    }
}
