package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.flash;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.ClusterNode;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.settings.ClusterEnabledResolver;
import com.qqmu.jync.service.cluster.ClusterLeaseService;
import com.qqmu.jync.service.cluster.ClusterNodeService;
import com.qqmu.jync.service.cluster.NodeIdentity;
import com.qqmu.jync.service.cluster.NodeState;
import com.qqmu.jync.service.settings.SystemSettingKey;
import com.qqmu.jync.service.settings.SystemSettingService;

@WebMvcTest(ClusterController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class ClusterViewTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private ClusterNodeService nodes;

    @MockitoBean
    private ClusterLeaseService leases;

    @MockitoBean
    private NodeState nodeState;

    @MockitoBean
    private ClusterEnabledResolver enabledResolver;

    @MockitoBean
    private SystemSettingService settings;

    @MockitoBean
    private AdminAuditService audit;

    @Test
    void thePageShowsNodesAndLeases() throws Exception {
        ClusterNode node = new ClusterNode();
        node.setNodeId("db-node-1:8443:abcdef123456");
        node.setHost("db-node-1");
        node.setPort(8443);
        node.setVersion("2.6.0");
        node.setState("ACTIVE");
        node.setStartedAt(Instant.now());
        node.setHeartbeatAt(Instant.now());
        when(nodes.nodes()).thenReturn(List.of(node));
        when(nodes.online(node)).thenReturn(true);
        when(nodes.enabled()).thenReturn(true);
        when(enabledResolver.effective()).thenReturn(new ClusterEnabledResolver.Effective(
                true, ClusterEnabledResolver.Source.DATABASE));
        when(nodes.heartbeatIntervalMs()).thenReturn(10_000L);
        when(nodes.identity()).thenReturn(new NodeIdentity(8443, "2.6.0"));
        when(nodeState.state()).thenReturn(NodeState.State.ACTIVE);
        when(leases.activeLeases()).thenReturn(List.of(
                new ClusterLeaseService.LeaseView("SYNC", "nightly",
                        "db-node-1:8443:abcdef123456", Instant.now().plusSeconds(60), true)));

        String page = mvc.perform(get("/system/cluster").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("db-node-1:8443:abcdef123456")
                .contains("2.6.0")
                .contains("nightly")
                .contains("/system/cluster/drain");
    }

    @Test
    void drainingPostsAndFlashes() throws Exception {
        mvc.perform(post("/system/cluster/drain").with(asAdmin()).with(csrf()))
                .andExpect(redirectedUrl("/system/cluster"))
                .andExpect(flash().attribute("message", "msg.cluster.draining"));

        verify(nodes).drain();
    }

    @Test
    void withoutTheRegistryThePageStillRendersAndOffersTheSwitch() throws Exception {
        when(nodes.nodes()).thenReturn(List.of());
        when(nodes.enabled()).thenReturn(false);
        when(enabledResolver.effective()).thenReturn(new ClusterEnabledResolver.Effective(
                false, ClusterEnabledResolver.Source.DEFAULT));
        when(nodes.heartbeatIntervalMs()).thenReturn(10_000L);
        when(nodes.identity()).thenReturn(new NodeIdentity(8080, "2.6.0"));
        when(nodeState.state()).thenReturn(NodeState.State.ACTIVE);
        when(leases.activeLeases()).thenReturn(List.of());

        String page = mvc.perform(get("/system/cluster").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("The cluster registry is off")
                .contains("/system/cluster/enabled")
                .contains("Enable cluster registry");
    }

    @Test
    void aConfigPinnedSwitchIsShownAsReadOnly() throws Exception {
        when(nodes.nodes()).thenReturn(List.of());
        when(nodes.enabled()).thenReturn(true);
        when(enabledResolver.effective()).thenReturn(new ClusterEnabledResolver.Effective(
                true, ClusterEnabledResolver.Source.CONFIG));
        when(enabledResolver.isConfigControlled()).thenReturn(true);
        when(nodes.heartbeatIntervalMs()).thenReturn(10_000L);
        when(nodes.identity()).thenReturn(new NodeIdentity(8080, "2.6.0"));
        when(nodeState.state()).thenReturn(NodeState.State.ACTIVE);
        when(leases.activeLeases()).thenReturn(List.of());

        String page = mvc.perform(get("/system/cluster").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("pinned by the configuration file");
    }

    @Test
    void enablingWritesTheSharedSettingAndReconcilesThisNode() throws Exception {
        mvc.perform(post("/system/cluster/enabled").param("enabled", "true")
                        .with(asAdmin()).with(csrf()))
                .andExpect(redirectedUrl("/system/cluster"))
                .andExpect(flash().attribute("message", "msg.cluster.enabled"));

        verify(settings).putBoolean(SystemSettingKey.CLUSTER_ENABLED, true);
        verify(nodes).reconcile();
        verify(audit).record(any(), any());
    }

    @Test
    void disablingWritesFalse() throws Exception {
        mvc.perform(post("/system/cluster/enabled").param("enabled", "false")
                        .with(asAdmin()).with(csrf()))
                .andExpect(redirectedUrl("/system/cluster"))
                .andExpect(flash().attribute("message", "msg.cluster.disabled"));

        verify(settings).putBoolean(SystemSettingKey.CLUSTER_ENABLED, false);
        verify(nodes).reconcile();
    }

    @Test
    void aConfigPinnedSwitchCannotBeChangedFromThePage() throws Exception {
        when(enabledResolver.isConfigControlled()).thenReturn(true);

        mvc.perform(post("/system/cluster/enabled").param("enabled", "true")
                        .with(asAdmin()).with(csrf()))
                .andExpect(redirectedUrl("/system/cluster"))
                .andExpect(flash().attribute("error", "error.cluster.enabled.pinned"));

        verify(settings, never()).putBoolean(any(), anyBoolean());
        verify(nodes, never()).reconcile();
    }

    private static RequestPostProcessor asAdmin() {
        return as("admin", UserRole.ADMIN);
    }

    private static RequestPostProcessor asOps() {
        return as("ops", UserRole.OPS);
    }

    private static RequestPostProcessor as(String username, UserRole role) {
        AppUser user = new AppUser();
        user.setId(1L);
        user.setUsername(username);
        user.setPasswordHash("not-checked-here");
        user.setRole(role);
        SyncUserDetails details = new SyncUserDetails(user, false);
        return authentication(new UsernamePasswordAuthenticationToken(
                details, null, details.getAuthorities()));
    }
}
