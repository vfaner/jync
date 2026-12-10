package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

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
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.DashboardService;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.HostInfo;
import com.qqmu.jync.service.HostTopProcesses;
import com.qqmu.jync.service.metrics.MetricsQueryService;
import com.qqmu.jync.service.SystemMetrics;

/**
 * The rotation gate renders the shell without statistics: a bound live poller whose fragment
 * request is bounced by the gate used to reload the page forever.
 */
@WebMvcTest(DashboardController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class DashboardGateViewTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private DashboardService dashboardService;
    @MockitoBean
    private SystemMetrics systemMetrics;
    @MockitoBean
    private HostInfo hostInfo;
    @MockitoBean
    private HostTopProcesses hostTopProcesses;
    @MockitoBean
    private MetricsQueryService metricsQueryService;

    private static RequestPostProcessor as(boolean expired) {
        AppUser user = new AppUser();
        user.setId(1L);
        user.setUsername("admin");
        user.setPasswordHash("x");
        user.setRole(UserRole.ADMIN);
        SyncUserDetails principal = new SyncUserDetails(user, false, expired);
        return authentication(new UsernamePasswordAuthenticationToken(
                principal, null, principal.getAuthorities()));
    }

    @Test
    void anExpiredPasswordGetsTheShellWithoutTheStatGrid() throws Exception {
        String page = mvc.perform(get("/").with(as(true)))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).doesNotContain("id=\"stat-grid\"");
    }

}
