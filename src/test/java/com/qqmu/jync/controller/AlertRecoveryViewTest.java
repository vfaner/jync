package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.PageImpl;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AlertRecovery;
import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.alert.AlertRecoveryService;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.auth.SyncUserDetails;

@WebMvcTest(AlertRecoveryController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class AlertRecoveryViewTest {

    @Autowired private MockMvc mvc;
    @MockitoBean private AlertRecoveryService recoveries;
    @MockitoBean private ProjectRepository projects;

    private static RequestPostProcessor asAdmin() {
        AppUser user = new AppUser();
        user.setId(1L);
        user.setUsername("admin");
        user.setPasswordHash("not-checked-here");
        user.setRole(UserRole.ADMIN);
        SyncUserDetails principal = new SyncUserDetails(user, false);
        return authentication(new UsernamePasswordAuthenticationToken(
                principal, null, principal.getAuthorities()));
    }

    @Test
    void recoveryPageListsRecoveredAlerts() throws Exception {
        when(projects.findAllIdAndName()).thenReturn(List.of());
        AlertRecovery r = new AlertRecovery();
        r.setCategory("CDC_STOPPED");
        r.setProjectId(7L);
        r.setSubject("orders");
        r.setObjectKey("");
        r.setRecoveredAt(Instant.parse("2026-12-23T01:00:00Z"));
        when(recoveries.page(any())).thenReturn(new PageImpl<>(List.of(r)));

        String page = mvc.perform(get("/alert-recoveries").header("Accept-Language", "zh-CN")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("告警恢复历史", "CDC 停摆", "orders", "#7")
                .doesNotContain("??alert.", "??report.");
    }
}
