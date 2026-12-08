package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.context.annotation.Import;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.AuditEvent;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.audit.AuditDetailRenderer;
import com.qqmu.jync.service.auth.SyncUserDetails;

/**
 * The admin audit page as served HTML.
 *
 * <p>Every action badge must resolve to a localized label (an unresolved key would render as
 * "??audit.action.X"), and the page must offer no affordance to delete anything — the
 * append-only guarantee is invisible to admins precisely because there is no button.
 * Role enforcement lives in SecurityConfigTest; this slice signs in as ADMIN throughout.
 */
@WebMvcTest(AuditController.class)
@Import({GlobalModelAdvice.class, AuditDetailRenderer.class})
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class AuditControllerViewTest {

    @Autowired private MockMvc mvc;
    @MockitoBean private AdminAuditService auditService;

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

    private String render() throws Exception {
        return mvc.perform(get("/audits").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
    }

    @Test
    void rowsRenderActorDetailAndALocalizedActionBadge() throws Exception {
        when(auditService.count()).thenReturn(2L);
        AuditEvent failedLogin = AuditEvent.of("admin", AuditAction.LOGIN_FAILED,
                "BadCredentials from 10.0.0.9");
        failedLogin.setId(1L);
        AuditEvent cleared = AuditEvent.of("admin", AuditAction.CHANGELOG_CLEAR,
                "Cleared 42 entries");
        cleared.setId(2L);
        when(auditService.page(anyInt(), anyInt()))
                .thenReturn(new PageImpl<>(List.of(failedLogin, cleared)));

        String page = render();

        assertThat(page).contains("admin");
        assertThat(page).contains("BadCredentials from 10.0.0.9");
        assertThat(page).contains("Cleared 42 entries");
        assertThat(page).doesNotContain("??audit.action.LOGIN_FAILED",
                "??audit.action.CHANGELOG_CLEAR", "??audit.title", "??nav.audits");
        // Failed sign-ins get the danger badge so a brute-force streak is scannable.
        assertThat(page).contains("badge-danger");
    }

    @Test
    void theEmptyStateExplainsItself() throws Exception {
        when(auditService.count()).thenReturn(0L);
        when(auditService.page(anyInt(), anyInt()))
                .thenReturn(new PageImpl<>(List.of(), PageRequest.of(0, 20), 0));

        String page = render();

        assertThat(page).contains("empty-ico");
        assertThat(page).doesNotContain("??audit.empty");
    }

    @Test
    void theDateFilterUsesTheRangeQueriesAndEchoesItsBounds() throws Exception {
        when(auditService.countInRange(any(), any())).thenReturn(1L);
        AuditEvent login = AuditEvent.of("admin", AuditAction.LOGIN, "Signed in");
        login.setId(1L);
        when(auditService.pageInRange(any(), any(), anyInt(), anyInt()))
                .thenReturn(new PageImpl<>(List.of(login)));

        String page = mvc.perform(get("/audits?from=2026-12-01&to=2026-12-05")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("name=\"from\" value=\"2026-12-01\"")
                .contains("name=\"to\" value=\"2026-12-05\"")
                .contains("2026-12-01 ~ 2026-12-05")
                .contains("data-from-name=\"from\"")
                // The pager must carry the filter, or page 2 would silently drop it.
                .contains("from=2026-12-01");
        verify(auditService).countInRange(any(), any());
        verify(auditService, never()).count();
    }

    @Test
    void thePageOffersNoRowLevelRemovalOnlyTheAdminDatePurge() throws Exception {
        when(auditService.count()).thenReturn(1L);
        AuditEvent login = AuditEvent.of("admin", AuditAction.LOGIN,
                "Signed in from 127.0.0.1");
        login.setId(1L);
        when(auditService.page(anyInt(), anyInt()))
                .thenReturn(new PageImpl<>(List.of(login)));

        String page = render();

        // The layout contributes exactly two POST forms (logout, password modal); the audit
        // page adds none — the date purge is a button + JSON fetch, not a form, and there is
        // no per-row delete of any kind.
        int postForms = java.util.regex.Pattern.compile("method=\"post\"")
                .matcher(page).results().mapToInt(m -> 1).sum();
        assertThat(postForms).isEqualTo(2);
        assertThat(page).doesNotContain("data-role=\"api-btn\"");
        assertThat(page).contains("data-open-modal=\"log-purge-modal\"");
    }
}
