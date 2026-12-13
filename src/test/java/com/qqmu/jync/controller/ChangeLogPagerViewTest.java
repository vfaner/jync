package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.context.annotation.Import;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.ChangeLogService;
import com.qqmu.jync.service.ChangeLogDetailsLocalizer;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.auth.SyncUserDetails;

/**
 * The log replaced its old fixed-50 prev/next footer with the shared pager: the requested
 * size must reach the repository query, the window must render around the current page, and
 * an out-of-range page must clamp instead of rendering an empty last slice.
 */
@WebMvcTest(ChangeLogController.class)
@Import({GlobalModelAdvice.class, ChangeLogDetailsLocalizer.class})
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class ChangeLogPagerViewTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private ChangeLogService changeLogService;

    @MockitoBean
    private ProjectService projectService;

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

    private void stubLogOf(long totalEntries, Pageable echo) {
        ChangeLog entry = new ChangeLog();
        entry.setId(1L);
        entry.setObjectType(ObjectType.TABLE);
        entry.setObjectName("orders");
        entry.setChangeType(ChangeType.CREATE);
        entry.setSuccess(true);
        entry.setOccurredAt(Instant.now());
        Page<ChangeLog> page = new PageImpl<>(List.of(entry), echo, totalEntries);
        when(changeLogService.count(any(), anyBoolean())).thenReturn(totalEntries);
        when(changeLogService.page(any(), anyBoolean(), any(Pageable.class), org.mockito.ArgumentMatchers.anyLong())).thenReturn(page);
        when(projectService.findAllIdNameOwner()).thenReturn(List.of());
    }

    private String render(String query) throws Exception {
        return mvc.perform(get("/change-logs" + query).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
    }

    @Test
    void theRequestedSizeReachesTheQueryAndTheWindowRendersAroundThePage() throws Exception {
        stubLogOf(400, PageRequest.of(1, 15));

        String html = render("?size=15&page=2");

        ArgumentCaptor<Pageable> captor = ArgumentCaptor.forClass(Pageable.class);
        verify(changeLogService).page(any(), anyBoolean(), captor.capture(), org.mockito.ArgumentMatchers.anyLong());
        assertThat(captor.getValue().getPageSize()).isEqualTo(15);
        assertThat(captor.getValue().getPageNumber()).isEqualTo(1);

        assertThat(html)
                .contains("is-current\">2</span>")
                .contains("value=\"15\" selected=\"selected\"")
                // 27 pages: the right ellipsis widens spanRight by five in place.
                .contains("spanR=6")
                .contains("max=\"27\"");
    }

    @Test
    void anOutOfRangePageClampsToTheLastPage() throws Exception {
        stubLogOf(400, PageRequest.of(19, 20));

        String html = render("?page=999");

        ArgumentCaptor<Pageable> captor = ArgumentCaptor.forClass(Pageable.class);
        verify(changeLogService).page(any(), anyBoolean(), captor.capture(), org.mockito.ArgumentMatchers.anyLong());
        assertThat(captor.getValue().getPageNumber()).isEqualTo(19);
        assertThat(html).contains("is-current\">20</span>");
    }

    @Test
    void theDurationColumnReadsInHumanUnits() throws Exception {
        ChangeLog entry = new ChangeLog();
        entry.setId(1L);
        entry.setObjectType(ObjectType.DATA);
        entry.setObjectName("COURSE");
        entry.setChangeType(ChangeType.INSERT);
        entry.setSuccess(true);
        entry.setDurationMs(99_550L);
        entry.setOccurredAt(Instant.now());
        when(changeLogService.count(any(), anyBoolean())).thenReturn(1L);
        when(changeLogService.page(any(), anyBoolean(), any(Pageable.class), org.mockito.ArgumentMatchers.anyLong()))
                .thenReturn(new PageImpl<>(List.of(entry), PageRequest.of(0, 20), 1));
        when(projectService.findAllIdNameOwner()).thenReturn(List.of());

        String html = render("");

        assertThat(html).contains("1m 39s").doesNotContain("99550 ms");
    }

    @Test
    void theFailureFilterIsThreadedToTheServiceAndShownChecked() throws Exception {
        stubLogOf(3, PageRequest.of(0, 20));

        String html = render("?failedOnly=true");

        verify(changeLogService).count(any(), org.mockito.ArgumentMatchers.eq(true));
        verify(changeLogService).page(any(), org.mockito.ArgumentMatchers.eq(true),
                any(Pageable.class), org.mockito.ArgumentMatchers.anyLong());
        assertThat(html).contains("name=\"failedOnly\"")
                .contains("checked=\"checked\"");
        // Paging must not drop the filter.
        assertThat(html).contains("failedOnly=true");
    }

    @Test
    void thePurgeCarriesTheFailureFilterScope() throws Exception {
        when(changeLogService.purgeBefore(any(), org.mockito.ArgumentMatchers.isNull(),
                org.mockito.ArgumentMatchers.eq(true))).thenReturn(1);

        mvc.perform(post("/change-logs/purge")
                        .with(org.springframework.security.test.web.servlet.request
                                .SecurityMockMvcRequestPostProcessors.csrf())
                        .param("date", java.time.LocalDate.now().minusDays(1).toString())
                        .param("failedOnly", "true").with(asAdmin()))
                .andExpect(status().isOk());
        // The hidden flag must reach the service: ignoring it purged successes too.
        verify(changeLogService).purgeBefore(any(), org.mockito.ArgumentMatchers.isNull(),
                org.mockito.ArgumentMatchers.eq(true));
    }

    @Test
    void withoutTheFilterTheCheckboxIsUncheckedAndTheFlagIsFalse() throws Exception {
        stubLogOf(3, PageRequest.of(0, 20));

        String html = render("");

        verify(changeLogService).count(any(), org.mockito.ArgumentMatchers.eq(false));
        int checkbox = html.indexOf("name=\"failedOnly\"");
        assertThat(checkbox).as("the filter control is rendered").isGreaterThan(-1);
        assertThat(html.substring(checkbox, html.indexOf('>', checkbox)))
                .doesNotContain("checked");
        assertThat(html).doesNotContain("failedOnly=true");
    }
}
