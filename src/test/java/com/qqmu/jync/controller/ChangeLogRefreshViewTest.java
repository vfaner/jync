package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.when;
import static org.mockito.ArgumentMatchers.any;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;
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
 * The change-log page's refresh controls, rendered for real.
 *
 * <p>The page is a server-rendered snapshot of a table the sync engine keeps appending to, so
 * without these controls it silently goes stale the moment you open it. Two things are easy to
 * break and invisible in a unit test:
 *
 * <ul>
 *   <li>the controls landing <em>inside</em> the {@code th:if="${isAdmin}"} that wraps the
 *       purge button — refreshing is a read, and a viewer who can read the log needs it most;
 *   <li>the new {@code log.refresh.*} keys missing from a bundle, which Thymeleaf renders as
 *       {@code ??log.refresh??} rather than failing.
 * </ul>
 */
@WebMvcTest(ChangeLogController.class)
@Import({GlobalModelAdvice.class, ChangeLogDetailsLocalizer.class})
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class ChangeLogRefreshViewTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private ChangeLogService changeLogService;

    @MockitoBean
    private ProjectService projectService;

    private static RequestPostProcessor as(UserRole role) {
        AppUser user = new AppUser();
        user.setId(1L);
        user.setUsername(role == UserRole.ADMIN ? "admin" : "view");
        user.setPasswordHash("not-checked-here");
        user.setRole(role);
        SyncUserDetails principal = new SyncUserDetails(user, false);
        return authentication(new UsernamePasswordAuthenticationToken(
                principal, null, principal.getAuthorities()));
    }

    /** One entry is enough: it is the table's presence, not its contents, that matters here. */
    private void stubOnePageOf(int totalEntries, int pageNumber) {
        ChangeLog entry = new ChangeLog();
        entry.setId(1L);
        entry.setObjectType(ObjectType.TABLE);
        entry.setObjectName("orders");
        entry.setChangeType(ChangeType.CREATE);
        entry.setSuccess(true);
        entry.setOccurredAt(Instant.now());
        Pageable pageable = PageRequest.of(pageNumber, 50);
        Page<ChangeLog> page = new PageImpl<>(List.of(entry), pageable, totalEntries);
        when(changeLogService.count(any(), anyBoolean())).thenReturn((long) totalEntries);
        when(changeLogService.page(any(), anyBoolean(), any(Pageable.class), org.mockito.ArgumentMatchers.anyLong())).thenReturn(page);
        when(projectService.findAllIdNameOwner()).thenReturn(List.of());
    }

    private String render(RequestPostProcessor who, String query, String acceptLanguage)
            throws Exception {
        return mvc.perform(get("/change-logs" + query)
                        .header("Accept-Language", acceptLanguage)
                        .with(who))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
    }

    @Test
    void aViewerGetsTheRefreshControlsWithoutGettingTheClearButton() throws Exception {
        stubOnePageOf(1, 0);

        String html = render(as(UserRole.VIEWER), "", "zh-CN");

        // The whole reason the controls sit outside the isAdmin block.
        assertThat(html)
                .contains("data-role=\"log-refresh\"")
                .contains("data-role=\"log-auto\"");
        // ...and the reason they could not simply be added next to it.
        assertThat(html).doesNotContain("/change-logs/clear");
    }

    @Test
    void anAdminGetsBothTheRefreshControlsAndTheClearButton() throws Exception {
        stubOnePageOf(1, 0);

        String html = render(as(UserRole.ADMIN), "", "zh-CN");

        assertThat(html)
                .contains("data-role=\"log-refresh\"")
                .contains("data-role=\"log-auto\"")
                .contains("data-open-modal=\"log-purge-modal\"");
    }

    /**
     * The refresh swaps these two nodes by id and leaves the rest of the page alone. Renaming or
     * dropping either turns auto-refresh into a silent no-op — the timer keeps firing, the table
     * never changes.
     */
    @Test
    void thePageExposesTheTwoNodesTheRefreshSwaps() throws Exception {
        stubOnePageOf(1, 0);

        String html = render(as(UserRole.ADMIN), "", "zh-CN");

        assertThat(html).contains("id=\"log-card\"").contains("id=\"log-count\"");
    }

    /**
     * The auto refresh fetches only #log-card; the count badge lives outside it, so the
     * fragment must carry the hidden mirror the script copies the number from.
     */
    @Test
    void theRefreshFragmentCarriesTheCardAndTheCountMirror() throws Exception {
        stubOnePageOf(7, 0);

        String fragment = render(as(UserRole.ADMIN), "?fragment=log-card", "zh-CN");

        assertThat(fragment).contains("id=\"log-card\"", "id=\"log-count-mirror\"")
                .doesNotContain("<!DOCTYPE html>")
                .doesNotContain("id=\"nav\"");
    }

    /**
     * The hidden per-row DDL carriers must live inside #log-card: the auto refresh only
     * swaps that fragment, and a carrier left outside would make the dialog of a newly
     * arrived DDL row open with an empty statement.
     */
    @Test
    void theRefreshFragmentCarriesTheHiddenDdlSql() throws Exception {
        ChangeLog entry = new ChangeLog();
        entry.setId(1L);
        entry.setObjectType(ObjectType.TABLE);
        entry.setObjectName("orders");
        entry.setChangeType(ChangeType.CREATE);
        entry.setSuccess(false);
        entry.setOccurredAt(Instant.now());
        entry.setDetails("CDC_SKIPPED_DDL: alter table orders add column c int");
        entry.setTargetDdlSql("ALTER TABLE orders ADD COLUMN c INT");
        Page<ChangeLog> page = new PageImpl<>(List.of(entry), PageRequest.of(0, 50), 1);
        when(changeLogService.count(any(), anyBoolean())).thenReturn(1L);
        when(changeLogService.page(any(), anyBoolean(), any(Pageable.class),
                org.mockito.ArgumentMatchers.anyLong())).thenReturn(page);
        when(projectService.findAllIdNameOwner()).thenReturn(List.of());

        String fragment = render(as(UserRole.ADMIN), "?fragment=log-card", "zh-CN");

        assertThat(fragment).contains("id=\"ddl-sql-1\"")
                .contains("ALTER TABLE orders ADD COLUMN c INT");
    }

    @Test
    void bothBundlesResolveTheRefreshCopy() throws Exception {
        stubOnePageOf(1, 0);

        // A missing key renders as ??log.refresh_zh_CN?? instead of failing, so assert on the
        // marker rather than trusting the page to blow up.
        assertThat(render(as(UserRole.ADMIN), "", "zh-CN")).doesNotContain("??");
        assertThat(render(as(UserRole.ADMIN), "", "en-US")).doesNotContain("??");
    }

    /**
     * The log is newest-first, so on page 2 every arriving entry pushes the rows you are reading
     * downwards. Auto-refresh is disabled there rather than left to shuffle the page underneath
     * the reader — and disabled visibly, with the reason in the tooltip.
     */
    @Test
    void autoRefreshIsDisabledOnPagesOtherThanTheFirst() throws Exception {
        stubOnePageOf(120, 1);

        // The page number now comes from the URL (the pager owns it), not from the
        // repository's echoed pageable — so ask for page 2 explicitly.
        String html = render(as(UserRole.ADMIN), "?page=2", "zh-CN");

        int auto = html.indexOf("data-role=\"log-auto\"");
        assertThat(auto).as("the auto-refresh button is rendered").isGreaterThan(-1);
        String button = html.substring(auto, html.indexOf('>', auto));
        assertThat(button).contains("disabled").contains("title=");

        // The manual button stays usable: one refresh on demand does not shuffle anything.
        int manual = html.indexOf("data-role=\"log-refresh\"");
        assertThat(html.substring(manual, html.indexOf('>', manual))).doesNotContain("disabled");
    }

    @Test
    void theFirstPageLeavesAutoRefreshEnabled() throws Exception {
        stubOnePageOf(120, 0);

        String html = render(as(UserRole.ADMIN), "", "zh-CN");

        int auto = html.indexOf("data-role=\"log-auto\"");
        // No tooltip either: the explanation exists only to justify the disabled state, and an
        // empty title="" would leave an unexplained hover target on a perfectly usable button.
        assertThat(html.substring(auto, html.indexOf('>', auto)))
                .doesNotContain("disabled")
                .doesNotContain("title=");
    }
}
