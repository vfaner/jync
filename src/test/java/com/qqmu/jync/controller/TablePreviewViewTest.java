package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.context.annotation.Import;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcOperationsService;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.projection.redis.RedisTargetService;

/**
 * The read-only preview entry points on the project detail page.
 *
 * <p>Every progress row must offer both sides, and the modal must be present in the page
 * (app.js only fills it). Labels resolve through i18n, never as raw keys.
 */
@WebMvcTest(ProjectController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class TablePreviewViewTest {

    @Autowired private MockMvc mvc;
    @MockitoBean private ProjectService projectService;
    @MockitoBean private DatabaseConfigService databaseConfigService;
    @MockitoBean private CdcOperationsService cdcOperationsService;
    @MockitoBean private CdcConsumerManager cdcConsumerManager;
    @MockitoBean private CdcPositionStore cdcPositionStore;
    @MockitoBean private RedisTargetService redisTargetService;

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

    private static RequestPostProcessor asViewer() {
        AppUser user = new AppUser();
        user.setId(2L);
        user.setUsername("view");
        user.setPasswordHash("not-checked-here");
        user.setRole(UserRole.VIEWER);
        SyncUserDetails principal = new SyncUserDetails(user, false);
        return authentication(new UsernamePasswordAuthenticationToken(
                principal, null, principal.getAuthorities()));
    }

    private String render() throws Exception {
        return render(asAdmin());
    }

    private String render(RequestPostProcessor user) throws Exception {
        Project project = new Project();
        project.setId(1L);
        project.setName("proj");
        project.setEnabled(true);
        when(projectService.findById(1L)).thenReturn(Optional.of(project));
        when(projectService.loadConfig(project)).thenReturn(new SyncConfig());
        when(databaseConfigService.findAll()).thenReturn(List.of());
        when(projectService.findTask(1L)).thenReturn(Optional.empty());
        when(projectService.findFullLoadProgress(1L)).thenReturn(java.util.Map.of());
        when(projectService.isScheduled(1L)).thenReturn(false);
        when(projectService.listSourceObjects(1L)).thenReturn(new ProjectService.SourceObjects());

        SyncProgress progress = new SyncProgress();
        progress.setObjectName("ITEMS");
        when(projectService.findProgress(1L)).thenReturn(List.of(progress));
        when(projectService.findTableSyncStatuses(eq(1L), any(), any())).thenReturn(List.of(
                new ProjectService.TableSyncStatus("ITEMS", ProjectService.SyncState.COMPLETED,
                        10L, java.time.Instant.now(), null, null, "TIMESTAMP", "UPDATED_AT",
                        true, null, ProjectService.IncrementalState.RUNNING)));

        return mvc.perform(get("/projects/1").with(user))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
    }

    @Test
    void eachProgressRowOffersOnePreviewTriggerAndTheModalHasBothSides() throws Exception {
        String html = render();

        assertThat(html).contains("data-role=\"preview\"");
        assertThat(html).contains("data-role=\"preview-side\"");
        assertThat(html).contains("data-side=\"source\"");
        assertThat(html).contains("data-side=\"target\"");
        assertThat(html).contains("data-table=\"ITEMS\"");
        assertThat(html).contains("data-action=\"/api/projects/1/preview\"");
        assertThat(html).contains("id=\"preview-modal\"");
        assertThat(html).contains("id=\"preview-body\"");
        assertThat(html).contains("data-status-cell=\"rowsSynced\"");
    }

    /**
     * The endpoints are admin-only; offering a viewer a button that is guaranteed to come
     * back 403 is worse than not showing it.
     */
    @Test
    void aViewerIsNotOfferedThePreviewButtons() throws Exception {
        assertThat(render(asViewer())).doesNotContain("data-role=\"preview\"");
    }

    @Test
    void thePreviewLabelsAreLocalizedInTheEnglishPage() throws Exception {
        String html = render();

        assertThat(html).contains(">Preview</span>");
        assertThat(html).contains(">Source</button>");
        assertThat(html).contains(">Target</button>");
        // The key name itself now legitimately appears in the JS dictionary; unresolved
        // messages still must not leak in the "??key??" form.
        assertThat(html).doesNotContain("??preview");
    }

    /**
     * app.js renders the modal title and the side label through {@code t()}, which reads
     * {@code window.JyncMessages}. A key missing from that dictionary does not fail the page —
     * it silently shows the raw key ("preview.title · customers") to the user.
     */
    @Test
    void thePreviewModalTitleAndSideLabelsAreInTheJsDictionary() throws Exception {
        String html = render();

        assertThat(html).contains("'preview.title': \"Preview\"");
        assertThat(html).contains("'preview.source': \"Source\"");
        assertThat(html).contains("'preview.target': \"Target\"");
    }

    @Test
    void theProgressCardOffersAProjectWideBatchCheck() throws Exception {
        String html = render();

        assertThat(html).contains("data-role=\"batch-check-open\"");
        assertThat(html).contains("id=\"batch-check-modal\"");
        assertThat(html).contains("data-role=\"batch-check-row\"");
        assertThat(html).contains("data-action=\"/api/projects/1/preview-check\"");
        assertThat(html).contains("id=\"batch-check-rows\"");
        assertThat(html).contains(">Batch check</span>");
    }

    @Test
    void thePreviewModalOffersTheFirstTenRowsCheckInsteadOfASeparateAuditModal() throws Exception {
        String html = render();

        assertThat(html).contains("data-role=\"preview-check-tab\"");
        assertThat(html).contains("data-check-action=\"/api/projects/1/preview-check\"");
        assertThat(html).contains("id=\"preview-check-rows\"");
        assertThat(html).contains(">Content check</button>");
        assertThat(html).doesNotContain("data-role=\"content-audit\"");
        assertThat(html).doesNotContain("id=\"content-audit-modal\"");
        assertThat(html).doesNotContain("??previewCheck");
    }

    /**
     * The check reads rows from both configured databases; a viewer must not be offered a
     * control that would always come back 403.
     */
    @Test
    void aViewerGetsNoPreviewOrCheckTriggerEvenWhenTheModalShellIsRendered() throws Exception {
        String html = render(asViewer());

        assertThat(html).doesNotContain("data-role=\"preview\"");
        assertThat(html).doesNotContain("data-check-action=");
    }

    /**
     * app.js resolves the status, labels and skip reasons through {@code t()} at runtime;
     * a key missing from the dictionary silently shows the raw key to the user.
     */
    @Test
    void theContentAuditLabelsAreInTheJsDictionary() throws Exception {
        String html = render();

        assertThat(html).contains("'contentAudit.running': \"Sampling rows and comparing values...\"");
        assertThat(html).contains("'contentAudit.status.MISMATCH': \"Content differs\"");
        assertThat(html).contains("'contentAudit.reason.never-synced': "
                + "\"This table has no sync record yet; run a sync first\"");
        assertThat(html).contains("'contentAudit.summary': "
                + "\"{0} sampled, {1} matched, {2} differ, {3} missing on target\"");
        assertThat(html).contains("'previewCheck.summary': "
                + "\"{0} row(s) compared: {1} match, {2} differ, {3} missing on target\"");
        assertThat(html).contains("'preview.metaSource': \"Source: {0}\"");
    }

    @Test
    void theProgressTableDropsTheCursorWatermarkAndLifetimeRowCounter() throws Exception {
        String html = render();

        assertThat(html).doesNotContain("<th>Last synced value</th>");
        // Cumulative changed rows moved out of the page entirely; exact counts live in the
        // row-count modal's source/target/difference columns.
        assertThat(countOccurrences(html, ">Rows changed</th>")).isZero();
    }

    private static int countOccurrences(String text, String needle) {
        int count = 0;
        for (int at = text.indexOf(needle); at >= 0; at = text.indexOf(needle, at + needle.length())) {
            count++;
        }
        return count;
    }

    @Test
    void anAdminSeesTheRowCountEntryAndItsModal() throws Exception {
        String html = render();

        assertThat(html).contains("data-role=\"row-count-open\"");
        assertThat(html).contains("id=\"row-count-modal\"");
        assertThat(html).contains("data-role=\"row-count-row\"");
        assertThat(html).contains("data-object=\"ITEMS\"");
        assertThat(html).contains("data-role=\"status\"");
        assertThat(html).contains(">Check row counts</span>");
        assertThat(html).contains(">Source rows</th>");
        // Parameterized text must reach app.js as a literal {0}, not be consumed by
        // MessageFormat at render time — app.js does the substitution.
        assertThat(html).contains("for {0} table(s)");
        assertThat(html).contains("{0} table(s): {1} consistent");
        assertThat(html).doesNotContain("??rowcount");
    }

    /**
     * 清单只列「已有同步记录」的表,不解释会被读成「其余表已经同步完了」。用户选了
     * 1000 张却只看到一百来行,正是这个误会。
     */
    @Test
    void theRowCountModalExplainsThatOnlyTablesWithSyncRecordsAreListed() throws Exception {
        String html = render();

        assertThat(html).contains("All selected tables are listed");
        assertThat(html).doesNotContain("??rowcount.scopeHint");
    }

    @Test
    void aViewerGetsNeitherTheRowCountButtonNorTheModal() throws Exception {
        String html = render(asViewer());

        assertThat(html).doesNotContain("data-role=\"row-count-open\"");
        assertThat(html).doesNotContain("id=\"row-count-modal\"");
    }

    /**
     * app.js writes the per-row status through {@code t()}; a key missing from the
     * dictionary silently shows the raw key instead of the label.
     */
    @Test
    void theRowCountStatusLabelsAreInTheJsDictionary() throws Exception {
        String html = render();

        assertThat(html).contains("'rowcount.checking': \"Counting...\"");
        assertThat(html).contains("'rowcount.consistent': \"Consistent\"");
        assertThat(html).contains("'rowcount.mismatch': \"Mismatch\"");
        assertThat(html).contains("'rowcount.timeout': \"Timed out\"");
        assertThat(html).contains("'rowcount.badgeClean': \"{0} checked, all consistent\"");
    }
}
