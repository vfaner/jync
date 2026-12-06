package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.Locale;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.info.BuildProperties;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.context.annotation.Import;
import org.springframework.data.domain.Page;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.auth.SyncUserDetails;

/**
 * The navigation groups the two families of pages (configuration and logs) instead of listing
 * every entry top-level. Viewers still see only the entries they can actually open.
 */
@WebMvcTest(DatabaseConfigController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://github.com/vfaner/jync")
class NavMenuGroupsViewTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private DatabaseConfigService databaseConfigService;
    @MockitoBean
    private BuildProperties buildProperties;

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

    private String render(UserRole role) throws Exception {
        when(databaseConfigService.findPageByRole(any(), any(), anyInt(), anyInt()))
                .thenReturn(Page.empty());
        return mvc.perform(get("/databases")
                        .locale(Locale.SIMPLIFIED_CHINESE)
                        .with(as(role)))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
    }

    @Test
    void adminSeesBothGroupsWithEveryChild() throws Exception {
        String page = render(UserRole.ADMIN);

        assertThat(page).contains("配置管理", "日志管理");
        assertThat(page).contains("href=\"/databases\"", "href=\"/ai\"",
                "href=\"/external-auth\"");
        assertThat(page).contains("href=\"/change-logs\"", "href=\"/audits\"",
                "href=\"/system-logs\"");
        assertThat(page).contains("审计日志", "系统日志", "外部认证");
    }

    @Test
    void viewerOnlySeesEntriesTheyCanOpen() throws Exception {
        String page = render(UserRole.VIEWER);

        assertThat(page).contains("配置管理", "日志管理");
        assertThat(page).contains("href=\"/databases\"", "href=\"/ai\"");
        assertThat(page).contains("href=\"/change-logs\"", "href=\"/system-logs\"");
        assertThat(page).doesNotContain("href=\"/external-auth\"", "href=\"/audits\"");
        assertThat(page).doesNotContain("审计日志", "外部认证");
    }

    @Test
    void theSyncGroupHoldsRealTimeSyncAndEtl() throws Exception {
        String page = render(UserRole.ADMIN);

        // The menu entry is the job family, not the old "Project" wording; each workflow is a
        // child, so the real-time engine and ETL no longer compete for one top-level slot.
        assertThat(page).contains("同步任务", "实时同步", "ETL 任务", "专属迁移");
        // Match the menu labels, not the logo tagline ("数据库实时同步") that happens to
        // contain the same word.
        assertThat(page.indexOf(">同步任务<")).isLessThan(page.indexOf(">实时同步<"));
        assertThat(page).containsPattern("href=\"/projects\"[\\s\\S]{0,200}>实时同步<");
        assertThat(page).containsPattern("href=\"/etl\"[\\s\\S]{0,200}>ETL 任务<");
        assertThat(page).containsPattern("href=\"/migrations\"[\\s\\S]{0,200}>专属迁移<");
        assertThat(page).doesNotContainPattern("href=\"/projects\"[\\s\\S]{0,200}>项目<");
    }

    @Test
    void theSyncGroupHoldsRealTimeSyncAndEtlInEnglishToo() throws Exception {
        when(databaseConfigService.findPageByRole(any(), any(), anyInt(), anyInt()))
                .thenReturn(Page.empty());
        String page = mvc.perform(get("/databases")
                        .locale(Locale.ENGLISH)
                        .with(as(UserRole.ADMIN)))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("Sync tasks", "Real-time sync", "ETL tasks",
                "Dedicated migration");
        assertThat(page).containsPattern("href=\"/projects\"[\\s\\S]{0,200}>Real-time sync<");
        assertThat(page).containsPattern("href=\"/etl\"[\\s\\S]{0,200}>ETL tasks<");
        assertThat(page).containsPattern(
                "href=\"/migrations\"[\\s\\S]{0,200}>Dedicated migration<");
    }

    @Test
    void theConfigurationGroupIsMarkedActiveOnAConfigurationPage() throws Exception {
        String page = render(UserRole.ADMIN);

        assertThat(page).containsPattern("nav-links-group is-active[\\s\\S]{0,400}配置管理");
        // Exactly one group carries the active marker; the logs group is not highlighted
        // just because a configuration page happens to be open.
        assertThat(page.split("nav-links-group is-active", -1)).hasSize(2);
    }
}
