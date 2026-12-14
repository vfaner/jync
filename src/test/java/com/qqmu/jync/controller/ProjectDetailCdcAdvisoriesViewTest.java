package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcOperationsService;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.projection.redis.RedisTargetService;

/** CDC advisories on the detail page: same-source PG tasks and target pool contention. */
@WebMvcTest(ProjectController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class ProjectDetailCdcAdvisoriesViewTest {

    @Autowired private MockMvc mvc;
    @MockitoBean private ProjectService projectService;
    @MockitoBean private DatabaseConfigService databaseConfigService;
    @MockitoBean private CdcOperationsService cdcOperationsService;
    @MockitoBean private CdcConsumerManager cdcConsumerManager;
    @MockitoBean private CdcPositionStore cdcPositionStore;
    @MockitoBean private RedisTargetService redisTargetService;

    @Test
    void warnsAboutPeerPgTasksOnTheSameSourceAndSharedTargetPool() throws Exception {
        Project project = pgProject(1L, "main", true);
        Project peerA = pgProject(2L, "peer-a", true);
        Project peerB = pgProject(3L, "peer-b", true);
        stub(project, List.of(project, peerA), List.of(project, peerA, peerB), 2);

        String page = render("zh-CN");

        assertThat(page).contains("同一源库上还有 1 个 PG 逻辑 CDC 任务（peer-a）");
        assertThat(page).contains("目标连接「target-pg」被 3 个启用中的 CDC 任务共用");
        assertThat(page).contains("至少 5");
    }

    @Test
    void noBannerWhenNoPeersAndPoolIsWideEnough() throws Exception {
        Project project = pgProject(1L, "main", false);
        stub(project, List.of(project), List.of(project), 5);

        String page = render("zh-CN");

        assertThat(page).doesNotContain("同一源库上还有");
        assertThat(page).doesNotContain("目标连接「");
    }

    @Test
    void warnsWhenAnotherConnectionConfigPointsAtTheSamePhysicalTarget() throws Exception {
        Project project = pgProject(1L, "main", true);
        project.setTargetDbId(20L);
        Project other = pgProject(2L, "peer-b", true);
        other.setTargetDbId(21L);
        DatabaseConfig cfg20 = new DatabaseConfig();
        cfg20.setId(20L);
        cfg20.setName("target-a");
        cfg20.setType(DatabaseType.POSTGRESQL);
        cfg20.setHost("10.0.0.9");
        cfg20.setPort(5432);
        cfg20.setDatabaseName("dw");
        cfg20.setPoolSize(10);
        DatabaseConfig cfg21 = new DatabaseConfig();
        cfg21.setId(21L);
        cfg21.setName("target-b");
        cfg21.setType(DatabaseType.POSTGRESQL);
        cfg21.setHost("10.0.0.9");
        cfg21.setPort(5432);
        cfg21.setDatabaseName("dw");
        cfg21.setPoolSize(10);
        when(projectService.findById(1L)).thenReturn(Optional.of(project));
        when(projectService.loadConfig(project)).thenReturn(pgConfig());
        when(projectService.findBySourceDbId(10L)).thenReturn(List.of(project));
        when(projectService.findEnabled()).thenReturn(List.of(project, other));
        when(databaseConfigService.findById(10L)).thenReturn(Optional.of(pgSource()));
        when(databaseConfigService.findById(20L)).thenReturn(Optional.of(cfg20));
        when(databaseConfigService.findAllById(org.mockito.ArgumentMatchers.any())).thenReturn(List.of(cfg21));
        stubPageBasics();

        String page = render("zh-CN");

        assertThat(page).contains("同一物理目标库上还有 1 个使用其他连接配置的启用 CDC 任务（peer-b）");
        assertThat(page).doesNotContain("目标连接「");
    }

    @Test
    void theEnglishPageExplainsBothHazards() throws Exception {
        Project project = pgProject(1L, "main", true);
        Project peerA = pgProject(2L, "peer-a", true);
        stub(project, List.of(project, peerA), List.of(project, peerA, pgProject(3L, "peer-b", true)), 2);

        String page = render("en-US");

        assertThat(page).contains("1 other PG logical CDC task(s) share this source database (peer-a)");
        assertThat(page).contains("Target connection target-pg is shared by 3 enabled CDC task(s)");
    }

    private void stub(Project project, List<Project> sameSource, List<Project> sameTarget,
                      int targetPoolSize) {
        DatabaseConfig source = new DatabaseConfig();
        source.setId(10L);
        source.setName("source-pg");
        source.setType(DatabaseType.POSTGRESQL);
        DatabaseConfig target = new DatabaseConfig();
        target.setId(20L);
        target.setName("target-pg");
        target.setType(DatabaseType.POSTGRESQL);
        target.setPoolSize(targetPoolSize);

        when(projectService.findById(1L)).thenReturn(Optional.of(project));
        when(projectService.loadConfig(project)).thenReturn(pgConfig());
        when(projectService.findBySourceDbId(10L)).thenReturn(sameSource);
        when(projectService.findEnabled()).thenReturn(sameTarget);
        when(databaseConfigService.findById(10L)).thenReturn(Optional.of(source));
        when(databaseConfigService.findById(20L)).thenReturn(Optional.of(target));
        stubPageBasics();
    }

    private static DatabaseConfig pgSource() {
        DatabaseConfig source = new DatabaseConfig();
        source.setId(10L);
        source.setName("source-pg");
        source.setType(DatabaseType.POSTGRESQL);
        return source;
    }

    private void stubPageBasics() {
        when(databaseConfigService.findAll()).thenReturn(List.of());
        when(projectService.findTask(1L)).thenReturn(Optional.empty());
        when(projectService.findProgress(1L)).thenReturn(List.of());
        when(projectService.isScheduled(1L)).thenReturn(false);
        when(projectService.listSourceObjects(1L)).thenReturn(new ProjectService.SourceObjects());
        when(projectService.findUnindexedCursorTables(eq(1L), anyList())).thenReturn(Set.of());
    }

    private static Project pgProject(Long id, String name, boolean enabled) {
        Project project = new Project();
        project.setId(id);
        project.setName(name);
        project.setEnabled(enabled);
        project.setSourceDbId(10L);
        project.setTargetDbId(20L);
        project.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        return project;
    }

    private static SyncConfig pgConfig() {
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.PG_LOGICAL_CDC);
        return config;
    }

    private String render(String acceptLanguage) throws Exception {
        return mvc.perform(get("/projects/1")
                        .header("Accept-Language", acceptLanguage)
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
    }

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
}
