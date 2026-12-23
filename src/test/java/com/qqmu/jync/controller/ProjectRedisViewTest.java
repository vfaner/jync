package com.qqmu.jync.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Map;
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

import com.qqmu.jync.dto.RedisProjectionConfig;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.RedisTarget;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcOperationsService;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.projection.redis.RedisTargetService;
import com.qqmu.jync.service.projection.redis.RedisValueFormat;

/**
 * A Redis target's detail page is a cache-projection page, not a database page: no DDL
 * switches, no cron, no batch size, and the strategy list offers only log CDC. The inputs are
 * asserted by {@code name=} rather than by localized copy so the check does not depend on the
 * bundle the test happens to render.
 */
@WebMvcTest(ProjectController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class ProjectRedisViewTest {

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

    /** The Redis detail page for project 1, already staged by {@link #stagedCacheProject()}. */
    private String renderedDetailPage() throws Exception {
        stagedCacheProject();
        return mvc.perform(get("/projects/1").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
    }

    private void stagedCacheProject() {
        Project project = new Project();
        project.setId(1L);
        project.setName("cache-proj");
        project.setSourceDbId(2L);
        project.setTargetKind(SyncTargetKind.REDIS);
        project.setTargetRedisId(9L);
        project.setEnabled(false);
        when(projectService.findById(1L)).thenReturn(Optional.of(project));

        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        config.getTables().add("orders");
        RedisProjectionConfig projection = new RedisProjectionConfig();
        projection.setKeyPrefix("jync:1:");
        projection.setValueFormat(RedisValueFormat.HASH);
        projection.setFieldNamingStrategy(
                com.qqmu.jync.service.projection.redis.RedisFieldNamingStrategy.SNAKE_TO_CAMEL);
        projection.setFieldMappings(Map.of("orders", Map.of("user_name", "userName")));
        projection.setTtlSeconds(3600);
        config.setRedisProjection(projection);
        when(projectService.loadConfig(project)).thenReturn(config);

        DatabaseConfig source = new DatabaseConfig();
        source.setId(2L);
        source.setName("mysql-src");
        source.setType(DatabaseType.MYSQL);
        when(databaseConfigService.findById(2L)).thenReturn(Optional.of(source));

        RedisTarget target = new RedisTarget();
        target.setId(9L);
        target.setName("cache-1");
        target.setHost("redis-1.local");
        target.setPort(6379);
        when(redisTargetService.find(9L)).thenReturn(Optional.of(target));

        when(projectService.findTask(1L)).thenReturn(Optional.empty());
        SyncProgress progress = new SyncProgress();
        progress.setObjectType(ObjectType.TABLE);
        progress.setObjectName("orders");
        when(projectService.findProgress(1L)).thenReturn(List.of(progress));
        when(projectService.findFullLoadProgress(1L)).thenReturn(Map.of());
        when(projectService.isScheduled(1L)).thenReturn(false);
        ProjectService.SourceObjects objects = new ProjectService.SourceObjects();
        objects.getTables().add("orders");
        when(projectService.listSourceObjects(1L)).thenReturn(objects);
    }

    @Test
    void detailShowsRedisTargetInsteadOfJdbcSections() throws Exception {
        String page = renderedDetailPage();

        // The Redis projection card, with the saved contract.
        assertThat(page).contains("name=\"keyPrefix\"");
        assertThat(page).contains("value=\"jync:1:\"");
        assertThat(page).contains("name=\"valueFormat\"");
        assertThat(page).contains("name=\"fieldNamingStrategy\"");
        assertThat(page).contains("value=\"SNAKE_TO_CAMEL\"");
        assertThat(page).contains("name=\"fieldMappingsJson\"");
        assertThat(page).contains("userName");
        assertThat(page).contains("name=\"ttlSeconds\"");
        assertThat(page).contains("cache-1");
        assertThat(page).contains("redis-1.local:6379");
        // Low-frequency projection fields sit in a collapsible advanced group, and the
        // mapping modal can fetch source columns for the selected table.
        assertThat(page).contains("class=\"redis-advanced\"");
        assertThat(page).contains("class=\"redis-mapping-form\"");
        assertThat(page).contains("id=\"redisMappingTablePanel\"");
        assertThat(page).contains("id=\"redisMappingSourcePanel\"");
        assertThat(page).contains("data-columns-url=\"/api/projects/1/columns\"");

        // Only CDC strategies are offered; polling and full compare are not.
        assertThat(page).contains("value=\"BINLOG_CDC\"");
        assertThat(page).doesNotContain("value=\"POLLING\"");
        assertThat(page).doesNotContain("value=\"FULL_COMPARE\"");

        // Per-table JDBC progress is not recorded for a cache projection, so the card is
        // not rendered at all instead of showing every table as "not started".
        assertThat(page).doesNotContain("id=\"progress-card\"");
        assertThat(page).doesNotContain("id=\"full-load-card\"");

        // JDBC-only sections are gone, not merely disabled.
        assertThat(page).doesNotContain("name=\"syncStructure\"");
        assertThat(page).doesNotContain("name=\"syncIndexes\"");
        assertThat(page).doesNotContain("name=\"syncViews\"");
        assertThat(page).doesNotContain("name=\"cronExpression\"");
        assertThat(page).doesNotContain("name=\"pollIntervalMs\"");
        assertThat(page).doesNotContain("name=\"batchSize\"");
        assertThat(page).doesNotContain("name=\"disableTargetConstraints\"");

        // The table selection stays: it is what the projection mirrors.
        assertThat(page).contains("name=\"tables\"");

        // Actions that read a JDBC target have none to read here: the target preview would
        // ask for a targetDbId this project does not have, and the content audit compares
        // source rows against a relational target that does not exist.
        assertThat(page).doesNotContain("data-side=\"target\"");
        assertThat(page).doesNotContain("data-role=\"content-audit\"");
        // …and neither does the modal shell its button would open.
        assertThat(page).doesNotContain("id=\"content-audit-modal\"");
    }

    @Test
    void theKeyPrefixIsNotMarkedRequiredBecauseBlankMeansTheDefault() throws Exception {
        // The server fills a blank prefix with jync:<id>:; the red asterisk promised a
        // validation the form (and the backend) does not perform.
        String page = renderedDetailPage();

        int labelAt = page.indexOf("<label for=\"keyPrefix\"");
        assertThat(labelAt).as("keyPrefix label rendered").isPositive();
        String label = page.substring(labelAt, page.indexOf("</label>", labelAt));
        assertThat(label).doesNotContain("class=\"req\"");
    }

    /**
     * A cache page does not render the schedule or full-load performance cards, so those
     * fields are absent from its submission. Writing the absent-field defaults would reset
     * the batch size and worker count the projection's baseline load actually runs with —
     * values a converted project saved while it still had a database target.
     */
    @Test
    void savingACacheConfigLeavesFieldsItsPageNeverRenderedAlone() throws Exception {
        Project project = new Project();
        project.setId(1L);
        project.setName("cache-proj");
        project.setSourceDbId(2L);
        project.setTargetKind(SyncTargetKind.REDIS);
        project.setTargetRedisId(9L);
        project.setEnabled(false);
        when(projectService.findById(1L)).thenReturn(Optional.of(project));

        SyncConfig stored = new SyncConfig();
        stored.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        stored.setBatchSize(1500);
        stored.setFullLoadParallelism(3);
        stored.setAllowDrop(true);
        stored.setCronExpression("0 */5 * * * ?");
        when(projectService.loadConfig(project)).thenReturn(stored);

        mvc.perform(post("/projects/1/config").with(asAdmin()).with(csrf())
                        .param("tables", "orders")
                        .param("objectSelectionExplicit", "true")
                        .param("captureStrategy", "BINLOG_CDC"))
                .andExpect(status().is3xxRedirection());

        org.mockito.ArgumentCaptor<SyncConfig> captor =
                org.mockito.ArgumentCaptor.forClass(SyncConfig.class);
        verify(projectService).saveConfig(eq(1L), captor.capture(), eq("BINLOG_CDC"), any());
        SyncConfig saved = captor.getValue();
        assertThat(saved.getBatchSize()).isEqualTo(1500);
        assertThat(saved.getFullLoadParallelism()).isEqualTo(3);
        assertThat(saved.isAllowDrop()).isTrue();
        assertThat(saved.getCronExpression()).isEqualTo("0 */5 * * * ?");
    }

    @Test
    void aJdbcProjectStillRendersTheDatabaseSections() throws Exception {
        Project project = new Project();
        project.setId(1L);
        project.setName("db-proj");
        project.setSourceDbId(2L);
        project.setTargetDbId(3L);
        project.setTargetKind(SyncTargetKind.JDBC);
        project.setEnabled(false);
        when(projectService.findById(1L)).thenReturn(Optional.of(project));

        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.POLLING);
        when(projectService.loadConfig(project)).thenReturn(config);

        DatabaseConfig source = new DatabaseConfig();
        source.setId(2L);
        source.setName("mysql-src");
        source.setType(DatabaseType.MYSQL);
        when(databaseConfigService.findById(2L)).thenReturn(Optional.of(source));
        DatabaseConfig target = new DatabaseConfig();
        target.setId(3L);
        target.setName("pg-tgt");
        target.setType(DatabaseType.POSTGRESQL);
        when(databaseConfigService.findById(3L)).thenReturn(Optional.of(target));

        when(projectService.findTask(1L)).thenReturn(Optional.empty());
        when(projectService.findProgress(1L)).thenReturn(List.of());
        when(projectService.findFullLoadProgress(1L)).thenReturn(Map.of());
        when(projectService.isScheduled(1L)).thenReturn(false);
        when(projectService.listSourceObjects(1L)).thenReturn(new ProjectService.SourceObjects());

        String page = mvc.perform(get("/projects/1").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).doesNotContain("name=\"keyPrefix\"");
        assertThat(page).contains("value=\"POLLING\"");
        assertThat(page).contains("name=\"syncStructure\"");
    }
    @Test
    void savingRedisFieldMappingsPersistsStrategyAndMapping() throws Exception {
        Project project = new Project();
        project.setId(1L);
        project.setName("cache-proj");
        project.setSourceDbId(2L);
        project.setTargetKind(SyncTargetKind.REDIS);
        project.setTargetRedisId(9L);
        project.setEnabled(false);
        when(projectService.findById(1L)).thenReturn(Optional.of(project));

        SyncConfig stored = new SyncConfig();
        stored.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        stored.setRedisProjection(RedisProjectionConfig.defaultFor(1L));
        when(projectService.loadConfig(project)).thenReturn(stored);

        mvc.perform(post("/projects/1/config").with(asAdmin()).with(csrf())
                        .param("tables", "orders")
                        .param("objectSelectionExplicit", "true")
                        .param("captureStrategy", "BINLOG_CDC")
                        .param("fieldNamingStrategy", "SNAKE_TO_CAMEL")
                        .param("fieldMappingsJson",
                                "{\"orders\":{\"user_name\":\"userName\"}}"))
                .andExpect(status().is3xxRedirection());

        org.mockito.ArgumentCaptor<SyncConfig> captor =
                org.mockito.ArgumentCaptor.forClass(SyncConfig.class);
        verify(projectService).saveConfig(eq(1L), captor.capture(), eq("BINLOG_CDC"), any());
        RedisProjectionConfig saved = captor.getValue().getRedisProjection();
        assertThat(saved.getFieldNamingStrategy())
                .isEqualTo(com.qqmu.jync.service.projection.redis.RedisFieldNamingStrategy
                        .SNAKE_TO_CAMEL);
        assertThat(saved.getFieldMappings().get("orders"))
                .containsEntry("user_name", "userName");
    }

    @Test
    void aPartialSaveKeepsStoredRedisFieldMappings() throws Exception {
        Project project = new Project();
        project.setId(1L);
        project.setName("cache-proj");
        project.setSourceDbId(2L);
        project.setTargetKind(SyncTargetKind.REDIS);
        project.setTargetRedisId(9L);
        project.setEnabled(false);
        when(projectService.findById(1L)).thenReturn(Optional.of(project));

        SyncConfig stored = new SyncConfig();
        stored.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        RedisProjectionConfig projection = RedisProjectionConfig.defaultFor(1L);
        projection.setFieldNamingStrategy(
                com.qqmu.jync.service.projection.redis.RedisFieldNamingStrategy.SNAKE_TO_CAMEL);
        projection.setFieldMappings(Map.of("orders", Map.of("user_name", "userName")));
        stored.setRedisProjection(projection);
        when(projectService.loadConfig(project)).thenReturn(stored);

        mvc.perform(post("/projects/1/config").with(asAdmin()).with(csrf())
                        .param("tables", "orders")
                        .param("objectSelectionExplicit", "true")
                        .param("captureStrategy", "BINLOG_CDC"))
                .andExpect(status().is3xxRedirection());

        org.mockito.ArgumentCaptor<SyncConfig> captor =
                org.mockito.ArgumentCaptor.forClass(SyncConfig.class);
        verify(projectService).saveConfig(eq(1L), captor.capture(), eq("BINLOG_CDC"), any());
        RedisProjectionConfig saved = captor.getValue().getRedisProjection();
        assertThat(saved.getFieldNamingStrategy())
                .isEqualTo(com.qqmu.jync.service.projection.redis.RedisFieldNamingStrategy
                        .SNAKE_TO_CAMEL);
        assertThat(saved.getFieldMappings().get("orders"))
                .containsEntry("user_name", "userName");
    }

}
