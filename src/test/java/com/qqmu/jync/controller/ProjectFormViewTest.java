package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.context.annotation.Import;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.RedisTarget;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcOperationsService;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.projection.redis.RedisTargetService;

/**
 * The project form's source selector must only offer SOURCE connections and its target selector
 * only TARGET connections — that separation is the whole point of classifying connections.
 * A currently selected connection whose role no longer matches (legacy data after backfill) is
 * still appended so the form can render and re-save the existing value.
 */
@WebMvcTest(ProjectController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class ProjectFormViewTest {

    @Autowired private MockMvc mvc;
    @MockitoBean private ProjectService projectService;
    @MockitoBean private DatabaseConfigService databaseConfigService;
    @MockitoBean private CdcOperationsService cdcOperationsService;
    @MockitoBean private CdcConsumerManager cdcConsumerManager;
    @MockitoBean private CdcPositionStore cdcPositionStore;
    @MockitoBean private RedisTargetService redisTargetService;
    @MockitoBean private com.qqmu.jync.service.kafka.KafkaTargetService kafkaTargetService;

    private static org.springframework.test.web.servlet.request.RequestPostProcessor asAdmin() {
        AppUser user = new AppUser();
        user.setId(1L);
        user.setUsername("admin");
        user.setPasswordHash("x");
        user.setRole(UserRole.ADMIN);
        SyncUserDetails principal = new SyncUserDetails(user, false);
        return authentication(new UsernamePasswordAuthenticationToken(
                principal, null, principal.getAuthorities()));
    }

    private DatabaseConfig config(long id, String name, ConnectionRole role) {
        return config(id, name, role, DatabaseType.MYSQL);
    }

    private DatabaseConfig config(long id, String name, ConnectionRole role, DatabaseType type) {
        DatabaseConfig c = new DatabaseConfig();
        c.setId(id);
        c.setName(name);
        c.setType(type);
        c.setRole(role);
        return c;
    }

    private static String selectBlock(String html, String selectId) {
        Matcher m = Pattern.compile("(?s)<select[^>]*id=\"" + selectId + "\".*?</select>").matcher(html);
        assertThat(m.find()).as("select#%s must be rendered", selectId).isTrue();
        return m.group();
    }

    @Test
    void aNewProjectOffersKafkaAsASourceKind() throws Exception {
        String page = mvc.perform(get("/projects/new").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("name=\"sourceKind\" value=\"KAFKA\"",
                "name=\"sourceKind\" value=\"ROCKETMQ\"");
        assertThat(selectBlock(page, "sourceKafkaId")).isNotNull();
        assertThat(page).doesNotContain("??project.");
    }

    @Test
    void aKafkaSourceProjectRendersItsOwnPage() throws Exception {
        Project project = new Project();
        project.setId(1L);
        project.setName("kafka source");
        project.setSourceKind(com.qqmu.jync.model.SyncSourceKind.KAFKA);
        project.setSourceKafkaId(5L);
        project.setTargetKind(SyncTargetKind.JDBC);
        project.setTargetDbId(2L);
        com.qqmu.jync.model.KafkaTarget source = new com.qqmu.jync.model.KafkaTarget();
        source.setId(5L);
        source.setName("events");
        source.setBootstrapServers("localhost:9092");
        com.qqmu.jync.dto.SyncConfig config = new com.qqmu.jync.dto.SyncConfig();
        config.setKafkaSourceTopic("jync-changes");
        config.setKafkaSourceConsumerGroup("orders-group");
        when(projectService.findById(1L)).thenReturn(Optional.of(project));
        when(projectService.loadConfig(project)).thenReturn(config);
        when(projectService.findTask(1L)).thenReturn(Optional.empty());
        when(projectService.isRunning(project)).thenReturn(false);
        when(kafkaTargetService.find(5L)).thenReturn(Optional.of(source));
        when(databaseConfigService.findById(2L)).thenReturn(Optional.of(
                config(2L, "dst", ConnectionRole.TARGET)));

        String page = mvc.perform(get("/projects/1").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("jync-changes").contains("orders-group")
                .contains("events").doesNotContain("??project.", "??common.");
    }

    @Test
    void selectorsAreFilteredByRole() throws Exception {
        when(databaseConfigService.findByRole(ConnectionRole.SOURCE))
                .thenReturn(List.of(config(1L, "src-only", ConnectionRole.SOURCE)));
        when(databaseConfigService.findByRole(ConnectionRole.TARGET))
                .thenReturn(List.of(config(2L, "tgt-only", ConnectionRole.TARGET)));

        String page = mvc.perform(get("/projects/new").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        String sourceSelect = selectBlock(page, "sourceDbId");
        assertThat(sourceSelect).contains("src-only").doesNotContain("tgt-only");
        String targetSelect = selectBlock(page, "targetDbId");
        assertThat(targetSelect).contains("tgt-only").doesNotContain("src-only");
        assertThat(page).doesNotContain("??project.", "??db.");
    }

    @Test
    void sourceSelectorOffersPollingEnginesButTargetSelectorDoesNot() throws Exception {
        when(databaseConfigService.findByRole(ConnectionRole.SOURCE)).thenReturn(List.of(
                config(1L, "ch-src", ConnectionRole.SOURCE, DatabaseType.CLICKHOUSE),
                config(2L, "h2-src", ConnectionRole.SOURCE, DatabaseType.H2)));
        when(databaseConfigService.findByRole(ConnectionRole.TARGET)).thenReturn(List.of(
                config(3L, "mysql-tgt", ConnectionRole.TARGET),
                config(4L, "ch-tgt", ConnectionRole.TARGET, DatabaseType.CLICKHOUSE)));

        String page = mvc.perform(get("/projects/new").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        // 分析型引擎有只读方言，可以当源；H2 没有家族，仍然不出现。
        assertThat(selectBlock(page, "sourceDbId"))
                .contains("ch-src").doesNotContain("h2-src");
        // 同一个引擎不能当目标。
        assertThat(selectBlock(page, "targetDbId"))
                .contains("mysql-tgt").doesNotContain("ch-tgt");
    }

    @Test
    void theFormExplainsThatAnalyticEnginesAreSourceOnly() throws Exception {
        when(databaseConfigService.findByRole(ConnectionRole.SOURCE))
                .thenReturn(List.of(config(1L, "ch-src", ConnectionRole.SOURCE,
                        DatabaseType.CLICKHOUSE)));
        when(databaseConfigService.findByRole(ConnectionRole.TARGET))
                .thenReturn(List.of(config(2L, "mysql-tgt", ConnectionRole.TARGET)));

        String page = mvc.perform(get("/projects/new").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        // The hint names the engines in both bundles, so asserting on the element and one
        // product name works whichever locale the test JVM resolves.
        assertThat(page).contains("id=\"source-only-hint\"").contains("ClickHouse");
        assertThat(page).doesNotContain("??project.");
    }

    @Test
    void editFormKeepsSelectedConnectionEvenWhenItsRoleNoLongerMatches() throws Exception {
        Project project = new Project();
        project.setId(5L);
        project.setName("legacy-project");
        project.setSourceDbId(99L);
        project.setTargetDbId(2L);
        when(projectService.findById(5L)).thenReturn(Optional.of(project));
        // 99 is classified TARGET now, so it is absent from the role-filtered source list...
        when(databaseConfigService.findByRole(ConnectionRole.SOURCE)).thenReturn(List.of());
        when(databaseConfigService.findByRole(ConnectionRole.TARGET))
                .thenReturn(List.of(config(2L, "tgt-only", ConnectionRole.TARGET),
                        config(99L, "misfiled", ConnectionRole.TARGET)));
        // ...but must still be appended so the selector shows the real current value.
        when(databaseConfigService.findById(99L))
                .thenReturn(Optional.of(config(99L, "misfiled", ConnectionRole.TARGET)));

        String page = mvc.perform(get("/projects/5/edit").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        String sourceSelect = selectBlock(page, "sourceDbId");
        assertThat(sourceSelect).contains("misfiled");
        assertThat(sourceSelect).containsPattern("value=\"99\"[^>]*selected");
    }

    @Test
    void aRunningProjectShowsTheEndpointLockHint() throws Exception {
        Project project = new Project();
        project.setId(8L);
        project.setName("orders");
        project.setSourceDbId(1L);
        project.setTargetDbId(2L);
        when(projectService.findById(8L)).thenReturn(Optional.of(project));
        when(projectService.isRunning(project)).thenReturn(true);
        when(databaseConfigService.findByRole(ConnectionRole.SOURCE))
                .thenReturn(List.of(config(1L, "src", ConnectionRole.SOURCE)));
        when(databaseConfigService.findByRole(ConnectionRole.TARGET))
                .thenReturn(List.of(config(2L, "tgt", ConnectionRole.TARGET)));

        String page = mvc.perform(get("/projects/8/edit").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        // The backend refuses the change anyway; the hint keeps the user from filling in
        // a whole edit (and losing a real save) before the error appears.
        assertThat(page).contains("id=\"endpoint-lock-hint\"");
    }

    @Test
    void aRunningProjectDisablesTheEndpointControlsAndMirrorsTheirValues() throws Exception {
        Project project = new Project();
        project.setId(8L);
        project.setName("orders");
        project.setSourceDbId(1L);
        project.setTargetDbId(2L);
        when(projectService.findById(8L)).thenReturn(Optional.of(project));
        when(projectService.isRunning(project)).thenReturn(true);
        when(databaseConfigService.findByRole(ConnectionRole.SOURCE))
                .thenReturn(List.of(config(1L, "src", ConnectionRole.SOURCE)));
        when(databaseConfigService.findByRole(ConnectionRole.TARGET))
                .thenReturn(List.of(config(2L, "tgt", ConnectionRole.TARGET)));

        String page = mvc.perform(get("/projects/8/edit").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        // A disabled control posts nothing; without the hidden mirrors the save would look
        // like an endpoint wipe (null ids) and be refused as a "change while running".
        assertThat(selectBlock(page, "sourceDbId")).contains("disabled");
        assertThat(selectBlock(page, "targetDbId")).contains("disabled");
        assertThat(page).containsPattern(
                "(?s)<input[^>]*type=\"hidden\"[^>]*name=\"sourceDbId\"[^>]*value=\"1\"");
        assertThat(page).containsPattern(
                "(?s)<input[^>]*type=\"hidden\"[^>]*name=\"targetDbId\"[^>]*value=\"2\"");
        assertThat(page).containsPattern(
                "(?s)<input[^>]*name=\"targetKind\"[^>]*value=\"JDBC\"[^>]*disabled");
        assertThat(page).containsPattern(
                "(?s)<input[^>]*type=\"hidden\"[^>]*name=\"targetKind\"[^>]*value=\"JDBC\"");
    }

    @Test
    void aStoppedProjectLeavesTheEndpointControlsEditable() throws Exception {
        Project project = new Project();
        project.setId(8L);
        project.setName("orders");
        project.setSourceDbId(1L);
        project.setTargetDbId(2L);
        when(projectService.findById(8L)).thenReturn(Optional.of(project));
        when(projectService.isRunning(project)).thenReturn(false);
        when(databaseConfigService.findByRole(ConnectionRole.SOURCE))
                .thenReturn(List.of(config(1L, "src", ConnectionRole.SOURCE)));
        when(databaseConfigService.findByRole(ConnectionRole.TARGET))
                .thenReturn(List.of(config(2L, "tgt", ConnectionRole.TARGET)));

        String page = mvc.perform(get("/projects/8/edit").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(selectBlock(page, "sourceDbId")).doesNotContain("disabled");
        assertThat(selectBlock(page, "targetDbId")).doesNotContain("disabled");
        assertThat(page).doesNotContainPattern(
                "<input[^>]*type=\"hidden\"[^>]*name=\"sourceDbId\"");
    }

    @Test
    void aStoppedProjectShowsNoEndpointLockHint() throws Exception {
        Project project = new Project();
        project.setId(8L);
        project.setName("orders");
        project.setSourceDbId(1L);
        project.setTargetDbId(2L);
        when(projectService.findById(8L)).thenReturn(Optional.of(project));
        when(projectService.isRunning(project)).thenReturn(false);
        when(databaseConfigService.findByRole(ConnectionRole.SOURCE))
                .thenReturn(List.of(config(1L, "src", ConnectionRole.SOURCE)));
        when(databaseConfigService.findByRole(ConnectionRole.TARGET))
                .thenReturn(List.of(config(2L, "tgt", ConnectionRole.TARGET)));

        String page = mvc.perform(get("/projects/8/edit").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).doesNotContain("endpoint-lock-hint");
    }

    @Test
    void aNewProjectOffersRedisAsATargetKindButDefaultsToADatabase() throws Exception {
        when(databaseConfigService.findByRole(ConnectionRole.SOURCE))
                .thenReturn(List.of(config(1L, "src", ConnectionRole.SOURCE)));
        when(databaseConfigService.findByRole(ConnectionRole.TARGET)).thenReturn(List.of());
        when(redisTargetService.findAll()).thenReturn(List.of(redisTarget(5L, "cache-1")));

        String page = mvc.perform(get("/projects/new").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("name=\"targetKind\"");
        assertThat(page).contains("value=\"JDBC\"");
        assertThat(page).contains("value=\"REDIS\"");
        // Both target fields are rendered; the script swaps which one is active/required.
        assertThat(selectBlock(page, "targetDbId")).contains("required");
        assertThat(selectBlock(page, "targetRedisId")).contains("cache-1");
        assertThat(selectBlock(page, "targetRedisId")).doesNotContain("required");
        assertThat(page).doesNotContain("??project.", "??redis.");
    }

    @Test
    void editingARedisProjectPreselectsItsTarget() throws Exception {
        Project project = new Project();
        project.setId(6L);
        project.setName("cache-proj");
        project.setSourceDbId(1L);
        project.setTargetKind(SyncTargetKind.REDIS);
        project.setTargetRedisId(5L);
        when(projectService.findById(6L)).thenReturn(Optional.of(project));
        when(projectService.isRunning(project)).thenReturn(false);
        when(databaseConfigService.findByRole(ConnectionRole.SOURCE))
                .thenReturn(List.of(config(1L, "src", ConnectionRole.SOURCE)));
        when(databaseConfigService.findByRole(ConnectionRole.TARGET)).thenReturn(List.of());
        when(redisTargetService.findAll()).thenReturn(List.of(redisTarget(5L, "cache-1")));

        String page = mvc.perform(get("/projects/6/edit").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).containsPattern("value=\"REDIS\"[^>]*checked");
        String redisSelect = selectBlock(page, "targetRedisId");
        assertThat(redisSelect).containsPattern("value=\"5\"[^>]*selected");
        assertThat(redisSelect).contains("required");
        assertThat(selectBlock(page, "targetDbId")).doesNotContain(" required");
    }

    @Test
    void theTargetPickerListsPrimaryAndFanoutTargetsInOneTagEditor() throws Exception {
        Project project = new Project();
        project.setId(7L);
        project.setName("fan-proj");
        project.setSourceDbId(1L);
        project.setTargetDbId(2L);
        project.setTargetKind(SyncTargetKind.JDBC);
        when(projectService.findById(7L)).thenReturn(Optional.of(project));
        when(projectService.isRunning(project)).thenReturn(false);
        com.qqmu.jync.dto.SyncConfig config = new com.qqmu.jync.dto.SyncConfig();
        config.setFanoutTargetDbIds(List.of(3L));
        when(projectService.loadConfig(project)).thenReturn(config);
        when(databaseConfigService.findByRole(ConnectionRole.SOURCE))
                .thenReturn(List.of(config(1L, "src", ConnectionRole.SOURCE)));
        when(databaseConfigService.findByRole(ConnectionRole.TARGET)).thenReturn(List.of(
                config(2L, "tgt-a", ConnectionRole.TARGET),
                config(3L, "tgt-b", ConnectionRole.TARGET)));

        String page = mvc.perform(get("/projects/7/edit").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        // One picker carries the primary and every extra target; no second "extra targets"
        // control may appear next to it.
        assertThat(page).contains("data-role=\"target-picker\"");
        assertThat(page).contains("data-id=\"2\"", "data-id=\"3\"");
        assertThat(page).contains("name=\"fanoutTargetIds\"");
        // The relay picker lives in the form now (revealed by the script when a second
        // target chip exists); the detail page is read-only.
        assertThat(page).contains("id=\"fanout-target-field\"",
                "name=\"fanoutTransport\"", "name=\"fanoutRedisTargetId\"",
                "data-required-message=");
        // Two separate cards side by side; the save action lives in the page header and
        // joins the form by id (the header is outside the form element).
        assertThat(page).contains("class=\"project-cards\"", "id=\"project-form\"",
                "form=\"project-form\"");
        // Header actions mirror the detail page: small save first, then a back button
        // that returns to wherever the form was opened from.
        assertThat(page).contains("data-role=\"project-form-back\"",
                "data-fallback=");
        assertThat(page).contains("value=\"SPOOL\"", "value=\"REDIS\"");
        // The box itself is the dropdown: the menu is rendered empty and filled by the script,
        // and no separate 「+ 添加目标」 select sits next to the chips any more.
        assertThat(page).contains("data-role=\"target-menu\"");
        assertThat(page).doesNotContain("data-role=\"target-add\"");
        assertThat(page).contains("data-label-empty=");
    }

    @Test
    void tooManyExtraTargetsAreRefusedBeforeAnythingIsSaved() throws Exception {
        String[] extras = new String[20];
        for (int i = 0; i < extras.length; i++) {
            extras[i] = String.valueOf(3 + i);
        }
        org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder request =
                post("/projects/save").with(asAdmin()).with(csrf())
                        .param("name", "fan")
                        .param("sourceDbId", "1")
                        .param("targetKind", "JDBC")
                        .param("targetDbId", "2")
                        .param("fanoutTargetIds", extras);

        mvc.perform(request).andExpect(status().is3xxRedirection());

        verify(projectService, never()).saveWithFanout(any(), any(), any(), any(), any(), any());
    }

    @Test
    void aSourceWithoutALogEngineIsRefusedBeforeAnythingIsSaved() throws Exception {
        when(databaseConfigService.findById(1L)).thenReturn(Optional.of(
                config(1L, "mongo", ConnectionRole.SOURCE, DatabaseType.MONGODB)));
        when(databaseConfigService.findById(3L)).thenReturn(Optional.of(
                config(3L, "tgt", ConnectionRole.TARGET)));

        mvc.perform(post("/projects/save").with(asAdmin()).with(csrf())
                        .param("name", "fan")
                        .param("sourceDbId", "1")
                        .param("targetKind", "JDBC")
                        .param("targetDbId", "2")
                        .param("fanoutTargetIds", "3"))
                .andExpect(status().is3xxRedirection());

        verify(projectService, never()).saveWithFanout(any(), any(), any(), any(), any(), any());
    }

    @Test
    void redisStreamWithoutAConfiguredRelayIsRefusedBeforeAnythingIsSaved()
            throws Exception {
        when(databaseConfigService.findById(1L)).thenReturn(Optional.of(
                config(1L, "src", ConnectionRole.SOURCE)));
        when(databaseConfigService.findById(3L)).thenReturn(Optional.of(
                config(3L, "tgt", ConnectionRole.TARGET)));

        mvc.perform(post("/projects/save").with(asAdmin()).with(csrf())
                        .param("name", "fan")
                        .param("sourceDbId", "1")
                        .param("targetKind", "JDBC")
                        .param("targetDbId", "2")
                        .param("fanoutTargetIds", "3")
                        .param("fanoutTransport", "REDIS"))
                .andExpect(status().is3xxRedirection());

        verify(projectService, never()).saveWithFanout(any(), any(), any(), any(), any(), any());
    }

    private static RedisTarget redisTarget(long id, String name) {
        RedisTarget target = new RedisTarget();
        target.setId(id);
        target.setName(name);
        target.setHost("redis.local");
        target.setPort(6379);
        return target;
    }
    @Test
    void aKafkaSourceProjectTargetingRedisRendersAndSavesTheProjection() throws Exception {
        Project project = new Project();
        project.setId(1L);
        project.setName("kafka-to-cache");
        project.setSourceKind(com.qqmu.jync.model.SyncSourceKind.KAFKA);
        project.setSourceKafkaId(5L);
        project.setTargetKind(SyncTargetKind.REDIS);
        project.setTargetRedisId(9L);
        com.qqmu.jync.model.KafkaTarget source = new com.qqmu.jync.model.KafkaTarget();
        source.setId(5L);
        source.setName("events");
        source.setBootstrapServers("localhost:9092");
        RedisTarget redisTarget = new RedisTarget();
        redisTarget.setId(9L);
        redisTarget.setName("cache-1");
        redisTarget.setHost("redis-1.local");
        redisTarget.setPort(6379);
        com.qqmu.jync.dto.SyncConfig config = new com.qqmu.jync.dto.SyncConfig();
        config.setKafkaSourceTopic("jync-changes");
        config.setKafkaSourceConsumerGroup("orders-group");
        com.qqmu.jync.dto.RedisProjectionConfig projection =
                com.qqmu.jync.dto.RedisProjectionConfig.defaultFor(1L);
        projection.setKeyPrefix("myapp:");
        projection.setFieldNamingStrategy(
                com.qqmu.jync.service.projection.redis.RedisFieldNamingStrategy.SNAKE_TO_CAMEL);
        config.setRedisProjection(projection);
        when(projectService.findById(1L)).thenReturn(Optional.of(project));
        when(projectService.loadConfig(project)).thenReturn(config);
        when(projectService.findTask(1L)).thenReturn(Optional.empty());
        when(projectService.isRunning(project)).thenReturn(false);
        when(kafkaTargetService.find(5L)).thenReturn(Optional.of(source));
        when(redisTargetService.find(9L)).thenReturn(Optional.of(redisTarget));

        String page = mvc.perform(get("/projects/1").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("name=\"keyPrefix\"")
                .contains("name=\"valueFormat\"")
                .contains("name=\"fieldNamingStrategy\"")
                .contains("name=\"fieldMappingsJson\"")
                .contains("value=\"SNAKE_TO_CAMEL\"")
                .contains("data-mq-source=\"true\"")
                .contains("cache-1")
                .doesNotContain("??project.", "??redis.");

        mvc.perform(post("/projects/1/config").with(asAdmin()).with(csrf())
                        .param("kafkaSourceTopic", "jync-changes")
                        .param("kafkaSourceConsumerGroup", "orders-group")
                        .param("kafkaSourceOffsetReset", "LATEST")
                        .param("keyPrefix", "myapp")
                        .param("valueFormat", "HASH")
                        .param("fieldNamingStrategy", "SNAKE_TO_CAMEL")
                        .param("fieldMappingsJson",
                                "{\"orders\":{\"user_name\":\"userName\"}}"))
                .andExpect(status().is3xxRedirection());

        org.mockito.ArgumentCaptor<com.qqmu.jync.dto.SyncConfig> captor =
                org.mockito.ArgumentCaptor.forClass(com.qqmu.jync.dto.SyncConfig.class);
        verify(projectService).saveConfig(org.mockito.ArgumentMatchers.eq(1L), captor.capture(),
                org.mockito.ArgumentMatchers.<String>isNull(), any());
        com.qqmu.jync.dto.RedisProjectionConfig saved = captor.getValue().getRedisProjection();
        assertThat(captor.getValue().getKafkaSourceTopic()).isEqualTo("jync-changes");
        assertThat(saved.getKeyPrefix()).isEqualTo("myapp");
        assertThat(saved.getValueFormat())
                .isEqualTo(com.qqmu.jync.service.projection.redis.RedisValueFormat.HASH);
        assertThat(saved.getFieldNamingStrategy())
                .isEqualTo(com.qqmu.jync.service.projection.redis.RedisFieldNamingStrategy
                        .SNAKE_TO_CAMEL);
        assertThat(saved.getFieldMappings().get("orders"))
                .containsEntry("user_name", "userName");
    }

    @Test
    void aKafkaSourceRedisPageRendersDefaultsWhenProjectionIsMissing() throws Exception {
        Project project = new Project();
        project.setId(1L);
        project.setName("kafka-to-cache");
        project.setSourceKind(com.qqmu.jync.model.SyncSourceKind.KAFKA);
        project.setSourceKafkaId(5L);
        project.setTargetKind(SyncTargetKind.REDIS);
        project.setTargetRedisId(9L);
        com.qqmu.jync.model.KafkaTarget source = new com.qqmu.jync.model.KafkaTarget();
        source.setId(5L);
        source.setName("events");
        com.qqmu.jync.dto.SyncConfig config = new com.qqmu.jync.dto.SyncConfig();
        config.setKafkaSourceTopic("jync-changes");
        when(projectService.findById(1L)).thenReturn(Optional.of(project));
        when(projectService.loadConfig(project)).thenReturn(config);
        when(projectService.findTask(1L)).thenReturn(Optional.empty());
        when(projectService.isRunning(project)).thenReturn(false);
        when(kafkaTargetService.find(5L)).thenReturn(Optional.of(source));
        when(redisTargetService.find(9L)).thenReturn(Optional.empty());

        String page = mvc.perform(get("/projects/1").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("name=\"keyPrefix\"")
                .contains("name=\"fieldNamingStrategy\"")
                .doesNotContain("??project.", "??redis.");
    }

}
