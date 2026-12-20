package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Locale;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcOperationsService;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.projection.redis.RedisTargetService;

@WebMvcTest(ProjectController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = {
        "app.github-url=https://example.com/repo",
        "spring.datasource.url=jdbc:mysql://localhost:3306/jync?useSSL=false"
})
@WithMockUser(roles = "ADMIN")
class ProjectControllerMetadataCoLocationTest {

    @Autowired private MockMvc mvc;
    @MockitoBean private ProjectService projectService;
    @MockitoBean private DatabaseConfigService databaseConfigService;
    @MockitoBean private CdcOperationsService cdcOperationsService;
    @MockitoBean private CdcConsumerManager cdcConsumerManager;
    @MockitoBean private CdcPositionStore cdcPositionStore;
    @MockitoBean private RedisTargetService redisTargetService;

    @Test
    void showsAnAdvisoryAndCapsFullLoadParallelismWhenTheTargetSharesTheMetadataInstance()
            throws Exception {
        stubProject(List.of());

        String page = mvc.perform(get("/projects/1").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(textOf(page, "metadata-shared-warning"))
                .contains("target-conn")
                .doesNotContain("source-conn")
                .contains("capped at 2");
        // Pool of 5 would seat 4 workers; sharing the metadata instance lowers that to 2.
        assertThat(textOf(page, "fullLoadParallelismCap")).contains("5").contains("2");
    }

    @Test
    void hidesTheAdvisoryAfterTheInitialLoadCompletedButKeepsTheParallelismCap()
            throws Exception {
        SyncProgress done = new SyncProgress();
        done.setObjectName("orders");
        done.setInitialLoadDone(true);
        stubProject(List.of(done));

        String page = mvc.perform(get("/projects/1").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).doesNotContain("id=\"metadata-shared-warning\"");
        // A later manual reload still respects the shared-instance cap.
        assertThat(textOf(page, "fullLoadParallelismCap")).contains("2");
    }

    private void stubProject(List<SyncProgress> progress) {
        Project project = new Project();
        project.setId(1L);
        project.setName("proj");
        project.setEnabled(false);
        project.setSourceDbId(5L);
        project.setTargetDbId(6L);
        when(projectService.findById(1L)).thenReturn(Optional.of(project));
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.POLLING);
        when(projectService.loadConfig(project)).thenReturn(config);

        DatabaseConfig source = new DatabaseConfig();
        source.setId(5L);
        source.setName("source-conn");
        source.setType(DatabaseType.MYSQL);
        source.setHost("10.0.0.5");
        source.setPort(3306);
        when(databaseConfigService.findById(5L)).thenReturn(Optional.of(source));
        DatabaseConfig target = new DatabaseConfig();
        target.setId(6L);
        target.setName("target-conn");
        target.setType(DatabaseType.MYSQL);
        target.setHost("127.0.0.1");
        target.setPort(3306);
        when(databaseConfigService.findById(6L)).thenReturn(Optional.of(target));
        when(databaseConfigService.findAll()).thenReturn(List.of());
        when(projectService.findTask(1L)).thenReturn(Optional.empty());
        when(projectService.findProgress(1L)).thenReturn(progress);
        when(projectService.isScheduled(1L)).thenReturn(false);
        when(projectService.listSourceObjects(1L)).thenReturn(new ProjectService.SourceObjects());
    }

    private static String textOf(String page, String id) {
        int at = page.indexOf("id=\"" + id + "\"");
        assertThat(at).as("element " + id).isPositive();
        int open = page.indexOf('>', at) + 1;
        return page.substring(open, page.indexOf('<', open));
    }
}
