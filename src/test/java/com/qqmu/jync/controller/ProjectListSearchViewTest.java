package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Map;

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
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcOperationsService;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.projection.redis.RedisTargetService;

/** The real-time task list gained the same name search the ETL and connection pages have. */
@WebMvcTest(ProjectController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class ProjectListSearchViewTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private ProjectService projectService;

    @MockitoBean
    private DatabaseConfigService databaseConfigService;

    @MockitoBean
    private CdcOperationsService cdcOperationsService;

    @MockitoBean
    private CdcConsumerManager cdcConsumerManager;

    @MockitoBean
    private CdcPositionStore cdcPositionStore;

    @MockitoBean
    private RedisTargetService redisTargetService;

    @Test
    void theQueryFiltersTheListAndStaysInTheBox() throws Exception {
        Project match = new Project();
        match.setId(4L);
        match.setName("orders-sync");
        when(projectService.count("ord")).thenReturn(1L);
        when(projectService.findPage(anyInt(), anyInt(), eq("ord")))
                .thenReturn(List.of(match));
        when(projectService.findTasks(any())).thenReturn(Map.of());
        when(projectService.loadConfig(any())).thenReturn(new SyncConfig());

        String html = mvc.perform(get("/projects").param("q", "ord").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(html).contains("orders-sync").contains("value=\"ord\"");
        verify(projectService, never()).findPage(anyInt(), anyInt());
    }

    @Test
    void aBlankQueryKeepsTheUnfilteredList() throws Exception {
        when(projectService.count()).thenReturn(0L);
        when(projectService.findPage(anyInt(), anyInt())).thenReturn(List.of());

        String html = mvc.perform(get("/projects").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(html).contains("name=\"q\"");
        verify(projectService, never()).findPage(anyInt(), anyInt(), any());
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
