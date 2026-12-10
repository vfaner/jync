package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.data.domain.PageImpl;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import java.util.List;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.settings.ConnectionDetailsPolicy;

/**
 * 安全加固的连接列表：脱敏档只渲染部分地址，reveal 表单出现；完整档保持原样。
 * 这里同时锁住模板里的 {@code T(com.qqmu.jync.util.ConnectionMask)} 调用真的能求值。
 */
@WebMvcTest(DatabaseConfigController.class)
@org.springframework.context.annotation.Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class DatabaseConfigsMaskViewTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private DatabaseConfigService service;
    @MockitoBean
    private ConnectionDetailsPolicy connectionDetails;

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

    @BeforeEach
    void oneConnection() {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(7L);
        config.setName("prod-mysql");
        config.setHost("10.20.30.40");
        config.setPort(3306);
        config.setUsername("jync_user");
        config.setDatabaseName("orders");
        config.setType(DatabaseType.MYSQL);
        config.setRole(ConnectionRole.SOURCE);
        config.setOwnerUsername("admin");
        when(service.findPageByRole(any(), any(), anyInt(), anyInt()))
                .thenReturn(new PageImpl<>(List.of(config)));
        when(service.countByRole(any())).thenReturn(0L);
    }

    @Test
    void maskedLevelRendersThePartialAddressAndTheRevealForm() throws Exception {
        when(connectionDetails.maskedFor(any())).thenReturn(true);
        when(connectionDetails.strictFor(any())).thenReturn(false);

        String page = mvc.perform(get("/databases").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("10.20.*.*:****")
                .contains("jy***")
                .contains("/databases/7/reveal")
                .doesNotContain("10.20.30.40:3306");
    }

    @Test
    void strictLevelOffersNoRevealOnTheListAtAll() throws Exception {
        when(connectionDetails.maskedFor(any())).thenReturn(true);
        when(connectionDetails.strictFor(any())).thenReturn(true);

        String page = mvc.perform(get("/databases").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("10.20.*.*:****")
                .doesNotContain("/databases/7/reveal")
                .doesNotContain("name=\"password\"");
    }

    @Test
    void fullLevelKeepsTheRealAddressAndHidesTheRevealForm() throws Exception {
        when(connectionDetails.maskedFor(any())).thenReturn(false);
        when(connectionDetails.strictFor(any())).thenReturn(false);

        String page = mvc.perform(get("/databases").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("10.20.30.40:3306")
                .contains("jync_user")
                .doesNotContain("/databases/7/reveal");
    }

    /** 揭示端点不落库、不回显页面：一次 POST 后回到列表，值只在 flash 里出现一次。 */
    @Test
    void theRevealPostRedirectsWithTheAddressInFlash() throws Exception {
        when(connectionDetails.maskedFor(any())).thenReturn(true);
        when(connectionDetails.strictFor(any())).thenReturn(false);
        DatabaseConfig config = new DatabaseConfig();
        config.setId(7L);
        config.setName("prod-mysql");
        config.setHost("10.20.30.40");
        config.setPort(3306);
        config.setRole(ConnectionRole.SOURCE);
        config.setOwnerUsername("admin");
        when(service.findById(7L)).thenReturn(java.util.Optional.of(config));

        mvc.perform(post("/databases/7/reveal").with(as(UserRole.ADMIN)).with(csrf()))
                .andExpect(status().is3xxRedirection())
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers
                        .flash().attribute("message",
                                org.hamcrest.Matchers.containsString("10.20.30.40:3306")));
    }
}
