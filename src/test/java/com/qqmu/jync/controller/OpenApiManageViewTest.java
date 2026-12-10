package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.auth.SyncUserDetails;

/** The three management pages render for admins with no unresolved keys. */
@SpringBootTest
@AutoConfigureMockMvc
@TestPropertySource(properties = {
        "app.github-url=https://example.com/repo",
        "sync.ai.enabled=false",
        "spring.datasource.url=jdbc:h2:mem:openapiview;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.quartz.job-store-type=memory",
        "app.tls.enabled=false",
        "app.tls.directory=target/openapiview-tls"
})
class OpenApiManageViewTest {

    @Autowired
    private MockMvc mvc;

    @Test
    void theTokenPageRendersTheCreateFormAndScopeOptions() throws Exception {
        String html = page("/system/open-api/tokens");

        assertThat(html).contains("name=\"scopes\"")
                .contains("value=\"run\"")
                .contains("Trigger runs")
                .doesNotContain("??openapi.");
    }

    @Test
    void theWebhookPageListsTheSubscribableEvents() throws Exception {
        String html = page("/system/open-api/webhooks");

        assertThat(html).contains("project.run.finished")
                .contains("workflow.run.finished")
                .contains("ETL task run finished")
                .doesNotContain("??openapi.");
    }

    @Test
    void theDocsPageRendersEveryCatalogEndpointAndTheJsonMatches() throws Exception {
        String html = page("/system/open-api/docs");
        String json = mvc.perform(get("/system/open-api/openapi.json").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(html).contains("/open-api/v1/projects")
                .contains("/open-api/v1/workflows/runs/{runId}")
                .contains("title=\"read\"")
                .doesNotContain("??openapi.");
        assertThat(json).contains("\"/open-api/v1/projects\"")
                .contains("bearerAuth");
        // The debug modal prompts parameters from the spec, so the spec must carry them.
        assertThat(json).contains("\"parameters\"")
                .contains("\"in\":\"path\"")
                .contains("\"in\":\"query\"")
                .contains("\"requestBody\"");
        // GET and POST share one path object; a duplicate key would make JSON parsers keep
        // only the POST operation and drop the read endpoints.
        assertThat(json.split("\"/open-api/v1/projects\":", -1).length - 1).isEqualTo(1);
    }

    /**
     * The table headers are localized (they shipped hardcoded English), and every endpoint
     * row links into the debug console carrying method and path so the console opens on
     * exactly that endpoint.
     */
    @Test
    void theDocsPageOffersALocalizedDebugLinkPerEndpoint() throws Exception {
        String html = mvc.perform(get("/system/open-api/docs").with(asAdmin())
                        .header("Accept-Language", "zh-CN"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(html).contains(">方法</th>", ">路径</th>")
                // The console lives in the second tab of this very page, not a menu entry.
                .contains("data-openapi-tab=\"docs\"", "data-openapi-tab=\"debug\"")
                .contains("data-goto-debug")
                .doesNotContain("openapi-debug-modal");
    }

    /**
     * The debug console is its own page: endpoint list, token field, the generated spec
     * inlined for parameter hints, and the localized body contract on creation endpoints.
     */
    @Test
    void theDebugConsoleCarriesTheEndpointListAndTheSpec() throws Exception {
        String html = mvc.perform(get("/system/open-api/docs").with(asAdmin())
                        .header("Accept-Language", "zh-CN"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(html).contains("id=\"dbg-token\"")
                .contains("data-debug-path=\"/open-api/v1/workflows\"")
                .contains("data-debug-bodyhint=\"请求体骨架与画布保存体同构")
                // 头部方法徽章、只读 Content-Type、请求体高亮层都由 JS 在选中接口后填充。
                .contains("id=\"dbg-method-badge\"")
                .contains("id=\"dbg-content-type\" readonly")
                // 未选接口前整块隐藏；选中带请求体的接口后由 JS 显示。
                .contains("id=\"dbg-content-type-field\" style=\"max-width:260px\" hidden")
                .contains("请求体随该头发送")
                .contains("id=\"dbg-body-highlight\"")
                .contains(">Content-Type</label>")
                // The spec is inlined as a JS string literal, so quotes arrive escaped.
                .contains("parameters")
                .contains("requestBody")
                // Creation endpoints carry a field schema; the debug console builds its
                // editable skeleton from it.
                .contains("properties")
                .contains("captureStrategy")
                .doesNotContain("??openapi.");
        // Only the three creation endpoints carry a body contract; empty hints are dropped
        // by Thymeleaf, so every rendered attribute has a value.
        assertThat(html.split("data-debug-bodyhint=\"", -1).length - 1).isEqualTo(3);
    }

    /** The standalone debug route is gone; the console is a tab of the docs page. */
    @Test
    void theStandaloneDebugRouteNoLongerExists() throws Exception {
        mvc.perform(get("/system/open-api/debug").with(asAdmin()))
                .andExpect(status().isNotFound());
    }

    private String page(String url) throws Exception {
        return mvc.perform(get(url).with(asAdmin()))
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
