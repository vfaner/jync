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
        // GET and POST share one path object; a duplicate key would make JSON parsers keep
        // only the POST operation and drop the read endpoints.
        assertThat(json.split("\"/open-api/v1/projects\":", -1).length - 1).isEqualTo(1);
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
