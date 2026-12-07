package com.qqmu.jync.controller;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.auth.ApiTokenService;

/**
 * The Open API answers programs, not browsers: 401 JSON without a token, scope verbs enforced
 * per token, and no CSRF demand on the bearer path.
 */
@SpringBootTest
@AutoConfigureMockMvc
@TestPropertySource(properties = {
        "app.github-url=https://example.com/repo",
        "sync.ai.enabled=false",
        "spring.datasource.url=jdbc:h2:mem:openapi;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.quartz.job-store-type=memory",
        "app.tls.enabled=false",
        "app.tls.directory=target/openapi-tls"
})
class OpenApiSecurityTest {

    @Autowired
    private MockMvc mvc;

    @Autowired
    private ApiTokenService tokens;

    private static RequestPostProcessor bearer(String secret) {
        return request -> {
            request.addHeader("Authorization", "Bearer " + secret);
            return request;
        };
    }

    private String issue(String name, List<String> scopes, Instant expires) {
        return tokens.create(name, scopes, expires, null,
                AccessGuard.of("admin", UserRole.ADMIN)).plaintext();
    }

    @Test
    void aCallWithoutTokenGetsJson401NotALoginRedirect() throws Exception {
        mvc.perform(get("/open-api/v1/projects"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void aReadTokenReadsButCannotTrigger() throws Exception {
        String read = issue("reader", List.of("read"), null);

        mvc.perform(get("/open-api/v1/projects").with(bearer(read)))
                .andExpect(status().isOk());
        mvc.perform(post("/open-api/v1/workflows/999/run").with(bearer(read)))
                .andExpect(status().isForbidden());
    }

    @Test
    void aRunTokenPassesTheScopeGateAndThenTheObjectGate() throws Exception {
        String run = issue("runner", List.of("read", "run"), null);

        // Scope passes; the object does not exist, so the answer is a JSON 404.
        mvc.perform(post("/open-api/v1/workflows/999/run").with(bearer(run)))
                .andExpect(status().isNotFound());
    }

    @Test
    void aWriteOnlyTokenCannotCreateAnEnabledProject() throws Exception {
        String write = issue("write-only", List.of("write"), null);

        // Creating with enabled/start is a run action; write alone must not move data.
        mvc.perform(post("/open-api/v1/projects")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"enabled\":true}")
                        .with(bearer(write)))
                .andExpect(status().isForbidden());
    }

    @Test
    void anExpiredTokenIsRefused() throws Exception {
        String expired = issue("old", List.of("read"),
                Instant.now().minus(1, ChronoUnit.DAYS));

        mvc.perform(get("/open-api/v1/projects").with(bearer(expired)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void bearerPostsCarryNoCsrfToken() throws Exception {
        String write = issue("writer", List.of("read", "run", "write"), null);

        // A CSRF-protected chain would answer 403 before the controller ever sees the body;
        // an empty workflow body instead reaches validation and answers 400.
        mvc.perform(post("/open-api/v1/workflows").with(bearer(write))
                        .contentType("application/json").content("{\"name\":\"x\"}"))
                .andExpect(status().isBadRequest());
    }
}
