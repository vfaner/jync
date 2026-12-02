package com.qqmu.jync.controller;

import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.service.cluster.ClusterNodeService;

@WebMvcTest(ClusterDrainController.class)
@AutoConfigureMockMvc(addFilters = false)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class ClusterDrainControllerTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private ClusterNodeService nodes;

    @Autowired
    private SyncProperties properties;

    @Test
    void theLoopbackCallWithTheSecretDrains() throws Exception {
        withToken("s3cret");

        mvc.perform(post("/api/cluster/drain").header("X-Jync-Drain-Token", "s3cret"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DRAINING"));

        verify(nodes).drain();
    }

    @Test
    void aWrongSecretIsRefused() throws Exception {
        withToken("s3cret");

        mvc.perform(post("/api/cluster/drain").header("X-Jync-Drain-Token", "other"))
                .andExpect(status().isForbidden());

        verify(nodes, never()).drain();
    }

    @Test
    void aRemoteCallerCannotDrainEvenWithTheSecret() throws Exception {
        withToken("s3cret");

        mvc.perform(post("/api/cluster/drain")
                        .header("X-Jync-Drain-Token", "s3cret")
                        .with(request -> {
                            request.setRemoteAddr("10.0.0.5");
                            return request;
                        }))
                .andExpect(status().isForbidden());

        verify(nodes, never()).drain();
    }

    @Test
    void aBlankTokenDisablesTheEndpoint() throws Exception {
        withToken("");

        mvc.perform(post("/api/cluster/drain").header("X-Jync-Drain-Token", ""))
                .andExpect(status().isNotFound());

        verify(nodes, never()).drain();
    }

    private void withToken(String token) {
        properties.getCluster().setDrainToken(token);
    }
}
