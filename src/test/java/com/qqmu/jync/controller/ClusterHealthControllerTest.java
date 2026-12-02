package com.qqmu.jync.controller;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.sql.Connection;
import java.sql.SQLException;

import javax.sql.DataSource;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import com.qqmu.jync.service.cluster.NodeState;

/**
 * The readiness probe: no session, no node identity in the body, 503 as soon as the node stops
 * accepting work or the metadata store is unreachable.
 */
@WebMvcTest(ClusterHealthController.class)
@AutoConfigureMockMvc(addFilters = false)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class ClusterHealthControllerTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private DataSource dataSource;

    @MockitoBean
    private NodeState nodeState;

    @Test
    void aHealthyNodeIsUpWithoutAuthentication() throws Exception {
        when(nodeState.state()).thenReturn(NodeState.State.ACTIVE);
        Connection connection = mock(Connection.class);
        when(connection.isValid(2)).thenReturn(true);
        when(dataSource.getConnection()).thenReturn(connection);

        mvc.perform(get("/api/health/cluster"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.state").value("ACTIVE"))
                .andExpect(jsonPath("$.database").value("UP"));
    }

    @Test
    void aDrainingNodeIsNotReady() throws Exception {
        when(nodeState.state()).thenReturn(NodeState.State.DRAINING);
        Connection connection = mock(Connection.class);
        when(connection.isValid(2)).thenReturn(true);
        when(dataSource.getConnection()).thenReturn(connection);

        mvc.perform(get("/api/health/cluster"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.status").value("DOWN"))
                .andExpect(jsonPath("$.state").value("DRAINING"));
    }

    @Test
    void anUnreachableMetadataStoreIsNotReady() throws Exception {
        when(nodeState.state()).thenReturn(NodeState.State.ACTIVE);
        when(dataSource.getConnection()).thenThrow(new SQLException("down"));

        mvc.perform(get("/api/health/cluster"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.status").value("DOWN"))
                .andExpect(jsonPath("$.database").value("DOWN"));
    }
}
