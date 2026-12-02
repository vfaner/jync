package com.qqmu.jync.controller;

import java.sql.Connection;
import java.util.LinkedHashMap;
import java.util.Map;

import javax.sql.DataSource;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import com.qqmu.jync.service.cluster.NodeState;

/**
 * Ready/not-ready probe for a load balancer or Kubernetes.
 *
 * <p>UP means the metadata store is reachable and this node is still accepting work. A
 * DRAINING or STOPPED node answers 503 so traffic moves to the remaining instances before the
 * process exits. The body deliberately omits the node id (it contains the host name): the
 * endpoint is public, the cluster page is the authenticated place for details.
 */
@RestController
public class ClusterHealthController {

    private final DataSource dataSource;
    private final NodeState state;

    public ClusterHealthController(DataSource dataSource, NodeState state) {
        this.dataSource = dataSource;
        this.state = state;
    }

    @GetMapping("/api/health/cluster")
    public ResponseEntity<Map<String, Object>> health() {
        boolean database;
        try (Connection connection = dataSource.getConnection()) {
            database = connection.isValid(2);
        } catch (Exception e) {
            database = false;
        }
        boolean up = database && state.state() == NodeState.State.ACTIVE;
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", up ? "UP" : "DOWN");
        body.put("state", state.state().name());
        body.put("database", database ? "UP" : "DOWN");
        return ResponseEntity.status(up ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE)
                .body(body);
    }
}
