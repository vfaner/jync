package com.qqmu.jync.controller;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.service.cluster.ClusterNodeService;
import com.qqmu.jync.util.ClientIpResolver;

/**
 * Loopback-only drain for a Kubernetes preStop hook or a container stop script.
 *
 * <p>The authenticated page button is the normal path; a pod hook has no session, so this
 * endpoint authenticates with a shared secret and accepts only a request from the pod itself.
 * The token is also the CSRF defence: a web page running on the node cannot read the
 * container's environment, so it cannot forge the header. A blank token disables the endpoint
 * entirely. See docs/deploy-cluster.md.
 */
@RestController
public class ClusterDrainController {

    static final String TOKEN_HEADER = "X-Jync-Drain-Token";

    private final ClusterNodeService nodes;
    private final SyncProperties properties;

    public ClusterDrainController(ClusterNodeService nodes, SyncProperties properties) {
        this.nodes = nodes;
        this.properties = properties;
    }

    @PostMapping("/api/cluster/drain")
    public ResponseEntity<Map<String, Object>> drain(
            @RequestHeader(name = TOKEN_HEADER, required = false) String token,
            HttpServletRequest request) {
        String expected = properties.getCluster().getDrainToken();
        if (expected == null || expected.isBlank()) {
            // Disabled by configuration: the caller gets the same answer as a missing route.
            return ResponseEntity.notFound().build();
        }
        if (!isLoopback(request.getRemoteAddr())
                || token == null
                || !MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8),
                        token.getBytes(StandardCharsets.UTF_8))) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN)
                    .body(Map.of("status", "FORBIDDEN"));
        }
        nodes.drain();
        return ResponseEntity.ok(Map.of("status", "DRAINING"));
    }

    /**
     * The same literal parser the transport filter uses; a private list would drift from it
     * (for example on the IPv4-mapped IPv6 forms the JVM may report for loopback).
     */
    private static boolean isLoopback(String address) {
        return address != null && ClientIpResolver.isLoopback(address);
    }
}
