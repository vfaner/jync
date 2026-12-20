package com.qqmu.jync.service.ai.support.tools;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Component;

import com.qqmu.jync.model.ClusterNode;
import com.qqmu.jync.service.ai.support.ReadOnlyTool;
import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.cluster.ClusterLeaseService;
import com.qqmu.jync.service.cluster.ClusterNodeService;
import com.qqmu.jync.service.cluster.NodeIdentity;
import com.qqmu.jync.service.cluster.NodeState;
import com.qqmu.jync.service.settings.ClusterEnabledResolver;

import tools.jackson.databind.JsonNode;

/**
 * Read-only view of this deployment's cluster registry and execution leases.
 *
 * <p>The cluster page is administrator-only, so the tool is too: an operator who cannot see the
 * page should not learn other nodes' host names through the assistant. Host names and ports are
 * also on the documented AI data boundary (docs/security-data-boundary.md), so results carry
 * opaque aliases ({@code node-1}, {@code node-2}, …) instead of the registry key or lease owner.
 * The assistant can still answer "which instance runs this project" by matching the alias used
 * in the node list and the lease list.
 *
 * <p>The tool never enables the registry, drains a node or releases a lease.
 */
@Component
public class ClusterStatusTool implements ReadOnlyTool {

    /**
     * A registry is normally small; the cap keeps a misconfigured shared database bounded and
     * the whole result inside the registry's 8 KB limit (two lists of 20 short rows).
     */
    private static final int MAX_ROWS = 20;

    private final ClusterNodeService nodes;
    private final ClusterLeaseService leases;
    private final ClusterEnabledResolver enabled;
    private final NodeState nodeState;

    public ClusterStatusTool(ClusterNodeService nodes, ClusterLeaseService leases,
                             ClusterEnabledResolver enabled, NodeState nodeState) {
        this.nodes = nodes;
        this.leases = leases;
        this.enabled = enabled;
        this.nodeState = nodeState;
    }

    @Override
    public boolean adminOnly() {
        return true;
    }

    public String name() {
        return "cluster_status";
    }

    public String description() {
        return "Administrator-only read of the multi-instance cluster: whether the registry is "
                + "enabled and where that setting comes from (CONFIG/DATABASE/DEFAULT), this "
                + "node's state, every registered node (opaque node-1/node-2 alias, version, "
                + "online flag, heartbeat age) and the sync/ETL execution leases currently held "
                + "(object, owning alias, expiry, live). Use for 'which instances are running', "
                + "'who is running this project', 'is this node draining', or a rolling-upgrade "
                + "check. Host names and ports are never returned. Read-only: the assistant cannot "
                + "enable the registry, drain a node or release a lease; those stay on the "
                + "System -> Cluster management page or the drain endpoint.";
    }

    public Map<String, Object> parameters() {
        return Map.of("type", "object", "properties", Map.of(), "required", List.of());
    }

    public Set<String> allowedKeys() {
        return Set.of();
    }

    public Object execute(JsonNode args, ToolContext ctx) {
        if (!ctx.actor().isAdmin()) {
            return Map.of("error", "error.accessDenied");
        }
        Instant now = Instant.now();
        ClusterEnabledResolver.Effective registry = enabled.effective();
        NodeIdentity identity = nodes.identity();

        // Alias every registry row once. The alias, not the host:port key, is what leaves the
        // process; leases reuse the same alias so the two lists can be joined in an answer.
        List<ClusterNode> allNodes = nodes.nodes();
        Map<String, String> aliasByRegistryId = new HashMap<>();
        Map<String, String> aliasByOwnerPrefix = new HashMap<>();
        Set<String> listedAliases = new HashSet<>();
        for (int i = 0; i < allNodes.size(); i++) {
            ClusterNode node = allNodes.get(i);
            String alias = "node-" + (i + 1);
            if (i < MAX_ROWS) {
                listedAliases.add(alias);
            }
            if (node.getNodeId() != null) {
                aliasByRegistryId.put(node.getNodeId(), alias);
            }
            if (node.getHost() != null && node.getPort() != null) {
                aliasByOwnerPrefix.put(node.getHost() + ":" + node.getPort() + ":", alias);
            }
        }

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("registryEnabled", registry.enabled());
        out.put("registrySource", registry.source().name());
        out.put("thisNode", thisNode(identity, aliasByRegistryId.get(identity.registryId()), now));
        out.put("heartbeatMs", nodes.heartbeatIntervalMs());

        List<Map<String, Object>> nodeRows = new ArrayList<>();
        for (ClusterNode node : allNodes) {
            if (nodeRows.size() >= MAX_ROWS) {
                break;
            }
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("node", aliasByRegistryId.get(node.getNodeId()));
            row.put("version", node.getVersion());
            row.put("state", node.getState());
            row.put("online", nodes.online(node));
            row.put("isThisNode", node.getNodeId() != null
                    && node.getNodeId().equals(identity.registryId()));
            row.put("heartbeatAt", node.getHeartbeatAt() == null
                    ? null : node.getHeartbeatAt().toString());
            row.put("heartbeatSecondsAgo", secondsAgo(node.getHeartbeatAt(), now));
            row.put("startedAt", node.getStartedAt() == null
                    ? null : node.getStartedAt().toString());
            nodeRows.add(row);
        }
        out.put("nodes", nodeRows);
        out.put("nodesTruncated", allNodes.size() > nodeRows.size());

        List<ClusterLeaseService.LeaseView> allLeases = leases.activeLeases();
        List<Map<String, Object>> leaseRows = new ArrayList<>();
        for (ClusterLeaseService.LeaseView lease : allLeases) {
            if (leaseRows.size() >= MAX_ROWS) {
                break;
            }
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("kind", lease.kind());
            row.put("label", lease.label());
            row.put("ownerNode", ownerAlias(lease.owner(), identity,
                    aliasByRegistryId.get(identity.registryId()), aliasByOwnerPrefix,
                    listedAliases));
            row.put("live", lease.live());
            row.put("expiresAt", lease.expiresAt() == null ? null : lease.expiresAt().toString());
            row.put("expiresInSeconds", lease.expiresAt() == null
                    ? null : Duration.between(now, lease.expiresAt()).toSeconds());
            leaseRows.add(row);
        }
        out.put("leases", leaseRows);
        out.put("leasesTruncated", allLeases.size() > leaseRows.size());
        out.put("note", "The registry is visibility only; execution is arbitrated by the lease "
                + "tables. A node that is not ACTIVE takes no new sync/CDC/ETL work, while work "
                + "already running finishes and releases its lease. Registry rows older than the "
                + "pruning window are removed automatically; an unregistered node can still hold "
                + "a lease (ownerNode=unregistered), so answer ownership from the lease list, not "
                + "the node list. ownerNode=this-node means this process while the registry has "
                + "no row for it. Only the first " + MAX_ROWS + " rows of each list are returned;"
                + " ownerNode=unlisted means the owner is beyond the returned node list. Node"
                + " aliases are stable only for this response.");
        return out;
    }

    private Map<String, Object> thisNode(NodeIdentity identity, String alias, Instant now) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("node", alias);
        row.put("registered", alias != null);
        row.put("state", nodeState.state().name());
        row.put("version", identity.version());
        row.put("startedAt", identity.startedAt().toString());
        row.put("runningSeconds", secondsAgo(identity.startedAt(), now));
        return row;
    }

    /**
     * A lease owner is the per-process {@code host:port:instance} id. Map it onto the registry
     * alias when this node or a registered node matches; never return the raw owner.
     */
    private static String ownerAlias(String owner, NodeIdentity identity, String thisNodeAlias,
                                     Map<String, String> aliasByOwnerPrefix,
                                     Set<String> listedAliases) {
        if (owner == null) {
            return "unregistered";
        }
        if (owner.equals(identity.id())) {
            if (thisNodeAlias == null) {
                return "this-node";
            }
            return listedAliases.contains(thisNodeAlias) ? thisNodeAlias : "unlisted";
        }
        String bestPrefix = null;
        String bestAlias = null;
        for (Map.Entry<String, String> entry : aliasByOwnerPrefix.entrySet()) {
            if (owner.startsWith(entry.getKey())
                    && (bestPrefix == null || entry.getKey().length() > bestPrefix.length())) {
                bestPrefix = entry.getKey();
                bestAlias = entry.getValue();
            }
        }
        if (bestAlias == null) {
            return "unregistered";
        }
        return listedAliases.contains(bestAlias) ? bestAlias : "unlisted";
    }

    private static Long secondsAgo(Instant then, Instant now) {
        return then == null ? null : Duration.between(then, now).toSeconds();
    }
}
