package com.qqmu.jync.controller;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.model.ClusterNode;
import com.qqmu.jync.service.cluster.ClusterLeaseService;
import com.qqmu.jync.service.cluster.ClusterNodeService;
import com.qqmu.jync.service.cluster.NodeState;

/**
 * The cluster page: which instances are registered, what state they are in, and which leases
 * they hold. Registry and health are visibility; the lease tables remain the execution
 * authority. Every route is administrator-only (see {@code SecurityConfig}).
 */
@Controller
@RequestMapping("/system/cluster")
public class ClusterController {

    private final ClusterNodeService nodes;
    private final ClusterLeaseService leases;
    private final NodeState nodeState;

    public ClusterController(ClusterNodeService nodes, ClusterLeaseService leases,
                             NodeState nodeState) {
        this.nodes = nodes;
        this.leases = leases;
        this.nodeState = nodeState;
    }

    @GetMapping
    public String page(Model model) {
        List<ClusterNode> rows = nodes.nodes();
        Map<String, Boolean> online = new LinkedHashMap<>();
        for (ClusterNode node : rows) {
            online.put(node.getNodeId(), nodes.online(node));
        }
        model.addAttribute("nodes", rows);
        model.addAttribute("online", online);
        model.addAttribute("leases", leases.activeLeases());
        model.addAttribute("clusterEnabled", nodes.enabled());
        model.addAttribute("heartbeatMs", nodes.heartbeatIntervalMs());
        model.addAttribute("thisNodeId", nodes.identity().id());
        model.addAttribute("thisNodeState", nodeState.state().name());
        return "cluster";
    }

    /**
     * Drains this node: no new work starts here, running work finishes, the registry row turns
     * DRAINING and the health endpoint turns 503 so a load balancer stops sending traffic.
     */
    @PostMapping("/drain")
    public String drain(RedirectAttributes flash) {
        nodes.drain();
        flash.addFlashAttribute("message", "msg.cluster.draining");
        return "redirect:/system/cluster";
    }
}
