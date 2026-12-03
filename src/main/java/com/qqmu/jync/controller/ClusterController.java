package com.qqmu.jync.controller;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.ClusterNode;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.audit.AuditDetail;
import com.qqmu.jync.service.settings.ClusterEnabledResolver;
import com.qqmu.jync.service.cluster.ClusterLeaseService;
import com.qqmu.jync.service.cluster.ClusterNodeService;
import com.qqmu.jync.service.cluster.NodeState;
import com.qqmu.jync.service.settings.SystemSettingKey;
import com.qqmu.jync.service.settings.SystemSettingService;
import com.qqmu.jync.util.AuditOrigin;

/**
 * 集群管理: which instances are registered, what state they are in, and which leases they
 * hold. Registry and health are visibility; the lease tables remain the execution authority.
 * Every route is administrator-only (see {@code SecurityConfig}).
 */
@Controller
@RequestMapping("/system/cluster")
public class ClusterController {

    private final ClusterNodeService nodes;
    private final ClusterLeaseService leases;
    private final NodeState nodeState;
    private final ClusterEnabledResolver enabled;
    private final SystemSettingService settings;
    private final AdminAuditService audit;

    public ClusterController(ClusterNodeService nodes, ClusterLeaseService leases,
                             NodeState nodeState, ClusterEnabledResolver enabled,
                             SystemSettingService settings, AdminAuditService audit) {
        this.nodes = nodes;
        this.leases = leases;
        this.nodeState = nodeState;
        this.enabled = enabled;
        this.settings = settings;
        this.audit = audit;
    }

    @GetMapping
    public String page(Model model) {
        List<ClusterNode> rows = nodes.nodes();
        Map<String, Boolean> online = new LinkedHashMap<>();
        for (ClusterNode node : rows) {
            online.put(node.getNodeId(), nodes.online(node));
        }
        ClusterEnabledResolver.Effective registry = enabled.effective();
        model.addAttribute("nodes", rows);
        model.addAttribute("online", online);
        model.addAttribute("leases", leases.activeLeases());
        model.addAttribute("clusterEnabled", registry.enabled());
        model.addAttribute("clusterSource", registry.source().name());
        model.addAttribute("clusterConfigControlled", enabled.isConfigControlled());
        model.addAttribute("heartbeatMs", nodes.heartbeatIntervalMs());
        model.addAttribute("thisNodeId", nodes.identity().registryId());
        model.addAttribute("thisNodeState", nodeState.state().name());
        return "cluster";
    }

    /**
     * Turns cluster registration on or off. The value is stored in the shared metadata store,
     * so every node sharing it converges on its next reconcile tick; this node applies it
     * immediately. An explicit {@code sync.cluster.enabled} in the configuration pins the
     * switch and the page may not fight it.
     */
    @PostMapping("/enabled")
    public String setEnabled(@RequestParam(required = false) Boolean enabled,
                             HttpServletRequest request, RedirectAttributes flash) {
        if (enabled == null) {
            flash.addFlashAttribute("error", "error.systemConfig.setting.invalid");
            return "redirect:/system/cluster";
        }
        if (this.enabled.isConfigControlled()) {
            flash.addFlashAttribute("error", "error.cluster.enabled.pinned");
            return "redirect:/system/cluster";
        }
        Optional<Boolean> previous =
                settings.putBoolean(SystemSettingKey.CLUSTER_ENABLED, enabled);
        audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                        SystemSettingKey.CLUSTER_ENABLED.key(),
                        previous.map(String::valueOf).orElse(""), String.valueOf(enabled)));
        nodes.reconcile();
        flash.addFlashAttribute("message", enabled
                ? "msg.cluster.enabled"
                : "msg.cluster.disabled");
        return "redirect:/system/cluster";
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
