package com.qqmu.jync.service.ai.support.tools;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Component;

import com.qqmu.jync.model.AlertState;
import com.qqmu.jync.repository.AlertStateRepository;
import com.qqmu.jync.service.ai.support.ReadOnlyTool;
import com.qqmu.jync.service.ai.support.ToolContext;

import tools.jackson.databind.JsonNode;

/**
 * What the alert evaluator currently considers broken: sync failures, stuck polling, parked
 * CDC, drift, unhealthy connections, slot backlog and skipped DDL, with the project each
 * belongs to and when it started.
 *
 * <p>Only active rows exist — a cleared condition is pruned when its recovery is sent — so
 * this is the live board, not a history. The change log (via project_status) is where a past
 * failure is read.
 */
@Component
public class AlertsTool implements ReadOnlyTool {

    private static final int MAX_ROWS = 20;

    private final AlertStateRepository states;

    /** Optional so hand-built tool tests keep the one-arg constructor. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.alert.AlertConfigService alertConfigs;

    public AlertsTool(AlertStateRepository states) {
        this.states = states;
    }

    public String name() {
        return "alerts";
    }

    public String description() {
        return "List up to 20 newest alert conditions active right now (sync failure, stuck "
                + "polling, project/ETL/migration/workflow not running, CDC stopped or lagging, "
                + "data drift, unhealthy connection, disk pressure, PG slot backlog, skipped "
                + "DDL, target table repaired, CDC prerequisite drift, ETL/migration/workflow "
                + "failure, timeout or partial run) with the project name and when each "
                + "started, plus which notify channels are configured (webhook / email) so "
                + "'nobody got notified' can be answered. No arguments. Cheap.";
    }

    public Map<String, Object> parameters() {
        return Map.of("type", "object", "properties", Map.of(), "required", List.of());
    }

    public Set<String> allowedKeys() {
        return Set.of();
    }

    public Object execute(JsonNode args, ToolContext ctx) {
        com.qqmu.jync.model.AlertConfig config = alertConfigs == null
                ? null : alertConfigs.snapshot().config();
        List<AlertState> activeStates;
        if (config != null && !config.isEnabled()) {
            // Alerting is switched off: stale active rows (especially event markers kept for
            // dedupe) are not "open alerts" the operator should see.
            activeStates = List.of();
        } else {
            activeStates = states.findByActiveTrueOrderByFirstSeenAtDesc();
            if (config != null) {
                Set<com.qqmu.jync.model.AlertCategory> enabled = config.enabledCategorySet();
                activeStates = activeStates.stream()
                        .filter(s -> s.getCategory() != null
                                && enabled.contains(s.getCategory()))
                        .toList();
            }
        }
        List<Map<String, Object>> rows = new ArrayList<>();
        int total = 0;
        for (AlertState state : activeStates) {
            total++;
            if (rows.size() >= MAX_ROWS) {
                continue;
            }
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("category", state.getCategory() == null
                    ? null : state.getCategory().name());
            row.put("projectId", state.getProjectId());
            row.put("subject", state.getSubject());
            row.put("object", state.getObjectKey());
            row.put("since", instant(state.getFirstSeenAt()));
            row.put("notifiedAt", instant(state.getLastNotifiedAt()));
            rows.add(row);
        }
        if (config == null) {
            return rows;
        }
        // The active list alone cannot answer "why did nobody get notified": the channels
        // are configuration, and a misconfigured SMTP host or an empty webhook looks exactly
        // like a quiet system. Recipients are counted, never quoted.
        Map<String, Object> channels = new LinkedHashMap<>();
        channels.put("alertsEnabled", config.isEnabled());
        channels.put("webhookConfigured", config.getWebhookUrl() != null
                && !config.getWebhookUrl().isBlank());
        channels.put("emailEnabled", config.emailEnabledOrFalse());
        channels.put("emailConfigured", config.getSmtpHost() != null
                && !config.getSmtpHost().isBlank());
        channels.put("emailRecipientCount", config.getEmailRecipients() == null ? 0
                : (int) java.util.Arrays.stream(config.getEmailRecipients().split("[,;\\s]+"))
                        .filter(s -> !s.isBlank()).count());
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("channels", channels);
        out.put("active", rows);
        out.put("matched", total);
        out.put("truncated", total > rows.size());
        return out;
    }

    private String instant(Instant value) {
        return value == null ? null : value.toString();
    }
}
