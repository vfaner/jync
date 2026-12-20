package com.qqmu.jync.service.ai.support.tools;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Component;

import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.service.ai.support.SupportArgs;
import com.qqmu.jync.service.ai.support.ReadOnlyTool;
import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.kafka.KafkaTargetService;

import tools.jackson.databind.JsonNode;

/**
 * Read-only view of Kafka business sinks. Broker hosts and credentials stay out of the
 * assistant just like database hosts do; the model only needs names, contracts and flags.
 */
@Component
public class ListKafkaTargetsTool implements ReadOnlyTool {

    private static final int MAX_ROWS = 50;

    private final KafkaTargetService targets;

    public ListKafkaTargetsTool(KafkaTargetService targets) {
        this.targets = targets;
    }

    public String name() {
        return "list_kafka_targets";
    }

    public String description() {
        return "List up to 50 Kafka/RocketMQ message endpoints (usable as a CDC/ETL target or "
                + "as a project source) with id, name, MQ type, topic template, producer group, "
                + "namespace/tags, key mode, delete format, snapshot switch, before-image "
                + "switches (includeBefore, beforeMaxBytes), security protocol and owner. Pass "
                + "query to narrow by name. Never returns broker hosts or credentials. "
                + "project_status shows which one a project uses and whether an MQ source "
                + "consumes it.";
    }

    public Map<String, Object> parameters() {
        return Map.of("type", "object",
                "properties", Map.of("query", Map.of("type", "string")),
                "required", List.of());
    }

    public Set<String> allowedKeys() {
        return Set.of("query");
    }

    public Object execute(JsonNode args, ToolContext ctx) {
        String query = SupportArgs.optionalText(args, "query");
        String needle = query == null ? null : query.toLowerCase(Locale.ROOT);
        List<Map<String, Object>> out = new ArrayList<>();
        for (KafkaTarget target : targets.findAll()) {
            if (needle != null && (target.getName() == null
                    || !target.getName().toLowerCase(Locale.ROOT).contains(needle))) {
                continue;
            }
            if (out.size() >= MAX_ROWS) {
                break;
            }
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", target.getId());
            row.put("name", target.getName());
            row.put("mqType", target.getMqTypeOrDefault().name());
            row.put("topicTemplate", target.getTopicTemplate());
            row.put("producerGroup", target.getProducerGroup());
            row.put("namespace", target.getNamespace());
            row.put("tags", target.getTags());
            row.put("keyMode", target.getKeyMode() == null
                    ? "TABLE_AND_PK" : target.getKeyMode().name());
            row.put("deleteFormat", target.getMqTypeOrDefault()
                    == com.qqmu.jync.model.MqType.ROCKETMQ ? "JSON"
                    : (target.isTombstoneDeletes() ? "TOMBSTONE" : "JSON"));
            row.put("skipFullLoad", target.isSkipFullLoad());
            row.put("includeBefore", target.isIncludeBefore());
            row.put("beforeMaxBytes", target.effectiveBeforeMaxBytes());
            row.put("securityProtocol", target.getSecurityProtocol());
            row.put("owner", target.getOwnerUsername());
            out.add(row);
        }
        return out;
    }
}
