package com.qqmu.jync.service.bulk;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.MqType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncSourceKind;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.repository.RedisTargetRepository;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.kafka.KafkaTargetService;
import com.qqmu.jync.service.task.SyncContextFactory;

import lombok.extern.slf4j.Slf4j;

/**
 * Bulk-create real-time sync projects from the downloadable CSV template.
 *
 * <p>Endpoints are referenced by name (connections, MQ targets, Redis targets); the importer
 * never creates them. Only the create-form's first screen is modelled — capture strategy,
 * object selection, schedule and the MQ source fields — everything else (table name mapping,
 * column rules, fan-out) stays with the project form, which is where those decisions belong.
 * A row with {@code enabled=true} is started right after saving; a start refusal leaves the
 * project saved and stopped and is reported as a row error.
 */
@Slf4j
@Service
public class BulkProjectCsvService {

    public static final String HEADER =
            "name,description,sourceKind,sourceConnection,mqSource,sourceTopic,sourceGroup,"
            + "sourceOffsetReset,sourceTags,targetKind,targetConnection,redisTarget,mqTarget,"
            + "captureStrategy,tables,views,cronExpression,enabled";

    private static final List<String> COLUMNS = List.of(HEADER.split(","));

    /** Chinese display names; the template follows the UI language. */
    static final Map<String, String> ZH = Map.ofEntries(
            Map.entry("name", "名称"), Map.entry("description", "描述"),
            Map.entry("sourceKind", "源类型"), Map.entry("sourceConnection", "源连接"),
            Map.entry("mqSource", "消息队列源"), Map.entry("sourceTopic", "源主题"),
            Map.entry("sourceGroup", "消费组"), Map.entry("sourceOffsetReset", "初始位点"),
            Map.entry("sourceTags", "Tag"), Map.entry("targetKind", "目标类型"),
            Map.entry("targetConnection", "目标连接"), Map.entry("redisTarget", "Redis目标"),
            Map.entry("mqTarget", "消息队列目标"), Map.entry("captureStrategy", "捕获策略"),
            Map.entry("tables", "表"), Map.entry("views", "视图"),
            Map.entry("cronExpression", "Cron"), Map.entry("enabled", "启用"));

    /** One commented, valid row; the importer skips rows whose first cell starts with '# '. */
    public static final String EXAMPLE_ROW =
            "demo-sync,,JDBC,demo-src,,,,,,JDBC,demo-tgt,,,POLLING,,,0 0 2 * * ?,false";

    public static String header(Locale locale) {
        return CsvTemplate.header(COLUMNS, ZH, locale);
    }

    private static final int MAX_ROWS = 5000;

    private final ProjectService projects;
    private final DatabaseConfigService connections;
    private final KafkaTargetService kafkaTargets;
    private final SyncContextFactory contextFactory;
    @Autowired(required = false)
    private RedisTargetRepository redisTargets;

    public BulkProjectCsvService(ProjectService projects, DatabaseConfigService connections,
                                 KafkaTargetService kafkaTargets,
                                 SyncContextFactory contextFactory) {
        this.projects = projects;
        this.connections = connections;
        this.kafkaTargets = kafkaTargets;
        this.contextFactory = contextFactory;
    }

    public BulkImportResult importCsv(InputStream input, AccessGuard actor) throws IOException {
        CsvRows csv = CsvRows.parse(input)
                .mapHeaders(header -> CsvTemplate.canonical(header, ZH));
        requireHeaders(csv);
        if (csv.rows().size() > MAX_ROWS) {
            throw new IllegalArgumentException("error.csv.tooManyRows");
        }
        int created = 0;
        List<BulkImportResult.RowError> errors = new ArrayList<>();
        for (CsvRows.Row row : csv.rows()) {
            String name = row.trimmed("name");
            try {
                Project project = build(row);
                Project saved = projects.save(project, actor);
                created++;
                if (parseBoolean(row.trimmed("enabled"))) {
                    try {
                        projects.start(saved.getId(), actor);
                    } catch (RuntimeException e) {
                        errors.add(new BulkImportResult.RowError(row.line(), name,
                                "error.project.bulk.startFailed",
                                e.getMessage() == null ? null : e.getMessage()));
                    }
                }
            } catch (RuntimeException e) {
                errors.add(error(row.line(), name, e));
            }
        }
        return new BulkImportResult(created, errors);
    }

    /**
     * Shared by the CSV import and the Open API create endpoint: the field names are the
     * template column names (case-insensitive), so one contract serves both surfaces.
     */
    public Project buildFromFields(Map<String, String> fields) {
        Map<String, String> lowered = new java.util.LinkedHashMap<>();
        fields.forEach((key, value) ->
                lowered.put(key == null ? "" : key.toLowerCase(java.util.Locale.ROOT), value));
        return build(new CsvRows.Row(0, lowered));
    }

    private Project build(CsvRows.Row row) {
        Project project = new Project();
        project.setName(row.trimmed("name"));
        project.setDescription(blankToNull(row.trimmed("description")));
        SyncSourceKind sourceKind = parseEnum(SyncSourceKind.class,
                row.trimmed("sourceKind"), SyncSourceKind.JDBC, "error.csv.sourceKind.invalid");
        project.setSourceKind(sourceKind);
        SyncTargetKind targetKind = parseEnum(SyncTargetKind.class,
                row.trimmed("targetKind"), SyncTargetKind.JDBC, "error.csv.targetKind.invalid");
        project.setTargetKind(targetKind);
        if (sourceKind == SyncSourceKind.JDBC) {
            DatabaseConfig source = connections.findByName(row.trimmed("sourceConnection"))
                    .orElseThrow(() -> new IllegalArgumentException(
                            "error.csv.connection.missing:" + row.trimmed("sourceConnection")));
            project.setSourceDbId(source.getId());
        } else {
            MqType expected = sourceKind == SyncSourceKind.KAFKA
                    ? MqType.KAFKA : MqType.ROCKETMQ;
            KafkaTarget source = kafkaTargets.findByName(row.trimmed("mqSource"))
                    .orElseThrow(() -> new IllegalArgumentException(
                            "error.csv.kafkaTarget.missing:" + row.trimmed("mqSource")));
            if (source.getMqTypeOrDefault() != expected) {
                throw new IllegalArgumentException("error.project.mqSource.typeMismatch");
            }
            project.setSourceKafkaId(source.getId());
        }
        if (targetKind == SyncTargetKind.JDBC) {
            DatabaseConfig target = connections.findByName(row.trimmed("targetConnection"))
                    .orElseThrow(() -> new IllegalArgumentException(
                            "error.csv.connection.missing:" + row.trimmed("targetConnection")));
            project.setTargetDbId(target.getId());
        } else if (targetKind == SyncTargetKind.REDIS) {
            if (redisTargets == null) {
                throw new IllegalStateException("Redis target repository is not wired");
            }
            project.setTargetRedisId(redisTargets.findByName(row.trimmed("redisTarget"))
                    .orElseThrow(() -> new IllegalArgumentException(
                            "error.csv.redisTarget.missing:" + row.trimmed("redisTarget")))
                    .getId());
        } else {
            KafkaTarget target = kafkaTargets.findByName(row.trimmed("mqTarget"))
                    .orElseThrow(() -> new IllegalArgumentException(
                            "error.csv.kafkaTarget.missing:" + row.trimmed("mqTarget")));
            project.setTargetKafkaId(target.getId());
        }

        SyncConfig config = new SyncConfig();
        String strategy = row.trimmed("captureStrategy");
        if (!strategy.isEmpty()) {
            config.setCaptureStrategy(parseEnum(CaptureStrategy.class, strategy, null,
                    "error.csv.captureStrategy.invalid"));
        }
        config.setTables(splitList(row.get("tables")));
        config.setViews(splitList(row.get("views")));
        config.setCronExpression(blankToNull(row.trimmed("cronExpression")));
        if (sourceKind != SyncSourceKind.JDBC) {
            config.setKafkaSourceTopic(blankToNull(row.trimmed("sourceTopic")));
            config.setKafkaSourceConsumerGroup(blankToNull(row.trimmed("sourceGroup")));
            String offset = row.trimmed("sourceOffsetReset");
            config.setKafkaSourceOffsetReset(offset.isEmpty() ? null
                    : offset.toUpperCase(Locale.ROOT));
            config.setKafkaSourceTags(blankToNull(row.trimmed("sourceTags")));
        }
        project.setSyncConfig(contextFactory.serializeConfig(config));
        return project;
    }

    private static void requireHeaders(CsvRows csv) {
        for (String required : List.of("name", "sourcekind", "targetkind")) {
            if (!csv.headers().contains(required)) {
                throw new IllegalArgumentException("error.csv.header:" + required);
            }
        }
    }

    /** Semicolon-separated cell, so a table list never needs CSV quoting. */
    private static java.util.Set<String> splitList(String value) {
        java.util.Set<String> out = new LinkedHashSet<>();
        if (value == null) {
            return out;
        }
        for (String part : value.split("[;,]")) {
            if (!part.isBlank()) {
                out.add(part.trim());
            }
        }
        return out;
    }

    private static <E extends Enum<E>> E parseEnum(Class<E> type, String value, E fallback,
                                                   String errorKey) {
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Enum.valueOf(type, value.trim().toUpperCase(Locale.ROOT));
        } catch (RuntimeException e) {
            throw new IllegalArgumentException(errorKey + ":" + value);
        }
    }

    private static boolean parseBoolean(String value) {
        return "true".equalsIgnoreCase(value) || "1".equals(value) || "yes".equalsIgnoreCase(value);
    }

    private static BulkImportResult.RowError error(int line, String name, RuntimeException e) {
        String message = e.getMessage() == null ? "error.csv.row" : e.getMessage();
        String key = message;
        String detail = null;
        int colon = message.indexOf(':');
        if (colon > 0 && message.startsWith("error.")) {
            key = message.substring(0, colon);
            detail = message.substring(colon + 1).trim();
        }
        return new BulkImportResult.RowError(line, name, key, detail);
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value;
    }
}
