package com.qqmu.jync.service.bulk;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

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

    /**
     * The Excel template: same columns as the CSV, one fully filled example row, and
     * in-cell pick-lists on every closed-vocabulary column (source / target kind, initial
     * offset, capture strategy in the UI language, enabled), so a 2000-table import is a
     * matter of filling names and pasting a table list instead of guessing spellings.
     */
    public static byte[] templateXlsx(Locale locale) {
        List<String> headers = new ArrayList<>();
        boolean zh = CsvTemplate.chinese(locale);
        for (String column : COLUMNS) {
            headers.add(zh ? ZH.getOrDefault(column, column) : column);
        }
        List<String> example = List.of(
                "# demo-sync",
                zh ? "示例行：导入时自动跳过，可整行删除或照抄改写" : "example row: skipped on import, delete or rewrite it",
                "JDBC", "demo-src", "", "jync-changes", "jync-group", "EARLIEST", "",
                "JDBC", "demo-tgt", "", "",
                strategyLabel(CaptureStrategy.POLLING, locale),
                "orders;items", "", "0 0 2 * * ?", "TRUE");
        Map<Integer, List<String>> dropdowns = new java.util.LinkedHashMap<>();
        dropdowns.put(COLUMNS.indexOf("sourceKind"), List.of("JDBC", "KAFKA", "ROCKETMQ"));
        dropdowns.put(COLUMNS.indexOf("sourceOffsetReset"), List.of("EARLIEST", "LATEST"));
        dropdowns.put(COLUMNS.indexOf("targetKind"), List.of("JDBC", "REDIS", "KAFKA"));
        // 下拉只给三个决策：轮询 / 全量比对 / CDC（按源库自动）。具体引擎名仍是合法的
        // 导入同义词（老导出文件往返），但不再逼人背「哪个库配哪个引擎」。
        dropdowns.put(COLUMNS.indexOf("captureStrategy"), zh
                ? List.of(STRATEGY_LABELS_ZH.get("POLLING"),
                        STRATEGY_LABELS_ZH.get("FULL_COMPARE"),
                        STRATEGY_LABELS_ZH.get(com.qqmu.jync.service.CaptureStrategyParser.CDC_ALIAS))
                : List.of("POLLING", "FULL_COMPARE",
                        com.qqmu.jync.service.CaptureStrategyParser.CDC_ALIAS));
        dropdowns.put(COLUMNS.indexOf("enabled"), List.of("TRUE", "FALSE"));
        return XlsxIO.workbook(headers, List.of(example), dropdowns);
    }

    /**
     * One re-importable row describing an existing project: the detail page's 「导出配置」
     * hands this to the user as a filled template — edit the cells and import it back, or
     * copy the row style for the other 2000 tables.
     */
    public String exportCsv(Project project, Locale locale) {
        SyncConfig config = parseStoredConfig(project);
        SyncSourceKind sourceKind = project.getSourceKindOrDefault();
        SyncTargetKind targetKind = project.getTargetKindOrDefault();
        String sourceName = sourceKind == SyncSourceKind.JDBC
                ? connections.findById(project.getSourceDbId())
                        .map(DatabaseConfig::getName)
                        .orElse(missingRef("connection", project.getSourceDbId()))
                : kafkaTargets.find(project.getSourceKafkaId())
                        .map(KafkaTarget::getName)
                        .orElse(missingRef("mq-target", project.getSourceKafkaId()));
        String targetName = targetKind == SyncTargetKind.JDBC
                ? connections.findById(project.getTargetDbId())
                        .map(DatabaseConfig::getName)
                        .orElse(missingRef("connection", project.getTargetDbId())) : "";
        String redisName = targetKind == SyncTargetKind.REDIS
                ? (redisTargets == null ? ""
                        : redisTargets.findById(project.getTargetRedisId())
                                .map(com.qqmu.jync.model.RedisTarget::getName)
                                .orElse(missingRef("redis-target", project.getTargetRedisId())))
                : "";
        // A RocketMQ target is a KafkaTarget row whose mqType says ROCKETMQ, so the kind
        // column stays KAFKA and the referenced name carries the product.
        String mqTargetName = targetKind == SyncTargetKind.KAFKA
                ? kafkaTargets.find(project.getTargetKafkaId())
                        .map(KafkaTarget::getName)
                        .orElse(missingRef("mq-target", project.getTargetKafkaId())) : "";
        List<String> values = List.of(
                project.getName(),
                project.getDescription() == null ? "" : project.getDescription(),
                sourceKind.name(),
                sourceKind == SyncSourceKind.JDBC ? sourceName : "",
                sourceKind == SyncSourceKind.JDBC ? "" : sourceName,
                nullToEmpty(config.getKafkaSourceTopic()),
                nullToEmpty(config.getKafkaSourceConsumerGroup()),
                nullToEmpty(config.getKafkaSourceOffsetReset()),
                nullToEmpty(config.getKafkaSourceTags()),
                targetKind.name(),
                targetName,
                redisName,
                mqTargetName,
                strategyLabel(config.getCaptureStrategyOrDefault(), locale),
                // Sorted, not storage order: the declared type is Set, so the export must
                // not leak whichever implementation order the deserializer happened to use.
                String.join(";", config.getTables() == null ? List.of()
                        : new java.util.TreeSet<>(config.getTables())),
                String.join(";", config.getViews() == null ? List.of()
                        : new java.util.TreeSet<>(config.getViews())),
                nullToEmpty(config.getCronExpression()),
                Boolean.TRUE.equals(project.getEnabled()) ? "TRUE" : "FALSE");
        StringBuilder row = new StringBuilder();
        for (int i = 0; i < values.size(); i++) {
            if (i > 0) {
                row.append(',');
            }
            row.append(csvCell(values.get(i)));
        }
        return header(locale) + "\r\n" + row + "\r\n";
    }

    /** Shared: mapper construction scans annotations, and export can run per project. */
    private static final tools.jackson.databind.ObjectMapper EXPORT_MAPPER =
            tools.jackson.databind.json.JsonMapper.builder()
                    .disable(tools.jackson.databind.DeserializationFeature
                            .FAIL_ON_UNKNOWN_PROPERTIES)
                    .build();

    private static SyncConfig parseStoredConfig(Project project) {
        String json = project.getSyncConfig();
        if (json == null || json.isBlank()) {
            return new SyncConfig();
        }
        try {
            return EXPORT_MAPPER.readValue(json, SyncConfig.class);
        } catch (RuntimeException e) {
            // A corrupt row must not turn 「导出配置」 into a 500; the exported row then
            // simply carries no table list, which the detail page already shows as empty.
            return new SyncConfig();
        }
    }

    /**
     * A dangling reference must not export as a blank cell: blank re-imports as a confusing
     * 「missing:」 with an empty name, while the marker names the dead id in the row error.
     */
    private static String missingRef(String kind, Long id) {
        return "#deleted-" + kind + ":" + id;
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    /** RFC 4180 quoting, so a description carrying a comma survives the round trip. */
    private static String csvCell(String value) {
        if (value == null || value.isEmpty()) {
            return "";
        }
        // Same spreadsheet guard as the bulk-plan export: a cell beginning with = + - @
        // (or a control character) is evaluated on open, and a project name/description is
        // user input. A leading apostrophe is the spreadsheet's own "text" marker; the
        // importer strips it back (CsvRows.Row.trimmed), keeping export → edit → import
        // a byte-faithful round trip.
        char first = value.charAt(0);
        String safe = first == '=' || first == '+' || first == '-' || first == '@'
                || first == '\t' || first == '\r'
                ? "'" + value
                : value;
        boolean needsQuotes = safe.indexOf(',') >= 0 || safe.indexOf('"') >= 0
                || safe.indexOf('\n') >= 0 || safe.indexOf('\r') >= 0;
        return needsQuotes
                ? '"' + safe.replace("\"", "\"\"") + '"' : safe;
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
        CsvRows csv = readRows(input)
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
        DatabaseConfig jdbcSource = null;
        if (sourceKind == SyncSourceKind.JDBC) {
            jdbcSource = connections.findByName(row.trimmed("sourceConnection"))
                    .orElseThrow(() -> new IllegalArgumentException(
                            "error.csv.connection.missing:" + row.trimmed("sourceConnection")));
            project.setSourceDbId(jdbcSource.getId());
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
                throw new IllegalArgumentException("error.csv.redisDisabled");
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
        String strategy = canonicalStrategy(row.trimmed("captureStrategy"));
        if (!strategy.isEmpty()) {
            if (com.qqmu.jync.service.CaptureStrategyParser.CDC_ALIAS
                    .equalsIgnoreCase(strategy.trim())) {
                // 别名在导入时刻解析成该源唯一的日志引擎；源没有日志引擎则逐行报错。
                // source 上面已经按名字解析过一次，这里直接复用，不再打第二次库。
                config.setCaptureStrategy(
                        com.qqmu.jync.service.CaptureStrategyParser.resolveLogCdc(
                                jdbcSource == null ? null : jdbcSource.effectiveType(),
                                jdbcSource == null ? null : jdbcSource.resolvedFamily()));
            } else {
                config.setCaptureStrategy(parseEnum(CaptureStrategy.class, strategy, null,
                        "error.csv.captureStrategy.invalid"));
            }
        }
        config.setTables(splitList(row.trimmed("tables")));
        config.setViews(splitList(row.trimmed("views")));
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

    /**
     * Semicolon/comma-separated cell, so a table list never needs CSV quoting. A table
     * name that itself contains one of these separators cannot be expressed this way;
     * the export-to-import round trip documents that limitation.
     */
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

    /**
     * The xlsx template offers the strategy as a Chinese pick-list, so the importer speaks
     * both spellings; enum names keep working for hand-written CSV and older templates.
     */
    /**
     * One ordered structure serves all three needs: the dropdown list (values, in this
     * order), the export label (get by enum name) and the import reverse lookup (entries).
     * LinkedHashMap, not Map.of: dropdown order must be stable across runs.
     */
    static final Map<String, String> STRATEGY_LABELS_ZH;
    static {
        Map<String, String> labels = new java.util.LinkedHashMap<>();
        labels.put("POLLING", "轮询");
        labels.put("FULL_COMPARE", "全量比对");
        labels.put("BINLOG_CDC", "Binlog CDC");
        labels.put("LOGMINER_CDC", "LogMiner CDC");
        labels.put("PG_LOGICAL_CDC", "PostgreSQL 逻辑解码");
        labels.put("SQLSERVER_CDC", "SQL Server CDC");
        labels.put("YSTREAM_CDC", "YStream CDC");
        labels.put(com.qqmu.jync.service.CaptureStrategyParser.CDC_ALIAS, "CDC（按源库自动）");
        STRATEGY_LABELS_ZH = java.util.Collections.unmodifiableMap(labels);
    }

    static String strategyLabel(CaptureStrategy strategy, Locale locale) {
        return CsvTemplate.chinese(locale)
                ? STRATEGY_LABELS_ZH.getOrDefault(strategy.name(), strategy.name())
                : strategy.name();
    }

    private static String canonicalStrategy(String value) {
        if (value == null || value.isBlank()) {
            return value;
        }
        for (Map.Entry<String, String> entry : STRATEGY_LABELS_ZH.entrySet()) {
            if (entry.getValue().equalsIgnoreCase(value.trim())) {
                return entry.getKey();
            }
        }
        return value;
    }

    /** The xlsx template (zip magic) and the legacy CSV template share one import path. */
    private static CsvRows readRows(InputStream input) throws IOException {
        return CsvRows.parseAny(input, MAX_ROWS);
    }

    private static boolean parseBoolean(String value) {
        return "true".equalsIgnoreCase(value) || "1".equals(value) || "yes".equalsIgnoreCase(value)
                || "是".equals(value.trim()) || "启用".equals(value.trim());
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
