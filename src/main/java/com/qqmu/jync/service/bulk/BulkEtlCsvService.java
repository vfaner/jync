package com.qqmu.jync.service.bulk;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.springframework.stereotype.Service;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.etl.EtlTaskService;
import com.qqmu.jync.service.kafka.KafkaTargetService;

import lombok.extern.slf4j.Slf4j;

/**
 * Bulk-create standalone ETL tasks from the downloadable CSV template.
 *
 * <p>Connections are referenced by name; the importer never creates them implicitly. Batches
 * are deliberately out of scope: a batch owns one connection pair and one schedule, so it
 * needs its own template rather than a column on a task row.
 */
@Slf4j
@Service
public class BulkEtlCsvService {

    public static final String HEADER =
            "name,description,sourceConnection,targetKind,target,targetTable,sourceSql,"
            + "sourceCollection,sourceFilter,writeMode,upsertKeyColumns,cronExpression,enabled,"
            + "timeoutSeconds,variables,preSql,postSql,rangeCondition,resumeKeyColumn";

    private static final List<String> COLUMNS = List.of(HEADER.split(","));

    /** Chinese display names; the template follows the UI language. */
    static final Map<String, String> ZH = Map.ofEntries(
            Map.entry("name", "名称"), Map.entry("description", "描述"),
            Map.entry("sourceConnection", "源连接"), Map.entry("targetKind", "目标类型"),
            Map.entry("target", "目标"), Map.entry("targetTable", "目标表"),
            Map.entry("sourceSql", "取数SQL"), Map.entry("sourceCollection", "集合"),
            Map.entry("sourceFilter", "过滤条件"), Map.entry("writeMode", "写入方式"),
            Map.entry("upsertKeyColumns", "主键列"), Map.entry("cronExpression", "Cron"),
            Map.entry("enabled", "启用"), Map.entry("timeoutSeconds", "超时秒"),
            Map.entry("variables", "变量"), Map.entry("preSql", "前置SQL"),
            Map.entry("postSql", "后置SQL"), Map.entry("rangeCondition", "范围条件"),
            Map.entry("resumeKeyColumn", "游标列"));

    /** One commented, valid row; the importer skips rows whose first cell starts with '# '. */
    public static final String EXAMPLE_ROW =
            "demo-etl,,demo-src,JDBC,demo-tgt,demo_table,\"SELECT id, name FROM demo\",,,"
            + "OVERWRITE,id,,false,,,,,,";

    public static String header(Locale locale) {
        return CsvTemplate.header(COLUMNS, ZH, locale);
    }

    private static final int MAX_ROWS = 5000;

    private final EtlTaskService etlTasks;
    private final DatabaseConfigService connections;
    private final KafkaTargetService kafkaTargets;

    public BulkEtlCsvService(EtlTaskService etlTasks, DatabaseConfigService connections,
                             KafkaTargetService kafkaTargets) {
        this.etlTasks = etlTasks;
        this.connections = connections;
        this.kafkaTargets = kafkaTargets;
    }

    public BulkImportResult importCsv(InputStream input, AccessGuard actor) throws IOException {
        CsvRows csv = CsvRows.parseAny(input, MAX_ROWS)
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
                buildAndSave(row, actor);
                created++;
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
    public EtlTask buildFromFields(Map<String, String> fields) {
        Map<String, String> lowered = new java.util.LinkedHashMap<>();
        fields.forEach((key, value) ->
                lowered.put(key == null ? "" : key.toLowerCase(java.util.Locale.ROOT), value));
        return buildTask(new CsvRows.Row(0, lowered));
    }

    private EtlTask buildAndSave(CsvRows.Row row, AccessGuard actor) {
        EtlTask saved = etlTasks.save(buildTask(row), actor);
        if (parseBoolean(row.trimmed("enabled"))) {
            etlTasks.setEnabled(saved.getId(), true, actor);
        }
        return saved;
    }

    private EtlTask buildTask(CsvRows.Row row) {
        EtlTargetKind kind = parseKind(row.trimmed("targetKind"));
        DatabaseConfig source = connections.findByName(row.trimmed("sourceConnection"))
                .orElseThrow(() -> new IllegalArgumentException(
                        "error.csv.connection.missing:" + row.trimmed("sourceConnection")));
        Long targetId;
        if (kind == EtlTargetKind.KAFKA) {
            KafkaTarget target = kafkaTargets.findByName(row.trimmed("target"))
                    .orElseThrow(() -> new IllegalArgumentException(
                            "error.csv.kafkaTarget.missing:" + row.trimmed("target")));
            targetId = target.getId();
        } else {
            DatabaseConfig target = connections.findByName(row.trimmed("target"))
                    .orElseThrow(() -> new IllegalArgumentException(
                            "error.csv.connection.missing:" + row.trimmed("target")));
            targetId = target.getId();
        }
        EtlTask task = new EtlTask();
        task.setName(row.trimmed("name"));
        task.setDescription(blankToNull(row.trimmed("description")));
        task.setSourceDbId(source.getId());
        task.setTargetKind(kind);
        task.setTargetDbId(targetId);
        task.setTargetTable(row.trimmed("targetTable"));
        task.setSourceSql(row.get("sourceSql").trim());
        task.setSourceCollection(blankToNull(row.trimmed("sourceCollection")));
        task.setSourceFilter(blankToNull(row.trimmed("sourceFilter")));
        task.setWriteMode(parseMode(row.trimmed("writeMode")));
        task.setUpsertKeyColumns(blankToNull(row.trimmed("upsertKeyColumns")));
        task.setCronExpression(blankToNull(row.trimmed("cronExpression")));
        task.setTimeoutSeconds(parseInteger(row.trimmed("timeoutSeconds"), "timeoutSeconds"));
        task.setVariables(blankToNull(row.get("variables").trim()));
        task.setPreSql(blankToNull(row.get("preSql").trim()));
        task.setPostSql(blankToNull(row.get("postSql").trim()));
        task.setRangeCondition(blankToNull(row.trimmed("rangeCondition")));
        task.setResumeKeyColumn(blankToNull(row.trimmed("resumeKeyColumn")));
        if (parseBoolean(row.trimmed("enabled"))
                && (task.getCronExpression() == null || task.getCronExpression().isBlank())) {
            throw new IllegalArgumentException("error.etl.cron.required");
        }
        return task;
    }

    private static void requireHeaders(CsvRows csv) {
        for (String required : List.of("name", "sourceconnection", "target",
                "targettable", "sourcesql")) {
            if (!csv.headers().contains(required)) {
                throw new IllegalArgumentException("error.csv.header:" + required);
            }
        }
    }

    private static EtlTargetKind parseKind(String value) {
        if (value == null || value.isBlank()) {
            return EtlTargetKind.JDBC;
        }
        try {
            return EtlTargetKind.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("error.csv.targetKind.invalid:" + value);
        }
    }

    private static EtlWriteMode parseMode(String value) {
        if (value == null || value.isBlank()) {
            return EtlWriteMode.OVERWRITE;
        }
        try {
            return EtlWriteMode.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("error.csv.writeMode.invalid:" + value);
        }
    }

    private static Integer parseInteger(String value, String field) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Integer.valueOf(value.trim());
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("error.csv.number.invalid:" + field);
        }
    }

    private static boolean parseBoolean(String value) {
        if (value == null) {
            return false;
        }
        String v = value.trim();
        // Same vocabulary as the project importer: a Chinese template writes 是/启用.
        return "true".equalsIgnoreCase(v) || "1".equals(v) || "yes".equalsIgnoreCase(v)
                || "是".equals(v) || "启用".equals(v);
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
