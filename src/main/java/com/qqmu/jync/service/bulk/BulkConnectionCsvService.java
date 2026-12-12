package com.qqmu.jync.service.bulk;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.springframework.stereotype.Service;

import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.auth.AccessGuard;

import lombok.extern.slf4j.Slf4j;

/** Bulk-create database connections from the downloadable CSV template. */
@Slf4j
@Service
public class BulkConnectionCsvService {

    public static final String HEADER =
            "name,type,role,host,port,databaseName,schemaName,username,password,"
            + "extraParams,customUrl,customDriver,customJarPath,"
            + "minerUsername,minerPassword";

    private static final List<String> COLUMNS = List.of(HEADER.split(","));

    /** Chinese display names; the template follows the UI language. */
    static final Map<String, String> ZH = Map.ofEntries(
            Map.entry("name", "名称"), Map.entry("type", "类型"), Map.entry("role", "角色"),
            Map.entry("host", "主机"), Map.entry("port", "端口"),
            Map.entry("databaseName", "数据库名"), Map.entry("schemaName", "模式名"),
            Map.entry("username", "用户名"), Map.entry("password", "密码"),
            Map.entry("extraParams", "附加参数"), Map.entry("customUrl", "自定义URL"),
            Map.entry("customDriver", "自定义驱动"), Map.entry("customJarPath", "驱动包路径"),
            Map.entry("minerUsername", "挖掘账号"), Map.entry("minerPassword", "挖掘密码"));

    /** One commented, valid row; the importer skips rows whose first cell starts with '# '. */
    public static final String EXAMPLE_ROW =
            "demo-src,MYSQL,SOURCE,127.0.0.1,3306,demo,,demo_user,demo_pass,,,,,,";

    public static String header(Locale locale) {
        return CsvTemplate.header(COLUMNS, ZH, locale);
    }

    private static final int MAX_ROWS = 5000;

    private final DatabaseConfigService connections;

    public BulkConnectionCsvService(DatabaseConfigService connections) {
        this.connections = connections;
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
                DatabaseConfig config = new DatabaseConfig();
                config.setName(name);
                config.setType(parseType(row.trimmed("type")));
                config.setRole(parseRole(row.trimmed("role")));
                config.setHost(blankToNull(row.trimmed("host")));
                config.setPort(parsePort(row.trimmed("port"), config.getType()));
                config.setDatabaseName(blankToNull(row.trimmed("databaseName")));
                config.setSchemaName(blankToNull(row.trimmed("schemaName")));
                config.setUsername(blankToNull(row.trimmed("username")));
                config.setExtraParams(blankToNull(row.trimmed("extraParams")));
                config.setCustomUrl(blankToNull(row.trimmed("customUrl")));
                config.setCustomDriver(blankToNull(row.trimmed("customDriver")));
                config.setCustomJarPath(blankToNull(row.trimmed("customJarPath")));
                config.setMinerUsername(blankToNull(row.trimmed("minerUsername")));
                String password = row.get("password");
                String minerPassword = row.get("minerPassword");
                connections.save(config, blankToNull(password), blankToNull(minerPassword), actor);
                created++;
            } catch (RuntimeException e) {
                errors.add(error(row.line(), name, e));
            }
        }
        return new BulkImportResult(created, errors);
    }

    private static void requireHeaders(CsvRows csv) {
        for (String required : List.of("name", "type", "role")) {
            if (!csv.headers().contains(required)) {
                throw new IllegalArgumentException("error.csv.header:" + required);
            }
        }
    }

    private static DatabaseType parseType(String value) {
        try {
            return DatabaseType.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("error.csv.type.invalid:" + value);
        }
    }

    private static ConnectionRole parseRole(String value) {
        try {
            return ConnectionRole.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("error.csv.role.invalid:" + value);
        }
    }

    private static Integer parsePort(String value, DatabaseType type) {
        if (value == null || value.isBlank()) {
            return type.getDefaultPort();
        }
        int port;
        try {
            port = Integer.parseInt(value.trim());
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("error.csv.port.invalid:" + value);
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("error.csv.port.invalid:" + value);
        }
        return port;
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
