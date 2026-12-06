package com.qqmu.jync.service.bulk;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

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

    private static final int MAX_ROWS = 5000;

    private final DatabaseConfigService connections;

    public BulkConnectionCsvService(DatabaseConfigService connections) {
        this.connections = connections;
    }

    public BulkImportResult importCsv(InputStream input, AccessGuard actor) throws IOException {
        CsvRows csv = CsvRows.parse(input);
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
        try {
            return Integer.valueOf(value.trim());
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("error.csv.port.invalid:" + value);
        }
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
