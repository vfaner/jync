package com.qqmu.jync.controller.api;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.qqmu.jync.dto.DatabaseConfigForm;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.cdc.CdcProbeResult;
import com.qqmu.jync.service.connection.ConnectionTestService;
import com.qqmu.jync.service.connection.DatabaseHealthService;
import com.qqmu.jync.service.connection.DriverLoader;
import com.qqmu.jync.service.connection.DriverPresence;
import com.qqmu.jync.service.metadata.ConnectionCatalogService;

/** REST endpoints for connection testing and driver discovery. */
@RestController
@RequestMapping("/api/databases")
public class DatabaseApiController {

    /** Upper bound on one health request, so a crafted id list cannot become a scan. */
    private static final int MAX_HEALTH_IDS = 40;

    private final DatabaseConfigService service;
    private final DriverLoader driverLoader;
    private final DatabaseHealthService healthService;
    private final ConnectionCatalogService catalogService;

    public DatabaseApiController(DatabaseConfigService service, DriverLoader driverLoader,
                                 DatabaseHealthService healthService,
                                 ConnectionCatalogService catalogService) {
        this.service = service;
        this.driverLoader = driverLoader;
        this.healthService = healthService;
        this.catalogService = catalogService;
    }

    /**
     * Health dots for the rows currently on the connections page.
     *
     * <p>Takes ids rather than checking everything: the page shows ten rows at a time, and
     * opening it must not dial every database the installation knows about. Unknown ids are
     * skipped — a row deleted in another tab is not an error.
     */
    @GetMapping("/health")
    public ResponseEntity<List<Map<String, Object>>> health(
            @RequestParam(defaultValue = "") String ids,
            @RequestParam(defaultValue = "false") boolean refresh) {
        List<DatabaseConfig> configs = new ArrayList<>();
        AccessGuard guard = AccessGuard.current();
        for (Long id : parseIds(ids)) {
            service.findById(id).ifPresent(config -> {
                // Every listed connection must be the caller's: one foreign id in the list
                // would probe a database this account may not see.
                guard.requireEditable(config.getOwnerUsername());
                configs.add(config);
            });
        }
        List<Map<String, Object>> body = new ArrayList<>();
        if (configs.isEmpty()) {
            // Nothing listed, nothing to dial: an empty page must not start a health service
            // round trip just to be told so.
            return ResponseEntity.ok(body);
        }
        for (DatabaseHealthService.Health health : healthService.check(configs, refresh)) {
            if (health == null) {
                continue;
            }
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", health.id());
            item.put("ok", health.ok());
            item.put("elapsedMs", health.elapsedMs());
            if (health.message() != null) {
                item.put("message", health.message());
            }
            body.add(item);
        }
        return ResponseEntity.ok(body);
    }

    private static List<Long> parseIds(String raw) {
        List<Long> ids = new ArrayList<>();
        if (raw == null || raw.isEmpty()) {
            return ids;
        }
        for (String part : raw.split(",")) {
            if (ids.size() >= MAX_HEALTH_IDS) {
                break;
            }
            String trimmed = part.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            try {
                Long id = Long.valueOf(trimmed);
                if (!ids.contains(id)) {
                    ids.add(id);
                }
            } catch (NumberFormatException ignored) {
                // A stale or hand-edited query string is not worth an error page.
            }
        }
        return ids;
    }

    /** Tests a saved connection. */
    @PostMapping("/{id}/test")
    public ResponseEntity<Map<String, Object>> test(@PathVariable Long id) {
        DatabaseConfig config = service.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.connection.not.found"));
        AccessGuard.current().requireEditable(config.getOwnerUsername());
        return ResponseEntity.ok(describe(service.test(id)));
    }

    /**
     * Tests connection settings that have not been saved yet.
     *
     * <p>Lets the user validate a custom driver's jar path and class name before committing,
     * which is where most custom-database setup mistakes happen.
     */
    @PostMapping("/test")
    public ResponseEntity<Map<String, Object>> testTransient(
            @ModelAttribute DatabaseConfigForm form,
            @RequestParam(required = false) String rawPassword,
            @RequestParam(required = false) String rawMinerPassword) {
        DatabaseConfig config = form.toEntity();
        // The form posts both secrets; a blank one means "keep the stored value".
        Map<String, Object> body =
                describe(service.testTransient(config, rawPassword, rawMinerPassword,
                        AccessGuard.current()));
        body.put("jdbcUrl", service.previewUrl(config));
        return ResponseEntity.ok(body);
    }

    /** Driver class names advertised inside a jar, so the user need not know them. */
    @GetMapping("/discover-drivers")
    public ResponseEntity<Map<String, Object>> discoverDrivers(@RequestParam String jarPath) {
        // Opens caller-named filesystem paths and loads their classes: administrator only.
        if (!com.qqmu.jync.service.auth.AccessGuard.current().isAdmin()) {
            throw new IllegalArgumentException("error.connection.driver.adminOnly");
        }
        List<String> drivers = driverLoader.discoverDriverClasses(jarPath);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("success", true);
        body.put("drivers", drivers);
        if (drivers.isEmpty()) {
            // A jar without the service descriptor is still usable; the class must be typed in.
            body.put("message", "msg.no.drivers.declared");
        }
        return ResponseEntity.ok(body);
    }

    /**
     * Tables of one saved connection, for the ETL form's target-table picker.
     *
     * <p>Advisory by design: the form still accepts a hand-typed name (ETL creates missing
     * tables), so an unknown or unreachable connection answers 200 with {@code success=false}
     * and a message key instead of an HTTP error.
     */
    @GetMapping("/{id}/tables")
    public ResponseEntity<Map<String, Object>> tables(@PathVariable Long id) {
        service.findById(id).ifPresent(config ->
                AccessGuard.current().requireEditable(config.getOwnerUsername()));
        Map<String, Object> body = new LinkedHashMap<>();
        try {
            ConnectionCatalogService.Tables tables = catalogService.listTables(id);
            body.put("success", true);
            body.put("schema", tables.schema());
            body.put("count", tables.tables().size());
            body.put("tables", tables.tables());
            body.put("views", tables.views());
            List<Map<String, String>> objects = new ArrayList<>();
            for (ConnectionCatalogService.CatalogObject object : tables.objects()) {
                Map<String, String> entry = new LinkedHashMap<>();
                entry.put("name", object.name());
                entry.put("type", object.type());
                objects.add(entry);
            }
            body.put("objects", objects);
        } catch (IllegalArgumentException | IllegalStateException e) {
            body.put("success", false);
            body.put("message", e.getMessage());
        }
        return ResponseEntity.ok(body);
    }

    /** Default port and URL template for a database type, to prefill the form. */
    @GetMapping("/type-defaults")
    public ResponseEntity<Map<String, Object>> typeDefaults(@RequestParam String type) {
        DatabaseType dbType = DatabaseType.fromName(type);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("success", true);
        body.put("type", dbType.name());
        body.put("defaultPort", dbType.getDefaultPort());
        // SQL Server 命名实例没有固定端口：表单据此把端口留空，而不是自动填 1433。
        body.put("portOptional", dbType.allowsBlankPort());
        body.put("driverClass", dbType.getDriverClassName());
        body.put("urlTemplate", dbType.getUrlTemplate());
        body.put("custom", dbType.isCustom());
        // CUSTOM has no driver class of its own, so it is never "bundled".
        body.put("bundled", DriverPresence.isPresent(dbType.getDriverClassName()));
        // 商业信创预设才提供厂商 URL / jar / 驱动类覆盖;标准产品与 CUSTOM 不借此字段
        body.put("vendorDriver", dbType.supportsVendorDriver());
        // 原生 MongoDB 只有 URI 可填:表单隐藏 jar/驱动类,也不显示厂商驱动开关。
        body.put("nativeMongo", dbType == DatabaseType.MONGODB_NATIVE);
        body.put("jdbc", dbType.hasJdbcDriver());
        // 外部驱动预设给出厂商实际发布的包名(带动词后缀与实测版本),内置驱动不写该键。
        String jarHint = dbType.driverJarHint();
        if (jarHint != null) {
            body.put("jarHint", jarHint);
        }

        return ResponseEntity.ok(body);
    }

    private Map<String, Object> describe(ConnectionTestService.TestResult result) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("success", result.isSuccess());
        body.put("message", result.getMessage());
        body.put("productInfo", result.getProductInfo());
        body.put("driverInfo", result.getDriverInfo());
        body.put("catalog", result.getCatalog());
        body.put("schema", result.getSchema());
        body.put("elapsedMs", result.getElapsedMs());
        // CDC 探测结果仅 MySQL 源库存在;缺席时不写键,前端按无此区块渲染
        if (result.getCdcChecks() != null) {
            List<Map<String, Object>> checks = new ArrayList<>();
            for (CdcProbeResult.Check check : result.getCdcChecks()) {
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("name", check.getName());
                item.put("passed", check.isPassed());
                item.put("detail", check.getDetail());
                checks.add(item);
            }
            body.put("cdcChecks", checks);
        }
        return body;
    }
}
