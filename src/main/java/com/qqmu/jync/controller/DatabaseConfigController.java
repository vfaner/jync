package com.qqmu.jync.controller;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.stereotype.Controller;
import org.springframework.util.StringUtils;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.dto.DatabaseConfigForm;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseCategory;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.bulk.BulkConnectionCsvService;
import com.qqmu.jync.service.bulk.BulkImportResult;
import com.qqmu.jync.service.connection.DriverPresence;

import lombok.extern.slf4j.Slf4j;

/** Server-rendered CRUD for database connections. */
@Controller
@RequestMapping("/databases")
@Slf4j
public class DatabaseConfigController {

    static final int PAGE_SIZE = 10;

    private final DatabaseConfigService service;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private BulkConnectionCsvService csvImport;
    /**
     * Optional so the hand-built controller tests keep their one-arg constructor: without the
     * policy no masking happens, which is exactly the FULL behaviour they were written for.
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.ConnectionDetailsPolicy connectionDetails;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.AdminAuditService audit;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private org.springframework.context.MessageSource messages;
    /**
     * Optional: a hand-built controller test passes only the config service. When present,
     * a saved/deleted connection drops the project page's short-lived source-object cache
     * (the cache is keyed by connection id + schema, so the next render redials instead of
     * serving the old catalog for up to 30 s).
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.ProjectService projectService;

    public DatabaseConfigController(DatabaseConfigService service) {
        this.service = service;
    }

    /** Masking state for the current caller, shared by the list and the reveal endpoint. */
    private boolean maskDetails() {
        return connectionDetails != null
                && connectionDetails.maskedFor(AccessGuard.current().role());
    }

    @GetMapping
    public String list(@RequestParam(defaultValue = "SOURCE") String view,
                       @RequestParam(required = false) String q,
                       @RequestParam(defaultValue = "0") int sourcePage,
                       @RequestParam(defaultValue = "0") int targetPage,
                       Model model) {
        ConnectionRole role = "TARGET".equalsIgnoreCase(view)
                ? ConnectionRole.TARGET : ConnectionRole.SOURCE;
        int page = role == ConnectionRole.TARGET ? targetPage : sourcePage;
        model.addAttribute("view", role.name());
        model.addAttribute("q", q == null ? "" : q.trim());
        model.addAttribute("connections", service.findPageByRole(role, q, page, PAGE_SIZE));
        model.addAttribute("sourceCount", service.countByRole(ConnectionRole.SOURCE));
        model.addAttribute("targetCount", service.countByRole(ConnectionRole.TARGET));
        model.addAttribute("sourcePage", sourcePage);
        model.addAttribute("targetPage", targetPage);
        model.addAttribute("maskDetails", maskDetails());
        // STRICT offers no reveal on the list at all: the edit form is the deliberate path.
        model.addAttribute("strictReveal", connectionDetails != null
                && connectionDetails.strictFor(AccessGuard.current().role()));
        return "database-configs";
    }

    /**
     * Reveals one masked endpoint to the current caller and records who looked.
     *
     * <p>A one-click POST in MASKED mode, plus the signed-in account's password in STRICT mode.
     * The value is flashed back to the list as a one-shot message rather than being re-rendered
     * into the row — the next page load is masked again, which is what makes the reveal
     * "temporary" instead of "off".
     */
    @PostMapping("/{id}/reveal")
    public String reveal(@PathVariable Long id, RedirectAttributes flash) {
        com.qqmu.jync.service.auth.AccessGuard guard = AccessGuard.current();
        DatabaseConfig config = service.findById(id).orElse(null);
        if (config == null) {
            flash.addFlashAttribute("error", "error.connection.missing");
            return "redirect:/databases";
        }
        guard.requireEditable(config.getOwnerUsername());
        String back = config.getRole() == ConnectionRole.TARGET
                ? "redirect:/databases?view=TARGET" : "redirect:/databases?view=SOURCE";
        if (connectionDetails == null || !connectionDetails.maskedFor(guard.role())) {
            return back;   // nothing is masked for this caller
        }
        if (connectionDetails.strictFor(guard.role())) {
            // No reveal on the list in STRICT mode; the button is not rendered, and a hand-made
            // POST is answered with the same silent redirect rather than an error loop.
            return back;
        }
        if (audit != null) {
            audit.record(com.qqmu.jync.model.AuditAction.CONNECTION_DETAILS_REVEAL,
                    com.qqmu.jync.service.audit.AuditDetail.of(
                            "audit.detail.connectionReveal", config.getName()));
        }
        String address = config.getHost() == null || config.getHost().isBlank() ? ""
                : config.getHost() + (config.getPort() == null ? "" : ":" + config.getPort());
        String notice = messages == null
                ? "msg.connection.revealed"
                : messages.getMessage("msg.connection.revealed",
                        new Object[]{config.getName(), address},
                        org.springframework.context.i18n.LocaleContextHolder.getLocale());
        flash.addFlashAttribute("message", notice);
        return back;
    }

    @GetMapping("/import/template")
    public ResponseEntity<byte[]> importTemplate() {
        byte[] body = ("\uFEFF"
                + BulkConnectionCsvService.header(LocaleContextHolder.getLocale()) + "\n"
                + "# " + BulkConnectionCsvService.EXAMPLE_ROW + "\n")
                .getBytes(StandardCharsets.UTF_8);
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_DISPOSITION, ContentDisposition.attachment()
                        .filename("jync-database-connections.csv", StandardCharsets.UTF_8)
                        .build().toString())
                .contentType(MediaType.parseMediaType("text/csv;charset=UTF-8"))
                .body(body);
    }

    @PostMapping("/import")
    public String importCsv(@RequestParam("file") MultipartFile file,
                            RedirectAttributes flash) {
        if (!AccessGuard.current().canWrite()) {
            throw new org.springframework.security.access.AccessDeniedException("error.forbidden");
        }
        try {
            BulkImportResult result = csvImport.importCsv(file.getInputStream(),
                    AccessGuard.current());
            flash.addFlashAttribute("importReport", result);
            flash.addFlashAttribute("message", "msg.csv.imported");
        } catch (IOException | RuntimeException e) {
            flash.addFlashAttribute("error", e.getMessage() == null
                    ? "error.csv.import" : e.getMessage());
        }
        return "redirect:/databases";
    }

    @GetMapping("/new")
    public String createForm(@RequestParam(required = false) ConnectionRole role, Model model) {
        DatabaseConfig config = new DatabaseConfig();
        config.setType(DatabaseType.MYSQL);
        config.setRole(role != null ? role : ConnectionRole.SOURCE);
        config.setHost("localhost");
        config.setPort(DatabaseType.MYSQL.getDefaultPort());
        model.addAttribute("config", config);
        model.addAttribute("typeGroups", DatabaseCategory.values());
        model.addAttribute("families", FAMILIES);
        addDriverCardAttributes(model, config);
        return "database-config-form";
    }

    @GetMapping("/{id}/edit")
    public String editForm(@PathVariable Long id, Model model, RedirectAttributes flash) {
        return service.findById(id).map(config -> {
            AccessGuard.current().requireEditable(config.getOwnerUsername());
            model.addAttribute("config", config);
            model.addAttribute("typeGroups", DatabaseCategory.values());
            model.addAttribute("families", FAMILIES);
            addDriverCardAttributes(model, config);
            return "database-config-form";
        }).orElseGet(() -> {
            flash.addFlashAttribute("error", "error.connection.missing");
            return "redirect:/databases";
        });
    }

    /**
     * Families offered for a CUSTOM connection, GENERIC first: an unset family must display as
     * generic (a browser preselects the first option), which is also how it resolves at sync
     * time, so opening the form and saving without touching it changes no behaviour.
     */
    private static final List<DatabaseType.DialectFamily> FAMILIES = List.of(
            DatabaseType.DialectFamily.GENERIC,
            DatabaseType.DialectFamily.ORACLE,
            DatabaseType.DialectFamily.MYSQL,
            DatabaseType.DialectFamily.POSTGRES,
            DatabaseType.DialectFamily.SQLSERVER,
            DatabaseType.DialectFamily.DB2,
            DatabaseType.DialectFamily.HANA);

    private static void addDriverCardAttributes(Model model, DatabaseConfig config) {
        model.addAttribute("mongoNative", config.getType() == DatabaseType.MONGODB_NATIVE);
        model.addAttribute("driverCardAvailable", driverCardAvailable(config.getType()));
        model.addAttribute("driverCardRequired", driverCardRequired(config.getType()));
        model.addAttribute("driverCardEnabled", driverCardEnabled(config));
        // 探测/保存自定义 jar 都会在服务进程里加载它，只有管理员可以；表单仍允许查看
        // 已有配置，但非管理员不再拿到一个点了必然 400 的「探测」按钮。
        model.addAttribute("customJarAdminOnly", !AccessGuard.current().isAdmin());
        // 首屏就给出该预设的推荐 jar;切换类型时 app.js 用 type-defaults 的同名字段更新。
        model.addAttribute("driverJarHint",
                config.getType() == null ? null : config.getType().driverJarHint());
    }

    /**
     * The driver card exists for CUSTOM and for commercial / 信创 presets; a standard product
     * (MySQL, PostgreSQL, Oracle, ...) never shows it. A preset whose driver is not on the
     * classpath keeps the card regardless: without a jar it cannot connect at all. A native
     * MongoDB connection always shows it, but only its URI field.
     */
    private static boolean driverCardAvailable(DatabaseType type) {
        if (type == DatabaseType.MONGODB_NATIVE) {
            return true;
        }
        if (type == null || type == DatabaseType.CUSTOM || type.supportsVendorDriver()) {
            return true;
        }
        return !DriverPresence.isPresent(type.getDriverClassName());
    }

    /**
     * Types that cannot connect without a user-supplied driver: CUSTOM (no preset at all) and
     * presets whose driver class is not on the classpath (GBase, Oscar, Huawei GaussDB, ...).
     * Their card is required and open on the first paint, with no switch. A native MongoDB
     * connection has its driver bundled, so nothing is required.
     */
    private static boolean driverCardRequired(DatabaseType type) {
        if (type == DatabaseType.MONGODB_NATIVE) {
            return false;
        }
        if (type == null || type == DatabaseType.CUSTOM) {
            return true;
        }
        return !DriverPresence.isPresent(type.getDriverClassName());
    }

    /**
     * A bundled-driver preset (GoldenDB, TiDB, MySQL, ...) keeps the override controls locked
     * until the form's vendor-driver switch is on. A saved override of any of the three fields
     * must reopen them, otherwise an edit page would show the stored values but refuse to
     * submit them — silently switching the connection back to the bundled driver.
     */
    private static boolean driverCardEnabled(DatabaseConfig config) {
        // Native MongoDB: the URI is always editable, there is no switch to open the card.
        if (config.getType() == DatabaseType.MONGODB_NATIVE) {
            return true;
        }
        return driverCardRequired(config.getType())
                || StringUtils.hasText(config.getCustomUrl())
                || StringUtils.hasText(config.getCustomDriver())
                || StringUtils.hasText(config.getCustomJarPath());
    }

    @PostMapping("/save")
    public String save(@ModelAttribute DatabaseConfigForm form,
                       @RequestParam(required = false) String rawPassword,
                       @RequestParam(required = false) String rawMinerPassword,
                       RedirectAttributes flash) {
        try {
            DatabaseConfig saved = service.save(form.toEntity(), rawPassword,
                    rawMinerPassword, AccessGuard.current());
            if (projectService != null && form.getId() != null) {
                projectService.evictSourceObjects(form.getId());
                projectService.evictAllAdvisory();
            }
            flash.addFlashAttribute("message", "msg.connection.saved");
            // Soft guardrail: a pool smaller than the tasks' parallelism only wastes worker
            // seats, it never fails a load — say so, but never block the save.
            if (projectService != null && messages != null) {
                ProjectService.PoolAdvice advice =
                        projectService.poolAdviceForConnection(saved);
                if (advice != null) {
                    java.util.Locale locale =
                            org.springframework.context.i18n.LocaleContextHolder.getLocale();
                    String roleKey = advice.shared() ? "db.role.both"
                            : saved.getRole() == ConnectionRole.TARGET
                                    ? "db.role.target" : "db.role.source";
                    flash.addFlashAttribute("warning", messages.getMessage(
                            advice.shared() ? "warn.pool.shared" : "warn.pool.separate",
                            new Object[]{saved.getName() == null ? "-" : saved.getName(),
                                    messages.getMessage(roleKey, null, locale),
                                    advice.currentPool(), advice.parallelism(),
                                    advice.recommendedPool()},
                            locale));
                }
            }
            // Land on the tab the new/edited row lives in; the list defaults to SOURCE.
            return form.getRole() == ConnectionRole.TARGET
                    ? "redirect:/databases?view=TARGET" : "redirect:/databases?view=SOURCE";
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
            // Send the user back to the form rather than losing their input to a list page.
            return form.getId() != null
                    ? "redirect:/databases/" + form.getId() + "/edit"
                    : "redirect:/databases/new"
                            + (form.getRole() == null ? "" : "?role=" + form.getRole().name());
        }
    }

    @PostMapping("/{id}/delete")
    public String delete(@PathVariable Long id, RedirectAttributes flash) {
        ConnectionRole role = service.findById(id).map(DatabaseConfig::getRole)
                .orElse(ConnectionRole.SOURCE);
        try {
            service.delete(id, AccessGuard.current());
            if (projectService != null) {
                projectService.evictSourceObjects(id);
                projectService.evictAllAdvisory();
            }
            flash.addFlashAttribute("message", "msg.connection.deleted");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return role == ConnectionRole.TARGET
                ? "redirect:/databases?view=TARGET" : "redirect:/databases?view=SOURCE";
    }
}
