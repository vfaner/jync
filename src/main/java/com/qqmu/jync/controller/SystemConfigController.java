package com.qqmu.jync.controller;

import java.util.Optional;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.audit.AuditDetail;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.settings.AiAvailability;
import com.qqmu.jync.service.settings.RequireHttpsResolver;
import com.qqmu.jync.service.settings.SystemSettingKey;
import com.qqmu.jync.service.settings.SystemSettingService;
import com.qqmu.jync.service.settings.UpdateCheckResolver;
import com.qqmu.jync.service.tls.TlsCertificateService;
import com.qqmu.jync.service.tls.TlsPageState;
import com.qqmu.jync.util.AuditOrigin;
import com.qqmu.jync.util.ClientIpResolver;
import com.qqmu.jync.util.HttpsSupport;

/**
 * The administrator's 系统配置 page: configuration package, diagnostics bundle and transport
 * security.
 *
 * <p>Every card here is an action. Read-only facts about the running instance — including which
 * metadata database is in use — live on 系统信息.
 */
@Controller
public class SystemConfigController {

    /** Matches the multipart limit; the service enforces it again after decryption. */
    static final long PACKAGE_MAX_BYTES = 20L * 1024 * 1024;

    private final RequireHttpsResolver requireHttps;
    private final UpdateCheckResolver updateCheck;
    private final SystemSettingService settings;
    private final AdminAuditService audit;
    private final TlsCertificateService tls;
    private final AiAvailability aiAvailability;
    private final com.qqmu.jync.service.settings.ConnectionDetailsPolicy connectionDetails;
    /** Optional so the WebMvcTest slice keeps working; absent reads as the default suite. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.config.SyncProperties syncProperties;
    /** 运行时可切换的加密套件；缺席时按 yml 的 sync.crypto-suite 展示。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.CryptoSuiteResolver cryptoSuiteResolver;
    /** 安全加固页签的参数（口令、会话、审计链、日志外送、MFA）。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.SecurityPolicyService securityPolicy;
    /** 钉钉机器人接入设置（页面存储，回落 sync.ai.bridge.*）；可选以保持切片测试。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.ai.bridge.AiBridgeSettings aiBridgeSettings;
    /** 飞书机器人接入设置（页面存储，回落 sync.ai.bridge.feishu.*）。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.ai.bridge.FeishuBridgeSettings feishuBridgeSettings;
    /** 运行时性能参数（已在白名单内，保存后无需重启）；可选以保持切片测试。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.SystemTuningService systemTuning;

    public SystemConfigController(RequireHttpsResolver requireHttps,
                                  UpdateCheckResolver updateCheck,
                                  SystemSettingService settings,
                                  AdminAuditService audit,
                                  TlsCertificateService tls,
                                  AiAvailability aiAvailability,
                                  com.qqmu.jync.service.settings.ConnectionDetailsPolicy
                                          connectionDetails) {
        this.requireHttps = requireHttps;
        this.updateCheck = updateCheck;
        this.settings = settings;
        this.audit = audit;
        this.tls = tls;
        this.aiAvailability = aiAvailability;
        this.connectionDetails = connectionDetails;
    }

    @GetMapping("/system-config")
    public String form(Model model, HttpServletRequest request) {
        RequireHttpsResolver.Effective https = requireHttps.effective();
        model.addAttribute("httpsRequired", https.required());
        model.addAttribute("httpsSource", https.source().name());
        model.addAttribute("httpsConfigControlled", requireHttps.isConfigControlled());
        model.addAttribute("requestSecure", HttpsSupport.isSecure(request));
        model.addAttribute("requestLoopback", ClientIpResolver.isLoopback(request.getRemoteAddr()));
        model.addAttribute("packageMaxBytes", PACKAGE_MAX_BYTES);
        TlsPageState tlsState = tls.pageState();
        model.addAttribute("tls", tlsState);
        model.addAttribute("tlsMaxBytes", TlsCertificateService.MAX_BYTES);
        // 强制 HTTPS 只有在确实存在一条 HTTPS 通路时才开得了：应用内证书已在服务，
        // 或当前请求本身就是 HTTPS（反代终止 TLS）。否则开启后除回环外全部 403。
        model.addAttribute("httpsEnableBlocked", !httpsAvailable(tlsState, request));
        model.addAttribute("httpsBlockedKey", httpsBlockedKey(tlsState));
        model.addAttribute("updateCheck", updateCheck.effective());
        model.addAttribute("updateCheckConfigControlled", updateCheck.isConfigControlled());
        model.addAttribute("aiEnabled", aiAvailability.isEnabled());
        model.addAttribute("aiHardDisabled", aiAvailability.isHardDisabled());
        model.addAttribute("workflowHttpEnabled",
                settings.getBoolean(SystemSettingKey.ETL_WORKFLOW_HTTP_ENABLED, true));
        model.addAttribute("workflowScriptEnabled",
                settings.getBoolean(SystemSettingKey.ETL_WORKFLOW_SCRIPT_ENABLED, true));
        if (aiBridgeSettings != null) {
            model.addAttribute("bridgeEnabled", aiBridgeSettings.enabled());
            model.addAttribute("bridgeAppKey", aiBridgeSettings.appKey());
            model.addAttribute("bridgeSecretDisplay", aiBridgeSettings.secretDisplay());
            model.addAttribute("bridgeAllowed", aiBridgeSettings.allowedConversations());
            model.addAttribute("bridgeRate", aiBridgeSettings.rateLimitPerMinute());
        } else {
            model.addAttribute("bridgeEnabled", false);
            model.addAttribute("bridgeAppKey", "");
            model.addAttribute("bridgeSecretDisplay", "");
            model.addAttribute("bridgeAllowed", "");
            model.addAttribute("bridgeRate", 6);
        }
        if (feishuBridgeSettings != null) {
            model.addAttribute("feishuBridgeEnabled", feishuBridgeSettings.enabled());
            model.addAttribute("feishuBridgeAppId", feishuBridgeSettings.appId());
            model.addAttribute("feishuBridgeAppSecretDisplay",
                    feishuBridgeSettings.appSecretDisplay());
            model.addAttribute("feishuBridgeVerificationTokenDisplay",
                    feishuBridgeSettings.verificationTokenDisplay());
            model.addAttribute("feishuBridgeEncryptKeyDisplay",
                    feishuBridgeSettings.encryptKeyDisplay());
            model.addAttribute("feishuBridgeAllowed",
                    feishuBridgeSettings.allowedConversations());
            model.addAttribute("feishuBridgeRate",
                    feishuBridgeSettings.rateLimitPerMinute());
        } else {
            model.addAttribute("feishuBridgeEnabled", false);
            model.addAttribute("feishuBridgeAppId", "");
            model.addAttribute("feishuBridgeAppSecretDisplay", "");
            model.addAttribute("feishuBridgeVerificationTokenDisplay", "");
            model.addAttribute("feishuBridgeEncryptKeyDisplay", "");
            model.addAttribute("feishuBridgeAllowed", "");
            model.addAttribute("feishuBridgeRate", 6);
        }
        model.addAttribute("connectionDetailsLevel", connectionDetails.level().name());
        model.addAttribute("cryptoSuite", cryptoSuiteResolver != null
                ? (cryptoSuiteResolver.gm() ? "gm" : "default")
                : (syncProperties == null ? "default" : syncProperties.getCryptoSuite()));
        com.qqmu.jync.service.settings.SecurityPolicyService.Policy policy =
                securityPolicy == null ? null : securityPolicy.policy();
        model.addAttribute("securityPolicy", policy);
        model.addAttribute("baselineChecks", baselineChecks(policy, https, request));
        if (systemTuning != null) {
            var tuningItems = systemTuning.items();
            model.addAttribute("tuningItems", tuningItems);
            java.util.Map<String, java.util.List<com.qqmu.jync.service.settings.SystemTuningService.Item>>
                    tuningGroups = new java.util.LinkedHashMap<>();
            for (var item : tuningItems) {
                tuningGroups.computeIfAbsent(tuningGroup(item.key()),
                        ignored -> new java.util.ArrayList<>()).add(item);
            }
            model.addAttribute("tuningGroups", tuningGroups);
            model.addAttribute("tuningTargetOverrides", systemTuning.targetOverrides());
            model.addAttribute("tuningOverriddenCount",
                    tuningItems.stream().filter(
                            com.qqmu.jync.service.settings.SystemTuningService.Item::overridden)
                            .count());
        }
        model.addAttribute("tuningTargetTypes",
                java.util.Arrays.stream(com.qqmu.jync.model.DatabaseType.values())
                        .map(Enum::name).toList());
        return "system-config";
    }

    private static String tuningGroup(String key) {
        if (key == null) {
            return "core";
        }
        if (key.contains("incremental") || key.startsWith("sync.structure-interval")) {
            return "incremental";
        }
        if (key.startsWith("sync.small-table-fast-path")
                || key.startsWith("sync.same-instance-chunk")
                || key.startsWith("sync.bulk-merge")) {
            return "fullLoad";
        }
        if (key.startsWith("sync.etl.")) {
            return "etl";
        }
        if (key.startsWith("sync.cdc.")) {
            return "cdc";
        }
        if (key.contains("pool") || key.contains("fanout")) {
            return "pool";
        }
        return "core";
    }

    /**
     * Saves one whitelisted runtime performance parameter. An empty value clears the stored
     * override and returns to the application.yml base. The change applies to the live
     * properties bean immediately and is audited with its old and new values.
     */
    @PostMapping("/system-config/tuning")
    public String saveTuning(@RequestParam String key,
                             @RequestParam(required = false) String value,
                             HttpServletRequest request,
                             RedirectAttributes flash) {
        if (systemTuning == null) {
            flash.addFlashAttribute("error", "error.systemConfig.setting.invalid");
            return "redirect:/system-config";
        }
        try {
            AccessGuard actor = AccessGuard.current();
            var changes = value == null || value.isBlank()
                    ? systemTuning.preview(java.util.Map.of(), java.util.List.of(key))
                    : systemTuning.preview(java.util.Map.of(key, value), java.util.List.of());
            if (value == null || value.isBlank()) {
                systemTuning.apply(java.util.Map.of(), java.util.List.of(key), actor);
            } else {
                systemTuning.apply(java.util.Map.of(key, value), java.util.List.of(), actor);
            }
            for (var change : changes) {
                audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                        AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                                change.key(), change.before(), change.after()));
            }
            flash.addFlashAttribute("message", "msg.systemConfig.tuning.saved");
        } catch (IllegalArgumentException | IllegalStateException
                 | org.springframework.security.access.AccessDeniedException e) {
            flash.addFlashAttribute("error", e.getMessage() == null
                    ? "error.systemConfig.setting.invalid" : e.getMessage());
        }
        return "redirect:/system-config";
    }

    /** Clears every runtime performance override in one action and audits each reset. */
    @PostMapping("/system-config/tuning/reset")
    public String resetTuning(HttpServletRequest request, RedirectAttributes flash) {
        if (systemTuning == null) {
            flash.addFlashAttribute("error", "error.systemConfig.setting.invalid");
            return "redirect:/system-config";
        }
        try {
            var changes = systemTuning.resetAll(AccessGuard.current());
            for (var change : changes) {
                audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                        AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                                change.key(), change.before(), change.after()));
            }
            flash.addFlashAttribute("message", changes.isEmpty()
                    ? "msg.systemConfig.tuning.resetNone" : "msg.systemConfig.tuning.resetAllDone");
        } catch (IllegalArgumentException | IllegalStateException
                 | org.springframework.security.access.AccessDeniedException e) {
            flash.addFlashAttribute("error", e.getMessage() == null
                    ? "error.systemConfig.setting.invalid" : e.getMessage());
        }
        return "redirect:/system-config";
    }

    /** Saves or clears one per-target incremental threshold override. */
    @PostMapping("/system-config/tuning-target")
    public String saveTuningTarget(@RequestParam String kind,
                                   @RequestParam String databaseType,
                                   @RequestParam(required = false) String value,
                                   HttpServletRequest request,
                                   RedirectAttributes flash) {
        if (systemTuning == null) {
            flash.addFlashAttribute("error", "error.systemConfig.setting.invalid");
            return "redirect:/system-config";
        }
        try {
            var change = systemTuning.applyTarget(kind, databaseType, value,
                    AccessGuard.current());
            audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                    AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                            change.key(), change.before(), change.after()));
            flash.addFlashAttribute("message", "msg.systemConfig.tuning.saved");
        } catch (IllegalArgumentException | IllegalStateException
                 | org.springframework.security.access.AccessDeniedException e) {
            flash.addFlashAttribute("error", e.getMessage() == null
                    ? "error.systemConfig.setting.invalid" : e.getMessage());
        }
        return "redirect:/system-config";
    }

    /**
     * Saves the storage-crypto suite (default / gm). Takes effect on the next write: the
     * resolvers cache for a few seconds and are invalidated by the settings revision, so no
     * restart is needed. Existing ciphertext keeps decrypting (prefix tells the algorithm),
     * and API tokens are verified against both digests.
     */
    @PostMapping("/system-config/crypto-suite")
    public String saveCryptoSuite(@RequestParam(required = false) String suite,
                                  HttpServletRequest request,
                                  RedirectAttributes flash) {
        String normalized = suite == null ? "" : suite.trim().toLowerCase(
                java.util.Locale.ROOT);
        if (!java.util.Set.of("default", "gm").contains(normalized)) {
            flash.addFlashAttribute("error", "error.systemConfig.setting.invalid");
            return "redirect:/system-config";
        }
        Optional<String> previous = settings.find(SystemSettingKey.SECURITY_CRYPTO_SUITE);
        settings.putValue(SystemSettingKey.SECURITY_CRYPTO_SUITE.key(), normalized);
        audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                        SystemSettingKey.SECURITY_CRYPTO_SUITE.key(),
                        previous.orElse(""), normalized));
        flash.addFlashAttribute("message", "msg.systemConfig.cryptoSuite.saved");
        return "redirect:/system-config";
    }

    /** 口令策略：长度、复杂度、轮换天数、历史个数；默认值等于旧行为。 */
    @PostMapping("/system-config/password-policy")
    public String savePasswordPolicy(@RequestParam(defaultValue = "6") int minLength,
                                     @RequestParam(defaultValue = "false") boolean complexity,
                                     @RequestParam(defaultValue = "0") int rotationDays,
                                     @RequestParam(defaultValue = "0") int history,
                                     HttpServletRequest request, RedirectAttributes flash) {
        if (minLength < 6 || minLength > 64 || rotationDays < 0 || rotationDays > 365
                || history < 0 || history > 24) {
            flash.addFlashAttribute("error", "error.systemConfig.setting.invalid");
            return "redirect:/system-config";
        }
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_MIN_LENGTH,
                String.valueOf(minLength), request);
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_COMPLEXITY,
                String.valueOf(complexity), request);
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_ROTATION_DAYS,
                String.valueOf(rotationDays), request);
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_HISTORY,
                String.valueOf(history), request);
        flash.addFlashAttribute("message", "msg.systemConfig.security.saved");
        return "redirect:/system-config";
    }

    /** 会话并发上限与双因素策略。 */
    @PostMapping("/system-config/session-policy")
    public String saveSessionPolicy(@RequestParam(defaultValue = "0") int maxSessions,
                                    @RequestParam(defaultValue = "off") String mfa,
                                    HttpServletRequest request, RedirectAttributes flash) {
        String normalizedMfa = mfa == null ? "off" : mfa.trim().toLowerCase(java.util.Locale.ROOT);
        if (maxSessions < 0 || maxSessions > 100
                || !java.util.Set.of("off", "optional", "required").contains(normalizedMfa)) {
            flash.addFlashAttribute("error", "error.systemConfig.setting.invalid");
            return "redirect:/system-config";
        }
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_MAX_SESSIONS,
                String.valueOf(maxSessions), request);
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_MFA,
                normalizedMfa, request);
        flash.addFlashAttribute("message", "msg.systemConfig.security.saved");
        return "redirect:/system-config";
    }

    /** 审计哈希链开关。 */
    @PostMapping("/system-config/audit-chain")
    public String saveAuditChain(@RequestParam(defaultValue = "false") boolean enabled,
                                 HttpServletRequest request, RedirectAttributes flash) {
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_AUDIT_CHAIN,
                String.valueOf(enabled), request);
        flash.addFlashAttribute("message", "msg.systemConfig.security.saved");
        return "redirect:/system-config";
    }

    /** 校验最近 500 条审计记录的哈希链。 */
    @PostMapping("/system-config/audit-verify")
    public String verifyAuditChain(RedirectAttributes flash) {
        com.qqmu.jync.service.AdminAuditService.ChainCheck check = audit.verifyChain(500);
        if (check.ok() && check.checked() == 0) {
            // A vacuous pass: with the chain off (or right after enabling) not one hashed
            // row exists, and an empty loop verifies nothing — reporting 「校验通过」 there
            // is the false reassurance users flagged.
            flash.addFlashAttribute("warning", "msg.systemConfig.auditChainNothing");
        } else {
            flash.addFlashAttribute(check.ok() ? "message" : "error", check.ok()
                    ? "msg.systemConfig.auditChainVerified"
                    : "error.systemConfig.auditChainBroken");
        }
        return "redirect:/system-config";
    }

    /** 审计日志外送（syslog UDP/TCP 或 HTTP JSON）。 */
    @PostMapping("/system-config/audit-forward")
    public String saveAuditForward(@RequestParam(defaultValue = "false") boolean enabled,
                                   @RequestParam(required = false) String target,
                                   @RequestParam(defaultValue = "udp") String protocol,
                                   HttpServletRequest request, RedirectAttributes flash) {
        String normalizedProtocol = protocol == null ? "udp"
                : protocol.trim().toLowerCase(java.util.Locale.ROOT);
        String cleanTarget = target == null ? "" : target.trim();
        if (!java.util.Set.of("udp", "tcp", "http").contains(normalizedProtocol)
                || cleanTarget.length() > 512
                || (enabled && !validForwardTarget(normalizedProtocol, cleanTarget))) {
            flash.addFlashAttribute("error", "error.systemConfig.setting.invalid");
            return "redirect:/system-config";
        }
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_FORWARD,
                String.valueOf(enabled), request);
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_FORWARD_TARGET,
                cleanTarget, request);
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_FORWARD_PROTOCOL,
                normalizedProtocol, request);
        flash.addFlashAttribute("message", "msg.systemConfig.security.saved");
        return "redirect:/system-config";
    }

    /**
     * 一键套用等保三级推荐基线：更严的口令策略、单会话、审计哈希链、连接信息脱敏。
     * 双因素与外送不强制（前者需要用户逐个注册，后者需要运维提供接收端）。
     */
    @PostMapping("/system-config/security-baseline")
    public String applyBaseline(HttpServletRequest request, RedirectAttributes flash) {
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_MIN_LENGTH,
                "8", request);
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_COMPLEXITY,
                "true", request);
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_ROTATION_DAYS,
                "90", request);
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_HISTORY,
                "5", request);
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_MAX_SESSIONS,
                "1", request);
        saveSecurityValue(com.qqmu.jync.service.settings.SecurityPolicyService.KEY_AUDIT_CHAIN,
                "true", request);
        saveSecurityValue(SystemSettingKey.SECURITY_CONNECTION_DETAILS.key(), "masked", request);
        flash.addFlashAttribute("message", "msg.systemConfig.security.baselineApplied");
        return "redirect:/system-config";
    }

    /** Rejects targets that can never be delivered, instead of silently dropping every event. */
    static boolean validForwardTarget(String protocol, String target) {
        if (target == null || target.isBlank()) {
            return false;
        }
        if ("http".equals(protocol)) {
            try {
                java.net.URI uri = new java.net.URI(target);
                String scheme = uri.getScheme();
                int port = uri.getPort();
                return ("http".equalsIgnoreCase(scheme)
                        || "https".equalsIgnoreCase(scheme))
                        && uri.getHost() != null && !uri.getHost().isBlank()
                        && (port == -1 || (port >= 1 && port <= 65535));
            } catch (java.net.URISyntaxException e) {
                return false;
            }
        }
        String host;
        String port;
        if (target.startsWith("[")) {
            int close = target.indexOf(']');
            if (close < 2 || close + 1 >= target.length()
                    || target.charAt(close + 1) != ':') {
                return false;
            }
            host = target.substring(1, close);
            port = target.substring(close + 2);
        } else {
            int colon = target.lastIndexOf(':');
            if (colon <= 0 || colon == target.length() - 1) {
                return false;
            }
            host = target.substring(0, colon);
            port = target.substring(colon + 1);
        }
        if (host.isBlank() || host.chars().anyMatch(Character::isWhitespace)
                || !port.chars().allMatch(Character::isDigit)) {
            return false;
        }
        try {
            int value = Integer.parseInt(port);
            return value >= 1 && value <= 65535;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private void saveSecurityValue(String key, String value, HttpServletRequest request) {
        java.util.Optional<String> previous = settings.findValue(key);
        settings.putValue(key, value);
        audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                        key, previous.orElse(""), value));
    }

    /** 基线自检：逐项显示是否满足推荐的等保三级技术点（不替代测评）。 */
    private java.util.List<java.util.Map<String, Object>> baselineChecks(
            com.qqmu.jync.service.settings.SecurityPolicyService.Policy policy,
            RequireHttpsResolver.Effective https, HttpServletRequest request) {
        java.util.List<java.util.Map<String, Object>> checks = new java.util.ArrayList<>();
        check(checks, "systemConfig.baseline.password", policy != null
                && policy.passwordComplexity() && policy.passwordMinLength() >= 8);
        check(checks, "systemConfig.baseline.rotation", policy != null
                && policy.passwordRotationDays() > 0);
        check(checks, "systemConfig.baseline.session", policy != null
                && policy.maxSessionsPerUser() > 0);
        check(checks, "systemConfig.baseline.masking",
                connectionDetails.level() != com.qqmu.jync.service.settings
                        .ConnectionDetailsPolicy.Level.FULL);
        check(checks, "systemConfig.baseline.auditChain", policy != null
                && policy.auditChain());
        check(checks, "systemConfig.baseline.forward", policy != null
                && policy.auditForwardEnabled());
        check(checks, "systemConfig.baseline.mfa", policy != null
                && policy.mfa() != com.qqmu.jync.service.settings
                        .SecurityPolicyService.MfaPolicy.OFF);
        check(checks, "systemConfig.baseline.transport",
                https.required() || HttpsSupport.isSecure(request));
        return checks;
    }

    private static void check(java.util.List<java.util.Map<String, Object>> checks,
                              String labelKey, boolean ok) {
        checks.add(java.util.Map.of("label", labelKey, "ok", ok));
    }

    /**
     * Saves the connection-details level (full / masked / strict).
     *
     * <p>No lock-out: lowering the level is always allowed, and raising it cannot strand the
     * administrator the way forced HTTPS can — the edit form keeps showing real endpoints, and
     * the reveal endpoint re-checks the caller each time.
     */
    @PostMapping("/system-config/connection-details")
    public String saveConnectionDetails(@RequestParam(required = false) String level,
                                        HttpServletRequest request,
                                        RedirectAttributes flash) {
        String normalized = level == null ? "" : level.trim().toUpperCase(java.util.Locale.ROOT);
        if (!java.util.Set.of("FULL", "MASKED", "STRICT").contains(normalized)) {
            flash.addFlashAttribute("error", "error.systemConfig.setting.invalid");
            return "redirect:/system-config";
        }
        Optional<String> previous = settings.find(SystemSettingKey.SECURITY_CONNECTION_DETAILS);
        String stored = normalized.toLowerCase(java.util.Locale.ROOT);
        settings.putValue(SystemSettingKey.SECURITY_CONNECTION_DETAILS.key(), stored);
        // Audit both sides in the same canonical form as the validated input; the stored
        // value is lower-case, so comparing lower-case old with upper-case new looked like
        // a format change for the same setting.
        audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                        SystemSettingKey.SECURITY_CONNECTION_DETAILS.key(),
                        previous.map(v -> v.trim().toUpperCase(java.util.Locale.ROOT))
                                .orElse(""),
                        normalized));
        flash.addFlashAttribute("message", "msg.systemConfig.connectionDetails.saved");
        return "redirect:/system-config";
    }

    /**
     * Turns the release check on or off on the page.
     *
     * <p>Unlike forced HTTPS there is nothing to protect and nothing to lock out: both
     * directions are always allowed. A value pinned by the configuration file cannot be
     * changed at all — the file is the operator's override, the page is the default one.
     */
    @PostMapping("/system-config/update-check")
    public String saveUpdateCheck(@RequestParam(required = false) Boolean enabled,
                                  HttpServletRequest request,
                                  RedirectAttributes flash) {
        if (enabled == null) {
            flash.addFlashAttribute("error", "error.systemConfig.setting.invalid");
            return "redirect:/system-config";
        }
        if (updateCheck.isConfigControlled()) {
            flash.addFlashAttribute("error", "error.systemConfig.updateCheck.envControlled");
            return "redirect:/system-config";
        }

        Optional<Boolean> previous =
                settings.putBoolean(SystemSettingKey.UPDATE_CHECK_ENABLED, enabled);
        audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                        SystemSettingKey.UPDATE_CHECK_ENABLED.key(),
                        previous.map(String::valueOf).orElse(""),
                        String.valueOf(enabled)));

        flash.addFlashAttribute("message", enabled
                ? "msg.systemConfig.updateCheck.enabled"
                : "msg.systemConfig.updateCheck.disabled");
        return "redirect:/system-config";
    }

    /** Global switches for workflow HTTP/API nodes and SQL write-back nodes. */
    @PostMapping("/system-config/etl-workflow")
    public String saveWorkflowSwitches(
            @RequestParam(defaultValue = "false") boolean httpEnabled,
            @RequestParam(defaultValue = "false") boolean scriptEnabled,
            HttpServletRequest request,
            RedirectAttributes flash) {
        Optional<Boolean> previousHttp = settings.putBoolean(
                SystemSettingKey.ETL_WORKFLOW_HTTP_ENABLED, httpEnabled);
        audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                        SystemSettingKey.ETL_WORKFLOW_HTTP_ENABLED.key(),
                        previousHttp.map(String::valueOf).orElse(""),
                        String.valueOf(httpEnabled)));
        Optional<Boolean> previousScript = settings.putBoolean(
                SystemSettingKey.ETL_WORKFLOW_SCRIPT_ENABLED, scriptEnabled);
        audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                        SystemSettingKey.ETL_WORKFLOW_SCRIPT_ENABLED.key(),
                        previousScript.map(String::valueOf).orElse(""),
                        String.valueOf(scriptEnabled)));
        flash.addFlashAttribute("message", "msg.systemConfig.etlWorkflowSaved");
        return "redirect:/system-config";
    }

    /**
     * Turns the AI assistant on or off on the page.
     *
     * <p>{@code sync.ai.enabled=false} is the deployment's hard off: it pins the feature off
     * and the page may not fight it, because an air-gapped or policy-bound installation must
     * not have AI switched back on from the browser.
     */
    @PostMapping("/system-config/ai-enabled")
    public String saveAiEnabled(@RequestParam(required = false) Boolean enabled,
                                HttpServletRequest request,
                                RedirectAttributes flash) {
        if (enabled == null) {
            flash.addFlashAttribute("error", "error.systemConfig.setting.invalid");
            return "redirect:/system-config";
        }
        if (aiAvailability.isHardDisabled()) {
            flash.addFlashAttribute("error", "error.systemConfig.ai.envControlled");
            return "redirect:/system-config";
        }

        Optional<Boolean> previous = settings.putBoolean(SystemSettingKey.AI_ENABLED, enabled);
        audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                        SystemSettingKey.AI_ENABLED.key(),
                        previous.map(String::valueOf).orElse(""),
                        String.valueOf(enabled)));

        flash.addFlashAttribute("message", enabled
                ? "msg.systemConfig.ai.enabled"
                : "msg.systemConfig.ai.disabled");
        return "redirect:/system-config";
    }

    /**
     * 钉钉机器人接入设置：页面保存的值覆盖 yml 默认值。AppSecret 落库前加密，页面只回显
     * 固定掩码；原样提交视为未修改，留空也保留已存值。
     */
    @PostMapping("/system-config/ai-bridge")
    public String saveAiBridge(@RequestParam(defaultValue = "false") boolean enabled,
                               @RequestParam(required = false) String appKey,
                               @RequestParam(required = false) String appSecret,
                               @RequestParam(required = false) String allowedConversations,
                               @RequestParam(defaultValue = "6") Integer rateLimitPerMinute,
                               HttpServletRequest request, RedirectAttributes flash) {
        if (aiBridgeSettings == null) {
            flash.addFlashAttribute("error", "error.systemConfig.setting.invalid");
            return "redirect:/system-config";
        }
        int rate = rateLimitPerMinute == null ? 6 : rateLimitPerMinute;
        if (rate < 1 || rate > 60) {
            flash.addFlashAttribute("error", "error.ai.bridge.rate");
            return "redirect:/system-config";
        }
        String previousAllowlist = aiBridgeSettings.allowedConversations();
        try {
            aiBridgeSettings.save(enabled, appKey, appSecret, allowedConversations, rate);
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return "redirect:/system-config";
        }
        // Who can talk to the bot is access control: record the allowlist transition (ids are
        // operator-facing identifiers, not secrets) so a widening is traceable.
        audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                        "ai.bridge.allowed-conversations",
                        previousAllowlist == null ? "" : previousAllowlist,
                        allowedConversations == null ? "" : allowedConversations.trim()));
        flash.addFlashAttribute("message", "msg.ai.bridge.saved");
        return "redirect:/system-config";
    }

    /**
     * 飞书机器人接入设置：页面保存的值覆盖 yml 默认值。AppSecret / Verification Token /
     * Encrypt Key 落库前加密，页面只回显固定掩码；原样或留空提交保留已存值。
     */
    @PostMapping("/system-config/ai-feishu-bridge")
    public String saveFeishuBridge(@RequestParam(defaultValue = "false") boolean enabled,
                                   @RequestParam(required = false) String appId,
                                   @RequestParam(required = false) String appSecret,
                                   @RequestParam(required = false) String verificationToken,
                                   @RequestParam(required = false) String encryptKey,
                                   @RequestParam(required = false) String allowedConversations,
                                   @RequestParam(defaultValue = "6") Integer rateLimitPerMinute,
                                   HttpServletRequest request, RedirectAttributes flash) {
        if (feishuBridgeSettings == null) {
            flash.addFlashAttribute("error", "error.systemConfig.setting.invalid");
            return "redirect:/system-config";
        }
        int rate = rateLimitPerMinute == null ? 6 : rateLimitPerMinute;
        if (rate < 1 || rate > 60) {
            flash.addFlashAttribute("error", "error.ai.feishuBridge.rate");
            return "redirect:/system-config";
        }
        String previousAllowlist = feishuBridgeSettings.allowedConversations();
        try {
            feishuBridgeSettings.save(enabled, appId, appSecret, verificationToken,
                    encryptKey, allowedConversations, rate);
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return "redirect:/system-config";
        }
        audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                        "ai.feishu-bridge.allowed-conversations",
                        previousAllowlist == null ? "" : previousAllowlist,
                        allowedConversations == null ? "" : allowedConversations.trim()));
        flash.addFlashAttribute("message", "msg.ai.feishuBridge.saved");
        return "redirect:/system-config";
    }

    /**
     * Turns forced HTTPS on or off on the page.
     *
     * <p>On is allowed only from a request that is already secure or from loopback: every other
     * plaintext request would immediately be refused, including the next one from the
     * administrator who just clicked. Off is always allowed — refusing it would make the switch a
     * one-way door. A value pinned by the configuration file cannot be changed at all.
     */
    @PostMapping("/system-config/require-https")
    public String saveRequireHttps(@RequestParam(required = false) Boolean enabled,
                                   HttpServletRequest request,
                                   RedirectAttributes flash) {
        if (enabled == null) {
            flash.addFlashAttribute("error", "error.systemConfig.setting.invalid");
            return "redirect:/system-config";
        }
        if (requireHttps.isConfigControlled()) {
            flash.addFlashAttribute("error", "error.systemConfig.https.envControlled");
            return "redirect:/system-config";
        }
        TlsPageState tlsState = tls.pageState();
        if (enabled && !httpsAvailable(tlsState, request)) {
            flash.addFlashAttribute("error", httpsBlockedKey(tlsState));
            return "redirect:/system-config";
        }
        if (enabled && !HttpsSupport.isSecure(request)
                && !ClientIpResolver.isLoopback(request.getRemoteAddr())) {
            flash.addFlashAttribute("error", "error.systemConfig.https.requiresSecure");
            return "redirect:/system-config";
        }

        Optional<Boolean> previous =
                settings.putBoolean(SystemSettingKey.SECURITY_REQUIRE_HTTPS, enabled);
        audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                        SystemSettingKey.SECURITY_REQUIRE_HTTPS.key(),
                        previous.map(String::valueOf).orElse(""),
                        String.valueOf(enabled)));

        flash.addFlashAttribute("message", enabled
                ? "msg.systemConfig.https.enabled"
                : "msg.systemConfig.https.disabled");
        return "redirect:/system-config";
    }

    /** The app's own certificate is loaded and not expired, or this request already came in
     *  over HTTPS (a reverse proxy terminated TLS). Either way an HTTPS path exists. */
    private static boolean httpsAvailable(TlsPageState state, HttpServletRequest request) {
        if (state != null && state.active() && !state.expired()) {
            return true;
        }
        return HttpsSupport.isSecure(request);
    }

    /**
     * Why the switch is blocked. Deliberately distinguishes the three fixes: upload a usable
     * certificate, re-enable application TLS, or restart. "Saved but unusable" must not be
     * reported as a pending restart — restarting a disabled or unreadable connector changes
     * nothing.
     */
    private static String httpsBlockedKey(TlsPageState state) {
        if (state == null) {
            return "error.systemConfig.https.requiresCertificate";
        }
        // Disabled is checked before "saved": no upload can unblock the switch while the
        // connector is switched off at startup, so that is the fact to name first.
        if (state.disabled()) {
            return "error.systemConfig.https.tlsDisabled";
        }
        if (!state.saved()) {
            return "error.systemConfig.https.requiresCertificate";
        }
        if (state.expired()) {
            return "error.systemConfig.https.certificateExpired";
        }
        return state.certificate() == null
                ? "error.systemConfig.https.requiresCertificate"
                : "error.systemConfig.https.certificatePendingRestart";
    }

}
