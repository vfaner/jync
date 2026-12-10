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
        model.addAttribute("connectionDetailsLevel", connectionDetails.level().name());
        model.addAttribute("cryptoSuite", cryptoSuiteResolver != null
                ? (cryptoSuiteResolver.gm() ? "gm" : "default")
                : (syncProperties == null ? "default" : syncProperties.getCryptoSuite()));
        return "system-config";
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
        settings.putValue(SystemSettingKey.SECURITY_CONNECTION_DETAILS.key(),
                normalized.toLowerCase(java.util.Locale.ROOT));
        audit.record(AuditAction.SYSTEM_SETTING_SAVE,
                AuditDetail.of("audit.detail.systemSettingSave", AuditOrigin.of(request),
                        SystemSettingKey.SECURITY_CONNECTION_DETAILS.key(),
                        previous.orElse(""), normalized));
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
