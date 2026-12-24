package com.qqmu.jync.controller;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.context.MessageSource;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.dto.AlertConfigForm;
import com.qqmu.jync.model.AlertCategory;
import com.qqmu.jync.model.AlertCategoryGroup;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.SmtpSecurity;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.alert.AlertConfigService;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.alert.AlertEmailNotifier;
import com.qqmu.jync.service.alert.AlertNotifier;
import com.qqmu.jync.service.alert.SmtpSettings;
import com.qqmu.jync.service.audit.AuditDetail;
import com.qqmu.jync.util.AuditOrigin;

import lombok.extern.slf4j.Slf4j;

/**
 * The administrator's page for webhook alerting.
 *
 * <p>Admin-only end to end ({@code SecurityConfig.ADMIN_ONLY_GET}): the webhook URL is a bearer
 * credential. It is stored encrypted and rendered back only as a masked tail; a blank field on
 * save means "keep the stored one".
 */
@Controller
@RequestMapping("/alert-settings")
@Slf4j
public class AlertSettingsController {

    private final AlertConfigService configService;
    private final AlertNotifier notifier;
    private final AlertEmailNotifier emailNotifier;
    private final MessageSource messages;
    private final AdminAuditService audit;

    public AlertSettingsController(AlertConfigService configService,
                                   AlertNotifier notifier,
                                   AlertEmailNotifier emailNotifier,
                                   MessageSource messages,
                                   AdminAuditService audit) {
        this.configService = configService;
        this.notifier = notifier;
        this.emailNotifier = emailNotifier;
        this.messages = messages;
        this.audit = audit;
    }

    @GetMapping
    public String form(@RequestParam(value = "tab", required = false) String tab,
                       Model model) {
        AlertConfigService.Snapshot snapshot = configService.snapshot();
        AlertConfig config = snapshot.config();
        AlertConfigForm form = new AlertConfigForm();
        form.setEnabled(config.isEnabled());
        form.setFormat(config.formatOrDefault());
        form.setCooldownMinutes(config.cooldownMinutesOrDefault());
        form.setLanguage(config.languageOrDefault());
        List<String> selected = new ArrayList<>();
        for (AlertCategory category : config.enabledCategorySet()) {
            selected.add(category.name());
        }
        form.setCategories(selected);
        form.setEmailEnabled(config.emailEnabledOrFalse());
        form.setSmtpHost(config.getSmtpHost());
        form.setSmtpPort(config.getSmtpPort());
        form.setSmtpSecurity(config.smtpSecurityOrDefault());
        form.setSmtpUsername(config.getSmtpUsername());
        form.setEmailFrom(config.getEmailFrom());
        form.setEmailRecipients(config.getEmailRecipients());
        // 已保存的自定义模板必须回填：否则页面显示空框，用户改任何其它开关再保存时，
        // 空白模板会被当成"恢复默认"把存量模板静默清掉。签名密钥则刻意不回显。
        form.setWebhookMessageTemplate(config.getWebhookMessageTemplate());
        form.setCompletionEvents(config.completionEventsOrEmpty().stream()
                .map(Enum::name).toList());
        // The stored password is ciphertext and never fills the field; blank keeps it.
        addPageModel(model, form, activeTab(tab), snapshot);
        return "alert-settings";
    }

    @PostMapping
    public String save(@ModelAttribute("form") AlertConfigForm form,
                       @RequestParam(value = "tab", required = false) String tab,
                       Model model, RedirectAttributes flash, HttpServletRequest request) {
        String active = activeTab(tab);
        try {
            configService.save(form);
            // The webhook URL and the SMTP password are bearer credentials: the detail names
            // the shape of the change and never a target, a tail or a mailbox password.
            AlertWebhookFormat format = form.getFormat() == null
                    ? AlertWebhookFormat.GENERIC : form.getFormat();
            audit.record(AuditAction.ALERT_CONFIG_SAVE,
                    AuditDetail.of("audit.detail.alertConfigSave", AuditOrigin.of(request),
                            form.isEnabled() ? "@msg:audit.value.enabled" : "@msg:audit.value.disabled",
                            "@msg:" + format.messageKey(),
                            String.valueOf(form.getCooldownMinutes() == null
                                    ? AlertConfigService.DEFAULT_COOLDOWN_MINUTES
                                    : form.getCooldownMinutes()),
                            String.valueOf(form.getCategories() == null
                                    ? 0 : form.getCategories().size()),
                            form.isEmailEnabled()
                                    ? "@msg:audit.value.enabled" : "@msg:audit.value.disabled"));
            flash.addFlashAttribute("message", "alert.saved");
            // Land back on the tab the operator saved from; a fragment survives the
            // redirect, and the hash logic in the page re-opens the panel client-side.
            return backTo(active);
        } catch (IllegalArgumentException | IllegalStateException e) {
            // Keep what was typed on screen for correction — except the signing secret and
            // SMTP password, which the page promises never to render back. The template
            // resolves the i18n key. Nothing was written.
            // Keep the operator's clear-intent checkboxes too: dropping them on an unrelated
            // validation error silently turned the corrected re-submit into "keep stored".
            form.setWebhookSignSecret(null);
            form.setSmtpPassword(null);
            model.addAttribute("formError", e.getMessage());
            // Re-render the tab the fields came from: the failing field is on it, and a POST
            // has no fragment for the client-side hash logic to restore.
            addPageModel(model, form, active);
            return "alert-settings";
        }
    }

    /** One real message to the configured endpoint; the URL is never echoed back. */
    @PostMapping("/test")
    public String test(@ModelAttribute("form") AlertConfigForm form,
                       @RequestParam(value = "tab", required = false) String tab,
                       RedirectAttributes flash) {
        String back = backTo(activeTab(tab));
        AlertConfigService.Snapshot snapshot = configService.snapshot();
        String stored = storedUrl(snapshot);
        String typedValue = StringUtils.hasText(form.getWebhookUrl())
                && !AlertConfigService.isMaskedDisplay(form.getWebhookUrl().trim())
                ? form.getWebhookUrl().trim() : null;
        // An unchanged echo is not a typed address: the stored value was validated when it
        // was saved, and a policy raised later must not reject this instance's own channel.
        boolean typed = typedValue != null && !typedValue.equals(stored);
        // Mirror save precedence: a replacement URL wins over the clear checkbox; a cleared
        // URL must not fall back to the echoed stored value just because it looks unchanged.
        String url;
        if (typed) {
            url = typedValue;
        } else if (form.isClearWebhookUrl()) {
            url = null;
        } else {
            url = stored;
        }
        if (url == null) {
            flash.addFlashAttribute("error", "error.alert.url.required");
            return back;
        }
        if (typed) {
            // This button fetches the typed URL from the server, so it is the same request
            // surface as a saved webhook. Only a typed URL is re-checked: the stored one was
            // validated when it was saved, and an intranet deployment that raised the flag
            // later must not see its own working channel refused here.
            try {
                configService.validateWebhookUrl(url);
            } catch (IllegalArgumentException e) {
                flash.addFlashAttribute("error", e.getMessage());
                return back;
            }
        }
        AlertWebhookFormat format = form.getFormat() == null
                ? AlertWebhookFormat.GENERIC : form.getFormat();
        String typedSecret;
        if (StringUtils.hasText(form.getWebhookSignSecret())
                && !AlertConfigService.isMaskedDisplay(form.getWebhookSignSecret().trim())) {
            typedSecret = form.getWebhookSignSecret().trim();
        } else if (form.isClearWebhookSignSecret()) {
            typedSecret = null;
        } else {
            typedSecret = snapshot.webhookSignSecretOrNull();
        }
        // Saving a blank template clears it (back to built-in formats), so testing must use
        // the same blank/default template rather than silently reviving the old stored one.
        String typedTemplate = StringUtils.hasText(form.getWebhookMessageTemplate())
                ? form.getWebhookMessageTemplate().trim() : null;
        String testText = com.qqmu.jync.service.alert.AlertMessageTemplates.render(
                typedTemplate, messages.getMessage("alert.kind.test", null, locale()),
                "TEST", messages.getMessage("alert.category.test", null, locale()),
                "TEST", "", "",
                messages.getMessage("alert.test.subject", null, locale()),
                messages.getMessage("alert.test.object", null, locale()),
                messages.getMessage("alert.test.detail", null, locale()),
                java.time.Instant.now(), java.time.ZoneId.systemDefault());
        if (testText == null) {
            testText = messages.getMessage("alert.webhook.test", null, locale());
        }
        AlertNotifier.Delivery delivery = notifier.sendTest(url, format, typedSecret, testText);
        boolean sent = delivery.ok();
        // Failures belong on the danger channel: the ok banner carries a check icon, and a
        // green "发送失败" reads as success at a glance (reported from the field). The
        // generic format's success is also qualified — it only means the endpoint answered
        // 2xx, not that a chat platform rendered anything.
        if (sent) {
            flash.addFlashAttribute("message", format == AlertWebhookFormat.GENERIC
                    ? "alert.testSentGeneric" : "alert.testSent");
        } else {
            // "key:context" — the layout resolves the key and appends the platform's own
            // reason (e.g. DingTalk errcode 310000 keyword mismatch) after the sentence.
            String detail = localizeFailureReason(delivery.detail());
            flash.addFlashAttribute("error", detail == null || detail.isBlank()
                    ? "alert.testFailed" : "alert.testFailed:" + detail);
        }
        return back;
    }

    /**
     * One real email to the drafted recipients; the password field may stay blank to use the
     * stored one. Validation errors surface as flash messages like the webhook test does.
     */
    @PostMapping("/test-email")
    public String testEmail(@ModelAttribute("form") AlertConfigForm form,
                            @RequestParam(value = "tab", required = false) String tab,
                            RedirectAttributes flash) {
        String back = backTo(activeTab(tab));
        SmtpSettings settings;
        try {
            settings = configService.emailSettingsForTest(form);
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return back;
        }
        AlertEmailNotifier.Delivery delivery = emailNotifier.sendTest(settings,
                messages.getMessage("alert.email.testSubject", null, locale()),
                messages.getMessage("alert.email.test", null, locale()));
        if (delivery.ok()) {
            flash.addFlashAttribute("message", "alert.testEmailSent");
        } else {
            String detail = localizeFailureReason(delivery.detail());
            flash.addFlashAttribute("error", detail == null || detail.isBlank()
                    ? "alert.testEmailFailed" : "alert.testEmailFailed:" + detail);
        }
        return back;
    }

    /**
     * Turns the transport's technical reason into a sentence in the UI's own language.
     * Platform verdicts (DingTalk/WeCom {@code errcode}, Feishu {@code code}, HTTP status)
     * are already language-neutral or come prefixed with the platform's own (localized)
     * errmsg, so they pass through untouched; the exception categories a driver emits in
     * English get a localized lead-in. Unrecognized details stay raw rather than hidden.
     */
    String localizeFailureReason(String detail) {
        if (detail == null || detail.isBlank()) {
            return detail;
        }
        String lower = detail.toLowerCase(java.util.Locale.ROOT);
        String key = null;
        if (lower.contains("unknownhost") || lower.contains("name or service not known")
                || lower.contains("nodename nor servname")) {
            key = "alert.err.dns";
        } else if (lower.contains("connection refused") || lower.contains("connectexception")
                || lower.contains("could not connect")) {
            key = "alert.err.connect";
        } else if (lower.contains("timed out") || lower.contains("timeout")) {
            key = "alert.err.timeout";
        } else if (lower.contains("sslhandshake") || lower.contains("certificate")) {
            key = "alert.err.tls";
        } else if (lower.contains("authentication") || lower.contains("authfail")) {
            key = "alert.err.auth";
        }
        if (key == null) {
            return detail;
        }
        String sentence = messages.getMessage(key, null, locale());
        boolean chinese = "zh".equals(locale().getLanguage());
        return sentence + (chinese ? "（" + detail + "）" : " (" + detail + ")");
    }

    /**
     * Back to the page, reopening the tab the action came from. The query parameter makes
     * the SERVER render that panel (the client-side fragment is not sent with fetch(), so
     * the partial-save flow would otherwise land on the first tab).
     */
    private static String backTo(String activeTab) {
        return "categories".equals(activeTab)
                ? "redirect:/alert-settings"
                : "redirect:/alert-settings?tab=" + activeTab + "#tab-" + activeTab;
    }

    private String storedUrl(AlertConfigService.Snapshot snapshot) {
        try {
            return snapshot.webhookUrlOrNull();
        } catch (RuntimeException e) {
            // An undecryptable stored URL behaves like none: the form asks for a new one.
            log.debug("Stored webhook URL cannot be read: {}", e.toString());
            return null;
        }
    }

    private void addPageModel(Model model, AlertConfigForm form, String activeTab) {
        addPageModel(model, form, activeTab, configService.snapshot());
    }

    private void addPageModel(Model model, AlertConfigForm form, String activeTab,
                              AlertConfigService.Snapshot snapshot) {
        model.addAttribute("form", form);
        model.addAttribute("activeTab", activeTab);
        model.addAttribute("categories", AlertCategory.values());
        List<java.util.Map<String, Object>> categoryGroups = new ArrayList<>();
        for (AlertCategoryGroup group : AlertCategoryGroup.values()) {
            List<AlertCategory> members = new ArrayList<>();
            for (AlertCategory category : AlertCategory.values()) {
                if (category.group() == group) {
                    members.add(category);
                }
            }
            if (!members.isEmpty()) {
                java.util.Map<String, Object> entry = new java.util.LinkedHashMap<>();
                entry.put("group", group);
                entry.put("categories", members);
                categoryGroups.add(entry);
            }
        }
        model.addAttribute("categoryGroups", categoryGroups);
        model.addAttribute("formats", AlertWebhookFormat.values());
        model.addAttribute("securities", SmtpSecurity.values());
        model.addAttribute("alertVariables", List.of("kind", "kindCode", "category",
                "categoryCode", "group", "projectId", "subject", "object", "detail", "time",
                "timeIso"));
        String preview = webhookUrlPreview(snapshot);
        model.addAttribute("webhookUrlPreview", preview);
        model.addAttribute("urlSet", preview != null);
        // The saved address is echoed into the field itself (the operator asked for it):
        // a blank field next to a hidden value read as "did my save work?". The service
        // treats a submitted masked echo as "unchanged", so the dots can never overwrite
        // the stored URL at the 脱敏/严格 levels.
        form.setWebhookUrlRendered(preview);
        if (!org.springframework.util.StringUtils.hasText(form.getWebhookUrl())) {
            form.setWebhookUrl(preview);
        }
        String signSecret = snapshot.webhookSignSecretOrNull();
        model.addAttribute("secretSet", signSecret != null);
        // Echo the secret as a fixed mask (the field is type=password, so it renders as
        // dots): "is a secret actually stored?" must be answerable without revealing it,
        // and a submitted mask is treated as unchanged by the service.
        // Only fill the mask when the form does not already carry user input: a failed save
        // keeps the typed secret, and overwriting it with dots would discard it.
        if (!org.springframework.util.StringUtils.hasText(form.getWebhookSignSecret())) {
            form.setWebhookSignSecret(signSecret == null ? null : AlertConfigService.SECRET_MASK);
        }
        model.addAttribute("smtpPasswordSet", snapshot.smtpPasswordStored());
        // In-memory and instance-wide: a down channel that only wrote debug logs looked
        // healthy from this page, which is the one place an operator checks.
        model.addAttribute("lastDelivery", notifier.lastDelivery());
        model.addAttribute("lastEmailDelivery", emailNotifier.lastDelivery());
    }

    /** Optional so slice tests keep their constructor; absent reads as the shipped FULL. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.ConnectionDetailsPolicy connectionDetails;

    /**
     * Echo the saved webhook URL back at the configured masking level, so the operator can
     * see that the address really is stored. Viewers never get more than the masked form,
     * regardless of the global level. A URL encrypted under a key this instance no longer
     * holds reads as "not set" — the page is where it gets re-entered.
     */
    private String webhookUrlPreview(AlertConfigService.Snapshot snapshot) {
        String url;
        try {
            url = snapshot.webhookUrlOrNull();
        } catch (IllegalStateException e) {
            return null;
        }
        if (url == null) {
            return null;
        }
        com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level level =
                connectionDetails == null
                        ? com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level.FULL
                        : connectionDetails.level();
        if (AccessGuard.current().role() == UserRole.VIEWER) {
            level = com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level.MASKED;
        }
        return AlertConfigService.maskUrlForDisplay(url, level);
    }

    /** The page's four panels; anything else falls back to the default tab. */
    static String activeTab(String value) {
        return "webhook".equals(value) || "email".equals(value) || "completion".equals(value)
                ? value : "categories";
    }

    private static Locale locale() {
        return LocaleContextHolder.getLocale();
    }
}
