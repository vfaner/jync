package com.qqmu.jync.service.alert;

import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

import jakarta.mail.internet.AddressException;
import jakarta.mail.internet.InternetAddress;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StringUtils;

import com.qqmu.jync.dto.AlertConfigForm;
import com.qqmu.jync.model.AlertCategory;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.model.SmtpSecurity;
import com.qqmu.jync.repository.AlertConfigRepository;
import com.qqmu.jync.util.CryptoUtil;

import lombok.extern.slf4j.Slf4j;

/**
 * Reads and writes the single alerting settings row.
 *
 * <p>Validation throws i18n keys rather than binding errors: the settings page shows them
 * inline, and the evaluator must never start posting to a half-configured endpoint.
 */
@Service
@Slf4j
public class AlertConfigService {

    /** Fixed primary key; the table is a settings singleton. */
    public static final long SINGLETON_ID = 1L;

    public static final int DEFAULT_COOLDOWN_MINUTES = 30;
    /** 0 means "announce once and on recovery" — no repeat while the fault persists. */
    public static final int MIN_COOLDOWN_MINUTES = 0;
    /** The shortest repeat interval; 1–4 minutes is neither "off" nor past the old floor. */
    public static final int MIN_REPEAT_MINUTES = 5;
    public static final int MAX_COOLDOWN_MINUTES = 1440;

    /** Long enough for a real webhook URL; short enough not to store an unbounded blob. */
    static final int MAX_URL_LENGTH = 2048;

    /** The email channel's field ceilings; an alert list is not a mailing list. */
    static final int MAX_EMAIL_FIELD_LENGTH = 255;
    static final int MAX_RECIPIENTS = 20;
    /** Matches the email_recipients column; the joined CSV must fit or the save dies at persist. */
    static final int MAX_RECIPIENTS_LENGTH = 1024;
    private static final Pattern RECIPIENT_SPLIT = Pattern.compile("[,;\\s]+");

    private final AlertConfigRepository repository;
    private final CryptoUtil crypto;

    /**
     * Whether a webhook may point inside the private network. Off by default: the URL is typed
     * by an administrator but fetched by this process, so a loopback or RFC 1918 address lets
     * "save a webhook" become a request to an internal service. Intranet deployments that
     * genuinely post to a private address turn it on.
     */
    private final boolean allowPrivateWebhook;

    public AlertConfigService(AlertConfigRepository repository, CryptoUtil crypto,
                              @Value("${alert.webhook.allow-private:false}")
                              boolean allowPrivateWebhook) {
        this.repository = repository;
        this.crypto = crypto;
        this.allowPrivateWebhook = allowPrivateWebhook;
    }

    /** The stored settings, or an all-default disabled instance when nothing was saved yet. */
    @Transactional(readOnly = true)
    public AlertConfig load() {
        return normalize(repository.findById(SINGLETON_ID).orElseGet(AlertConfig::new));
    }

    private static AlertConfig normalize(AlertConfig config) {
        if (config.getFormat() == null) {
            config.setFormat(AlertWebhookFormat.GENERIC);
        }
        if (config.getCooldownMinutes() == null) {
            config.setCooldownMinutes(DEFAULT_COOLDOWN_MINUTES);
        }
        return config;
    }

    /**
     * Reads the singleton row once and lazily decrypts each credential at most once. Callers
     * that need several settings for one operation (evaluator, notifier, report runner, the
     * settings page) use this instead of calling {@link #load()}, {@link #webhookUrlOrNull()},
     * {@link #webhookSignSecretOrNull()} and {@link #emailSettingsOrNull()} back to back.
     *
     * <p>No cross-request caching: every snapshot is one fresh row read, so a change saved on
     * another cluster node is seen by the next operation rather than after a TTL.
     */
    @Transactional(readOnly = true)
    public Snapshot snapshot() {
        return new Snapshot(normalize(repository.findById(SINGLETON_ID).orElseGet(AlertConfig::new)),
                crypto);
    }

    /** Per-operation view of the settings row: one database read, one decrypt per secret. */
    public static final class Snapshot {
        private final AlertConfig config;
        private final CryptoUtil crypto;
        private boolean webhookLoaded;
        private String webhookUrl;
        private boolean signSecretLoaded;
        private String signSecret;
        private boolean emailLoaded;
        private SmtpSettings email;
        private boolean smtpPasswordChecked;
        private boolean smtpPasswordStored;

        public Snapshot(AlertConfig config, CryptoUtil crypto) {
            this.config = config == null ? new AlertConfig() : config;
            this.crypto = crypto;
        }

        public AlertConfig config() {
            return config;
        }

        private String decryptOrNull(String stored) {
            if (stored == null || stored.isEmpty()) {
                return null;
            }
            return crypto.decrypt(stored);
        }

        /** The decrypted URL; propagates a decryption failure like the service method does. */
        public String webhookUrlOrNull() {
            if (!webhookLoaded) {
                webhookUrl = decryptOrNull(config.getWebhookUrl());
                webhookLoaded = true;
            }
            return webhookUrl;
        }

        public String webhookSignSecretOrNull() {
            if (!signSecretLoaded) {
                String stored = config.getWebhookSignSecret();
                if (stored == null || stored.isBlank()) {
                    signSecret = null;
                } else {
                    try {
                        signSecret = decryptOrNull(stored);
                    } catch (IllegalStateException e) {
                        log.warn("Stored webhook sign secret cannot be decrypted with the "
                                + "current crypto key; treating it as not set: {}", e.toString());
                        signSecret = null;
                    }
                }
                signSecretLoaded = true;
            }
            return signSecret;
        }

        public String webhookMessageTemplateOrNull() {
            String template = config.getWebhookMessageTemplate();
            return template == null || template.isBlank() ? null : template;
        }

        /** Same contract as {@link AlertConfigService#emailSettingsOrNull()}. */
        public SmtpSettings emailSettingsOrNull() {
            if (!emailLoaded) {
                if (!config.emailEnabledOrFalse()) {
                    email = null;
                } else {
                    String host = trimToNull(config.getSmtpHost());
                    String from = trimToNull(config.getEmailFrom());
                    List<String> recipients = splitRecipients(config.getEmailRecipients());
                    if (host == null || from == null || recipients.isEmpty()) {
                        email = null;
                    } else {
                        String password = decryptOrNull(config.getSmtpPassword());
                        // The password just decrypted successfully; reuse that knowledge so a
                        // later "is a password stored?" hint does not decrypt it again.
                        smtpPasswordChecked = true;
                        smtpPasswordStored = password != null;
                        email = new SmtpSettings(host, config.smtpPortOrDefault(),
                                config.smtpSecurityOrDefault(),
                                trimToNull(config.getSmtpUsername()),
                                password, from, recipients);
                    }
                }
                emailLoaded = true;
            }
            return email;
        }

        public boolean smtpPasswordStored() {
            if (!smtpPasswordChecked) {
                String stored = config.getSmtpPassword();
                if (stored == null || stored.isEmpty()) {
                    smtpPasswordStored = false;
                } else {
                    try {
                        crypto.decrypt(stored);
                        smtpPasswordStored = true;
                    } catch (IllegalStateException e) {
                        smtpPasswordStored = false;
                    }
                }
                smtpPasswordChecked = true;
            }
            return smtpPasswordStored;
        }
    }

    /** The decrypted URL the notifier posts to, or null when none is stored. */
    @Transactional(readOnly = true)
    public String webhookUrlOrNull() {
        AlertConfig config = repository.findById(SINGLETON_ID).orElse(null);
        return config == null ? null : decryptOrNull(config.getWebhookUrl());
    }

    /** The decrypted signing secret, or null (keyword / IP allowlist mode / nothing stored). */
    @Transactional(readOnly = true)
    public String webhookSignSecretOrNull() {
        AlertConfig config = repository.findById(SINGLETON_ID).orElse(null);
        if (config == null || config.getWebhookSignSecret() == null
                || config.getWebhookSignSecret().isBlank()) {
            return null;
        }
        try {
            return decryptOrNull(config.getWebhookSignSecret());
        } catch (IllegalStateException e) {
            log.warn("Stored webhook sign secret cannot be decrypted with the current crypto "
                    + "key; treating it as not set: {}", e.toString());
            return null;
        }
    }

    /** The saved message template, or null for the built-in formats. */
    @Transactional(readOnly = true)
    public String webhookMessageTemplateOrNull() {
        AlertConfig config = repository.findById(SINGLETON_ID).orElse(null);
        String template = config == null ? null : config.getWebhookMessageTemplate();
        return template == null || template.isBlank() ? null : template;
    }

    /** What the page shows in place of a saved signing secret; never the real value. */
    public static final String SECRET_MASK = "••••••••";

    /** True when the value is one of the masked echoes this page renders, not a real URL. */
    public static boolean isMaskedDisplay(String value) {
        return value != null && (value.contains("••••") || value.endsWith("…"));
    }

    /**
     * The saved webhook URL as the settings page echoes it back, following the global
     * connection-details level (系统配置 → 安全加固 → 连接信息展示):
     * FULL shows the URL, MASKED hides everything after {@code ?} (that is where the
     * access token lives), STRICT shows only the scheme. Leaving the full URL hidden made
     * "is my webhook actually saved?" unanswerable from the page; the level is the switch
     * for deployments that do not want the token on screen. The signing secret and the SMTP
     * password remain never-echoed credentials.
     */
    public static String maskUrlForDisplay(String url,
            com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level level) {
        if (url == null) {
            return null;
        }
        int schemeEnd = url.indexOf("://");
        String scheme = schemeEnd > 0 ? url.substring(0, schemeEnd + 3) : "";
        if (level == com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level.STRICT) {
            return scheme + "…";
        }
        if (level == com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level.MASKED) {
            // The secret does not always live in the query string: Feishu/Slack put the
            // token in the LAST path segment (the query check alone printed it in full).
            String rest = schemeEnd > 0 ? url.substring(schemeEnd + 3) : url;
            // Drop userinfo (user:pass@host) — it is a credential too.
            int at = rest.indexOf('@');
            int firstSlash = rest.indexOf('/');
            if (at >= 0 && (firstSlash < 0 || at < firstSlash)) {
                rest = rest.substring(at + 1);
            }
            int query = rest.indexOf('?');
            String path = query >= 0 ? rest.substring(0, query) : rest;
            int lastSlash = path.lastIndexOf('/');
            String masked = lastSlash >= 0
                    ? path.substring(0, lastSlash + 1) + "…"
                    : path + "…";
            return scheme + masked + (query >= 0 ? "?••••" : "");
        }
        return url;
    }

    /**
     * Stores the submitted settings, keeping the stored URL when the form left it blank.
     *
     * @throws IllegalArgumentException carrying an i18n key when the input is unusable
     */
    @Transactional
    public void save(AlertConfigForm form) {
        AlertConfig config = repository.findById(SINGLETON_ID).orElseGet(() -> {
            AlertConfig created = new AlertConfig();
            created.setId(SINGLETON_ID);
            return created;
        });

        String typed = StringUtils.hasText(form.getWebhookUrl())
                ? form.getWebhookUrl().trim() : null;
        if (typed != null && isMaskedDisplay(typed)) {
            // The page echoes the stored address back into the field at the configured
            // masking level; submitting that placeholder unchanged must not replace the
            // real URL with its dots.
            typed = null;
        }
        if (typed != null) {
            // At FULL the echo is the real URL. Submitting it unchanged is not a
            // replacement — otherwise the field's presence would silently defeat the
            // "clear the saved address" switch (a replacement always wins over clear).
            // The baseline is what THIS page rendered, not the row's current value: a tab
            // opened before someone else changed the URL must not overwrite that change
            // with its stale echo (and must not revive an address another tab cleared).
            boolean unchanged = typed.equals(form.getWebhookUrlRendered());
            if (!unchanged) {
                String current;
                try {
                    current = decryptOrNull(config.getWebhookUrl());
                } catch (RuntimeException e) {
                    current = null;   // unreadable under the current key: treat as no baseline
                }
                unchanged = typed.equals(current);
            }
            if (unchanged) {
                typed = null;
            }
        }
        if (typed != null) {
            validateUrl(typed);
        }
        boolean willHaveUrl = typed != null || (!form.isClearWebhookUrl()
                && hasReadableStoredUrl(config));
        // Either channel alone may carry the alerts: the evaluator sends them independently.
        // With email switched on, the fields are validated by applyEmail below with precise
        // error keys; the gate here only refuses "enabled with no channel at all".
        if (form.isEnabled() && !willHaveUrl && !form.isEmailEnabled()) {
            throw new IllegalArgumentException("error.alert.url.required");
        }

        Set<AlertCategory> categories = parseCategories(form.getCategories());
        if (form.isEnabled() && categories.isEmpty()) {
            throw new IllegalArgumentException("error.alert.categories.required");
        }
        int cooldown = form.getCooldownMinutes() == null
                ? DEFAULT_COOLDOWN_MINUTES : form.getCooldownMinutes();
        if (!validCooldown(cooldown)) {
            throw new IllegalArgumentException("error.alert.cooldown");
        }
        String language = normalizeLanguage(form.getLanguage());

        config.setEnabled(form.isEnabled());
        config.setLanguage(language);
        config.setFormat(form.getFormat() == null
                ? AlertWebhookFormat.GENERIC : form.getFormat());
        config.setCategories(AlertCategory.toCsv(categories));
        config.setCooldownMinutes(cooldown);
        // A replacement URL wins over the clear checkbox: the checkbox stays visible while the
        // user types, and letting it win would silently drop the new URL.
        if (typed != null) {
            config.setWebhookUrl(crypto.encrypt(typed));
        } else if (form.isClearWebhookUrl()) {
            config.setWebhookUrl(null);
        }
        // Same replacement-wins-over-clear rule for the signing secret.
        String typedSecret = form.getWebhookSignSecret() == null ? null
                : form.getWebhookSignSecret().trim();
        if (typedSecret != null && isMaskedDisplay(typedSecret)) {
            // The field echoes the saved secret as a mask; submitting it back unchanged
            // must keep the real value instead of storing the dots.
            typedSecret = null;
        }
        if (typedSecret != null && !typedSecret.isEmpty()) {
            if (typedSecret.length() > 256) {
                throw new IllegalArgumentException("error.alert.sign.secretTooLong");
            }
            config.setWebhookSignSecret(crypto.encrypt(typedSecret));
        } else if (form.isClearWebhookSignSecret()) {
            config.setWebhookSignSecret(null);
        }
        java.util.List<String> completion = form.getCompletionEvents();
        if (completion == null || completion.isEmpty()) {
            config.setCompletionEvents(null);
        } else {
            java.util.List<String> cleaned = new java.util.ArrayList<>();
            for (String token : completion) {
                com.qqmu.jync.service.alert.AlertCompletionKind kind =
                        com.qqmu.jync.service.alert.AlertCompletionKind.parse(token);
                if (kind != null) {
                    cleaned.add(kind.name());
                }
            }
            config.setCompletionEvents(cleaned.isEmpty() ? null
                    : String.join(",", cleaned));
        }
        String template = form.getWebhookMessageTemplate() == null ? null
                : form.getWebhookMessageTemplate().trim();
        if (template != null && template.length() > 1000) {
            throw new IllegalArgumentException("error.alert.templateTooLong");
        }
        config.setWebhookMessageTemplate(template == null || template.isEmpty() ? null : template);
        applyEmail(form, config);
        config.setUpdatedAt(Instant.now());
        repository.save(config);
    }

    /**
     * Validates the submitted email-channel fields and writes them onto the row.
     *
     * <p>Same rules as the webhook URL: fields are validated whenever they are present (a
     * disabled channel must not store garbage either), presence is only demanded when the
     * channel is switched on, and the password follows the blank-keeps-stored / checkbox-clears
     * convention. One deliberate difference: a password is only mandatory when a username is
     * set — an intranet relay that accepts mail anonymously is a legitimate setup.
     */
    private void applyEmail(AlertConfigForm form, AlertConfig config) {
        SmtpSecurity security = form.getSmtpSecurity() == null
                ? SmtpSecurity.STARTTLS : form.getSmtpSecurity();
        String host = requireShortField(form.getSmtpHost(), "error.alert.email.host.invalid");
        Integer port = form.getSmtpPort();
        if (port != null && (port < 1 || port > 65535)) {
            throw new IllegalArgumentException("error.alert.email.port");
        }
        String username = requireShortField(form.getSmtpUsername(),
                "error.alert.email.username.invalid");
        String from = requireShortField(form.getEmailFrom(), "error.alert.email.from.invalid");
        List<String> recipients = parseRecipients(form.getEmailRecipients());
        if (from != null) {
            validateAddress(from, "error.alert.email.from.invalid");
        }
        if (form.isEmailEnabled()) {
            if (host == null) {
                throw new IllegalArgumentException("error.alert.email.host.required");
            }
            if (from == null) {
                throw new IllegalArgumentException("error.alert.email.from.required");
            }
            if (recipients.isEmpty()) {
                throw new IllegalArgumentException("error.alert.email.recipients.required");
            }
        }
        String typedPassword = StringUtils.hasText(form.getSmtpPassword())
                ? form.getSmtpPassword() : null;
        boolean willHavePassword = typedPassword != null
                || (!form.isClearSmtpPassword() && hasReadableStoredSecret(config.getSmtpPassword()));
        if (form.isEmailEnabled() && username != null && !willHavePassword) {
            throw new IllegalArgumentException("error.alert.email.password.required");
        }

        config.setEmailEnabled(form.isEmailEnabled());
        config.setSmtpHost(host);
        config.setSmtpPort(port);
        config.setSmtpSecurity(security);
        config.setSmtpUsername(username);
        config.setEmailFrom(from);
        config.setEmailRecipients(recipients.isEmpty() ? null : String.join(",", recipients));
        // Like the webhook URL, a typed password wins over the clear checkbox.
        if (typedPassword != null) {
            config.setSmtpPassword(crypto.encrypt(typedPassword));
        } else if (form.isClearSmtpPassword()) {
            config.setSmtpPassword(null);
        }
    }

    /**
     * The decrypted email channel settings the notifier delivers with, or {@code null} when the
     * channel is off or its stored row is incomplete (a half-configured channel must never be
     * half-sent).
     *
     * @throws IllegalStateException when the stored password cannot be decrypted with this
     *         instance's key; the evaluator treats that like any unreadable setting and skips
     *         the round.
     */
    @Transactional(readOnly = true)
    public SmtpSettings emailSettingsOrNull() {
        AlertConfig config = repository.findById(SINGLETON_ID).orElse(null);
        if (config == null || !config.emailEnabledOrFalse()) {
            return null;
        }
        String host = trimToNull(config.getSmtpHost());
        String from = trimToNull(config.getEmailFrom());
        List<String> recipients = splitRecipients(config.getEmailRecipients());
        if (host == null || from == null || recipients.isEmpty()) {
            return null;
        }
        return new SmtpSettings(host, config.smtpPortOrDefault(), config.smtpSecurityOrDefault(),
                trimToNull(config.getSmtpUsername()),
                decryptOrNull(config.getSmtpPassword()),
                from, recipients);
    }

    /**
     * The settings the test button sends with: the typed fields, falling back to the stored
     * password when the field is blank — the same "blank keeps stored" rule as saving.
     *
     * @throws IllegalArgumentException carrying an i18n key when the draft cannot send
     */
    @Transactional(readOnly = true)
    public SmtpSettings emailSettingsForTest(AlertConfigForm form) {
        SmtpSecurity security = form.getSmtpSecurity() == null
                ? SmtpSecurity.STARTTLS : form.getSmtpSecurity();
        String host = requireShortField(form.getSmtpHost(), "error.alert.email.host.invalid");
        if (host == null) {
            throw new IllegalArgumentException("error.alert.email.host.required");
        }
        Integer typedPort = form.getSmtpPort();
        if (typedPort != null && (typedPort < 1 || typedPort > 65535)) {
            throw new IllegalArgumentException("error.alert.email.port");
        }
        int port = typedPort == null ? security.defaultPort() : typedPort;
        String from = requireShortField(form.getEmailFrom(), "error.alert.email.from.invalid");
        if (from == null) {
            throw new IllegalArgumentException("error.alert.email.from.required");
        }
        validateAddress(from, "error.alert.email.from.invalid");
        List<String> recipients = parseRecipients(form.getEmailRecipients());
        if (recipients.isEmpty()) {
            throw new IllegalArgumentException("error.alert.email.recipients.required");
        }
        String username = requireShortField(form.getSmtpUsername(),
                "error.alert.email.username.invalid");
        // Mirror the save rule: an explicit "clear the stored password" wins over the stored
        // one, so testing after ticking the box cannot report success with a credential the
        // next save would reject or drop.
        String password = StringUtils.hasText(form.getSmtpPassword())
                ? form.getSmtpPassword()
                : (form.isClearSmtpPassword() ? null : storedSmtpPasswordOrNull());
        if (username != null && !StringUtils.hasText(password)) {
            throw new IllegalArgumentException("error.alert.email.password.required");
        }
        return new SmtpSettings(host, port, security, username, password, from, recipients);
    }

    /** Whether a decryptable SMTP password is stored; drives the page's "keep blank" hint. */
    @Transactional(readOnly = true)
    public boolean smtpPasswordStored() {
        return repository.findById(SINGLETON_ID)
                .map(config -> hasReadableStoredSecret(config.getSmtpPassword()))
                .orElse(false);
    }

    private String storedSmtpPasswordOrNull() {
        AlertConfig config = repository.findById(SINGLETON_ID).orElse(null);
        return config == null ? null : decryptOrNull(config.getSmtpPassword());
    }

    /** 0 (first alert + recovery only) or a repeat interval of at least five minutes. */
    private static boolean validCooldown(int cooldown) {
        return cooldown == 0
                || (cooldown >= MIN_REPEAT_MINUTES && cooldown <= MAX_COOLDOWN_MINUTES);
    }

    private static String requireShortField(String value, String errorKey) {
        String trimmed = trimToNull(value);
        if (trimmed != null && trimmed.length() > MAX_EMAIL_FIELD_LENGTH) {
            throw new IllegalArgumentException(errorKey);
        }
        return trimmed;
    }

    private static String trimToNull(String value) {
        return StringUtils.hasText(value) ? value.trim() : null;
    }

    /** Splits and validates a typed recipient list; refuses anything that is not an address. */
    static List<String> parseRecipients(String raw) {
        List<String> recipients = new ArrayList<>();
        int joinedLength = 0;
        for (String part : splitRecipients(raw)) {
            validateAddress(part, "error.alert.email.recipients.invalid");
            if (recipients.size() >= MAX_RECIPIENTS) {
                throw new IllegalArgumentException("error.alert.email.recipients.tooMany");
            }
            joinedLength += part.length() + (recipients.isEmpty() ? 0 : 1);
            if (joinedLength > MAX_RECIPIENTS_LENGTH) {
                throw new IllegalArgumentException("error.alert.email.recipients.tooLong");
            }
            recipients.add(part);
        }
        return List.copyOf(recipients);
    }

    private static List<String> splitRecipients(String raw) {
        if (!StringUtils.hasText(raw)) {
            return List.of();
        }
        List<String> parts = new ArrayList<>();
        for (String part : RECIPIENT_SPLIT.split(raw.trim())) {
            if (!part.isBlank()) {
                parts.add(part);
            }
        }
        return parts;
    }

    private static void validateAddress(String address, String errorKey) {
        try {
            new InternetAddress(address, true).validate();
        } catch (AddressException e) {
            throw new IllegalArgumentException(errorKey);
        }
    }

    private boolean hasReadableStoredSecret(String stored) {
        if (stored == null || stored.isEmpty()) {
            return false;
        }
        try {
            crypto.decrypt(stored);
            return true;
        } catch (IllegalStateException e) {
            return false;
        }
    }

    /**
     * Validates and normalises a row restored from a configuration package, in place.
     *
     * <p>Import writes the singleton straight through the repository, so without this call a
     * package exported from a hand-edited database could install states the page refuses —
     * alerting enabled with neither webhook nor email, a cooldown the evaluator would read as
     * zero, an unknown category name. The secret is already re-keyed to this instance by the
     * time it gets here.
     *
     * @throws IllegalArgumentException carrying an i18n key when the row is unusable
     */
    public void validateImported(AlertConfig config) {
        config.setId(SINGLETON_ID);
        config.setFormat(config.getFormat() == null
                ? AlertWebhookFormat.GENERIC : config.getFormat());
        config.setLanguage(normalizeLanguage(config.getLanguage()));

        int cooldown = config.getCooldownMinutes() == null
                ? DEFAULT_COOLDOWN_MINUTES : config.getCooldownMinutes();
        if (!validCooldown(cooldown)) {
            throw new IllegalArgumentException("error.alert.cooldown");
        }
        config.setCooldownMinutes(cooldown);

        // Categories are left as exported: unlike the page, the evaluator reads null/blank as
        // "every category" and skips names a newer version wrote, so neither is a broken row.
        // Only trim the CSV and enforce the stored column width.
        if (config.getCategories() != null) {
            List<String> tokens = new ArrayList<>();
            for (String token : config.getCategories().split(",")) {
                String trimmed = token == null ? "" : token.trim();
                if (!trimmed.isEmpty()) {
                    tokens.add(trimmed);
                }
            }
            String normalizedCategories = String.join(",", tokens);
            if (normalizedCategories.length() > 512) {
                throw new IllegalArgumentException("error.alert.categories.invalid");
            }
            config.setCategories(normalizedCategories.isEmpty() ? null
                    : normalizedCategories);
        }
        if (config.getCompletionEvents() != null) {
            // Same normalisation as save(): keep known kinds only and write a compact CSV so
            // a malformed/oversized package cannot fail at the column-length constraint.
            List<String> cleaned = new ArrayList<>();
            for (String token : config.getCompletionEvents().split(",")) {
                AlertCompletionKind kind = AlertCompletionKind.parse(
                        token == null ? null : token.trim());
                if (kind != null) {
                    cleaned.add(kind.name());
                }
            }
            config.setCompletionEvents(cleaned.isEmpty()
                    ? null : String.join(",", cleaned));
        }

        String url = decryptOrNull(config.getWebhookUrl());
        if (url != null) {
            validateUrl(url);
        }
        if (config.isEnabled() && url == null && !config.emailEnabledOrFalse()) {
            throw new IllegalArgumentException("error.alert.url.required");
        }
        String signSecret = decryptOrNull(config.getWebhookSignSecret());
        if (signSecret != null && signSecret.length() > 256) {
            throw new IllegalArgumentException("error.alert.sign.secretTooLong");
        }
        if (config.getWebhookMessageTemplate() != null
                && config.getWebhookMessageTemplate().length() > 1000) {
            throw new IllegalArgumentException("error.alert.templateTooLong");
        }

        // Email channel: same lenience as the webhook — normalize what a hand-edited package
        // may have left null, refuse only states the evaluator could not send with.
        config.setEmailEnabled(config.emailEnabledOrFalse());
        if (config.getSmtpSecurity() == null) {
            config.setSmtpSecurity(SmtpSecurity.STARTTLS);
        }
        if (config.getSmtpPort() != null
                && (config.getSmtpPort() < 1 || config.getSmtpPort() > 65535)) {
            throw new IllegalArgumentException("error.alert.email.port");
        }
        // Trim and bound the text fields exactly like the page's save path; a hand-edited
        // package must not pass validation and then overflow a VARCHAR(255) column.
        config.setSmtpHost(requireShortField(config.getSmtpHost(),
                "error.alert.email.host.invalid"));
        config.setSmtpUsername(requireShortField(config.getSmtpUsername(),
                "error.alert.email.username.invalid"));
        config.setEmailFrom(requireShortField(config.getEmailFrom(),
                "error.alert.email.from.invalid"));
        // Validate addresses whenever present, even when the email channel is off — the
        // page's save path does the same, so a hand-edited package cannot install a row
        // that fails only when an alert finally tries to send.
        if (config.getEmailFrom() != null) {
            validateAddress(config.getEmailFrom(), "error.alert.email.from.invalid");
        }
        // Store the canonical comma-joined form unconditionally: separators-only input
        // (e.g. a long run of commas/spaces) parses to an empty list and must be cleared
        // rather than persisted past the column limit; semicolons/extra whitespace are
        // normalized so a valid package cannot fail at persist time.
        List<String> normalizedRecipients = parseRecipients(config.getEmailRecipients());
        config.setEmailRecipients(normalizedRecipients.isEmpty() ? null
                : String.join(",", normalizedRecipients));
        if (config.emailEnabledOrFalse()) {
            if (config.getSmtpHost() == null) {
                throw new IllegalArgumentException("error.alert.email.host.required");
            }
            if (config.getEmailFrom() == null) {
                throw new IllegalArgumentException("error.alert.email.from.required");
            }
            if (splitRecipients(config.getEmailRecipients()).isEmpty()) {
                throw new IllegalArgumentException("error.alert.email.recipients.required");
            }
            if (config.getSmtpUsername() != null
                    && !hasReadableStoredSecret(config.getSmtpPassword())) {
                throw new IllegalArgumentException("error.alert.email.password.required");
            }
        }
        config.setUpdatedAt(Instant.now());
    }

    /**
     * The alert language is stored as one of two canonical values, because the evaluator maps
     * it straight to a bundle locale. Accepts a plain language tag ({@code en}, {@code en-US},
     * {@code zh-CN}); anything else is refused rather than silently falling back.
     */
    static String normalizeLanguage(String value) {
        if (!StringUtils.hasText(value)) {
            return AlertConfig.LANGUAGE_ZH_CN;
        }
        String normalized = value.trim().toLowerCase(Locale.ROOT).replace('-', '_');
        if (normalized.equals("zh") || normalized.startsWith("zh_")) {
            return AlertConfig.LANGUAGE_ZH_CN;
        }
        if (normalized.equals("en") || normalized.startsWith("en_")) {
            return AlertConfig.LANGUAGE_EN;
        }
        throw new IllegalArgumentException("error.alert.language");
    }

    private static Set<AlertCategory> parseCategories(List<String> names) {
        Set<AlertCategory> categories = EnumSet.noneOf(AlertCategory.class);
        if (names == null) {
            return categories;
        }
        for (String name : names) {
            if (name == null || name.isBlank()) {
                continue;
            }
            try {
                categories.add(AlertCategory.valueOf(name.trim().toUpperCase(Locale.ROOT)));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("error.alert.categories.invalid");
            }
        }
        return categories;
    }

    /**
     * Validates a webhook URL typed on the settings page without saving it.
     *
     * <p>The "send a test message" button posts to the typed URL, so it performs the same
     * server-side fetch as a saved webhook and must answer to the same address policy —
     * otherwise the private-address refusal is bypassed by pressing Test.
     */
    public void validateWebhookUrl(String url) {
        validateUrl(url);
    }

    private void validateUrl(String url) {
        if (url.length() > MAX_URL_LENGTH) {
            throw new IllegalArgumentException("error.alert.url.invalid");
        }
        try {
            URI uri = new URI(url);
            String scheme = uri.getScheme() == null
                    ? null : uri.getScheme().toLowerCase(Locale.ROOT);
            if (!("http".equals(scheme) || "https".equals(scheme))
                    || uri.getHost() == null || uri.getHost().isBlank()) {
                throw new IllegalArgumentException("error.alert.url.invalid");
            }
            // Resolve the host to refuse addresses that only mean something from inside this
            // host or network. A host that does not resolve right now is accepted: an intranet
            // webhook may be unreachable from this node (or DNS may be down), and the POST
            // will report the failure anyway.
            try {
                checkResolvedAddresses(InetAddress.getAllByName(uri.getHost()));
            } catch (UnknownHostException e) {
                // Accepted; see above.
            }
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("error.alert.url.invalid");
        }
    }

    /**
     * Every resolved address must pass the policy: a hostname may answer with several A
     * records and the actual fetch can connect to any of them, so one public answer must
     * not vouch for a private or never-public sibling.
     */
    void checkResolvedAddresses(InetAddress[] addresses) {
        WebhookAddressPolicy.check(addresses, allowPrivateWebhook);
    }

    /**
     * Whether the stored value is a URL the notifier could actually use.
     *
     * <p>Ciphertext under a key this instance no longer holds is not one: the page reports it as
     * not set and enabling must demand a new one, instead of saving an enabled config whose URL
     * nothing can decrypt.
     */
    private boolean hasReadableStoredUrl(AlertConfig config) {
        return hasReadableStoredSecret(config.getWebhookUrl());
    }

    private String decryptOrNull(String stored) {
        if (stored == null || stored.isEmpty()) {
            return null;
        }
        return crypto.decrypt(stored);
    }
}
