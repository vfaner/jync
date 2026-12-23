package com.qqmu.jync.model;

import java.time.Instant;
import java.util.EnumSet;
import java.util.Locale;
import java.util.Set;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import org.hibernate.annotations.JdbcType;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import lombok.Getter;
import lombok.Setter;

import com.qqmu.jync.model.type.LongTextJdbcType;

/**
 * The alerting settings singleton: one row, {@code id = 1}.
 *
 * <p>Deliberately small. The page holds only what an operator must decide — on/off, where to
 * send, in which wire format, which categories, and how often to repeat a still-active fault.
 * The thresholds that decide <em>when</em> a fault exists stay with the subsystem that already
 * owns them ({@code sync.stuck-threshold-ms}, the PG retained-WAL ceiling, the audit interval).
 */
@Entity
@Table(name = "alert_config")
@Getter
@Setter
public class AlertConfig {

    /** The product's primary language, and the default for a pre-column row. */
    public static final String LANGUAGE_ZH_CN = "zh_CN";
    public static final String LANGUAGE_EN = "en";

    @Id
    private Long id;

    @Column(nullable = false)
    private boolean enabled;

    /** Ciphertext (see {@code CryptoUtil}); never rendered back into the form. */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "webhook_url", length = Integer.MAX_VALUE)
    private String webhookUrl;

    /**
     * The DingTalk/Feishu "加签" secret, encrypted; null keeps the keyword / IP allowlist
     * mode. WeCom has no signing mode, so the field is simply unused there.
     */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "webhook_sign_secret", length = Integer.MAX_VALUE)
    private String webhookSignSecret;

    /**
     * Optional user-authored message text (see {@code AlertMessageTemplates}); null means the
     * built-in localized formats. Left editable so a robot whose keyword is a business word
     * can live in the alert text itself instead of a code change.
     */
    @Column(name = "webhook_message_template", length = 1024)
    private String webhookMessageTemplate;

    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "webhook_format", nullable = false, length = 16)
    private AlertWebhookFormat format = AlertWebhookFormat.GENERIC;

    /** Comma-separated {@link AlertCategory} names; null on a row written before the column existed. */
    @Column(length = 512)
    private String categories;

    /**
     * Completion notifications (success only), comma-separated {@code AlertCompletionKind}
     * names; null/blank means none — the tab ships with every box unticked.
     */
    @Column(name = "completion_events", length = 256)
    private String completionEvents;

    /** Parsed completion switches; tolerant of unknown tokens from older/newer builds. */
    public java.util.Set<com.qqmu.jync.service.alert.AlertCompletionKind>
            completionEventsOrEmpty() {
        java.util.Set<com.qqmu.jync.service.alert.AlertCompletionKind> out =
                java.util.EnumSet.noneOf(com.qqmu.jync.service.alert.AlertCompletionKind.class);
        if (completionEvents == null) {
            return out;
        }
        for (String token : completionEvents.split(",")) {
            com.qqmu.jync.service.alert.AlertCompletionKind kind =
                    com.qqmu.jync.service.alert.AlertCompletionKind.parse(token);
            if (kind != null) {
                out.add(kind);
            }
        }
        return out;
    }

    @Column(name = "cooldown_minutes", nullable = false)
    private Integer cooldownMinutes = 30;

    /**
     * The language scheduled alerts are written in. Evaluation runs in a scheduler thread with
     * no request locale, so without this the JVM default would silently pick one. Null on a row
     * written before the column existed, which reads as {@link #LANGUAGE_ZH_CN}.
     */
    @Column(name = "alert_language", length = 16)
    private String language;

    /**
     * The email channel's switch. A wrapper type on purpose: the column was added after rows
     * existed, and a pre-column row reads as null → off (same rule as {@link #language}).
     */
    @Column(name = "email_enabled")
    private Boolean emailEnabled;

    @Column(name = "smtp_host", length = 255)
    private String smtpHost;

    /** Null on a pre-column row or a blank form field; reads as the security mode's default. */
    @Column(name = "smtp_port")
    private Integer smtpPort;

    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "smtp_security", length = 16)
    private SmtpSecurity smtpSecurity;

    @Column(name = "smtp_username", length = 255)
    private String smtpUsername;

    /** Ciphertext (see {@code CryptoUtil}); never rendered back into the form. */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "smtp_password", length = Integer.MAX_VALUE)
    private String smtpPassword;

    @Column(name = "email_from", length = 255)
    private String emailFrom;

    /** Comma-separated mailbox addresses. */
    @Column(name = "email_recipients", length = 1024)
    private String emailRecipients;


    @Column(name = "updated_at")
    private Instant updatedAt;

    /** The stored language, defaulted for a pre-column row. */
    public String languageOrDefault() {
        return LANGUAGE_EN.equalsIgnoreCase(language) ? LANGUAGE_EN : LANGUAGE_ZH_CN;
    }

    /** The locale the evaluator and collector render messages in. */
    public Locale alertLocale() {
        return LANGUAGE_EN.equals(languageOrDefault())
                ? Locale.ENGLISH : Locale.SIMPLIFIED_CHINESE;
    }

    /**
     * The selected categories.
     *
     * <p>Null or blank means "all": a row written before categories existed must not silently
     * alert on nothing. Unknown names in a stored CSV are ignored, so a category removed by a
     * later version does not break the page.
     */
    public Set<AlertCategory> enabledCategorySet() {
        if (categories == null || categories.isBlank()) {
            return EnumSet.allOf(AlertCategory.class);
        }
        Set<AlertCategory> selected = EnumSet.noneOf(AlertCategory.class);
        for (String name : categories.split(",")) {
            String trimmed = name.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            try {
                selected.add(AlertCategory.valueOf(trimmed));
            } catch (IllegalArgumentException ignored) {
                // A name stored by a newer version: skip it rather than fail every page load.
            }
        }
        return selected;
    }

    /** The format, defaulted for a pre-column row. */
    public AlertWebhookFormat formatOrDefault() {
        return format == null ? AlertWebhookFormat.GENERIC : format;
    }

    /** The cooldown, defaulted for a pre-column row. */
    public int cooldownMinutesOrDefault() {
        return cooldownMinutes == null ? 30 : cooldownMinutes;
    }

    /** The email channel's switch, defaulted for a pre-column row. */
    public boolean emailEnabledOrFalse() {
        return Boolean.TRUE.equals(emailEnabled);
    }

    /** The transport security, defaulted for a pre-column row. */
    public SmtpSecurity smtpSecurityOrDefault() {
        return smtpSecurity == null ? SmtpSecurity.STARTTLS : smtpSecurity;
    }

    /** The port, falling back to the security mode's conventional port. */
    public int smtpPortOrDefault() {
        return smtpPort == null ? smtpSecurityOrDefault().defaultPort() : smtpPort;
    }


}
