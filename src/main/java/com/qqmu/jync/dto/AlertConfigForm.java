package com.qqmu.jync.dto;

import java.util.ArrayList;
import java.util.List;

import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.model.SmtpSecurity;

import lombok.Getter;
import lombok.Setter;

/**
 * What the alerting settings page may submit.
 *
 * <p>The stored webhook URL is a ciphertext the page never shows, so the form carries the plain
 * text only when the administrator typed a new one. A blank field means "keep what is stored";
 * removal needs the explicit checkbox, which keeps an accidental empty save from silently
 * disabling alert delivery.
 */
@Getter
@Setter
public class AlertConfigForm {

    private boolean enabled;
    private String webhookUrl;

    /** What the page rendered as the URL echo; submitting exactly that means "unchanged".
     * Not persisted — it only distinguishes the echo from a freshly typed address. */
    private String webhookUrlRendered;
    private boolean clearWebhookUrl;

    /** DingTalk/Feishu signing secret typed in this round; blank keeps the stored one. */
    private String webhookSignSecret;

    private boolean clearWebhookSignSecret;

    /** Ticked completion events (success notices); empty means none. */
    private java.util.List<String> completionEvents;

    /** Optional alert text template; blank restores the built-in formats. */
    private String webhookMessageTemplate;
    private AlertWebhookFormat format = AlertWebhookFormat.GENERIC;
    /** {@link com.qqmu.jync.model.AlertCategory} names, as submitted by the checkboxes. */
    private List<String> categories = new ArrayList<>();
    private Integer cooldownMinutes = 30;
    /** {@link AlertConfig#LANGUAGE_ZH_CN} or {@link AlertConfig#LANGUAGE_EN}. */
    private String language = AlertConfig.LANGUAGE_ZH_CN;

    // ---- email channel ----
    // The SMTP password follows the webhook URL's rule: the stored ciphertext is never shown,
    // a blank field means "keep the stored one", removal needs the explicit checkbox.
    private boolean emailEnabled;
    private String smtpHost;
    private Integer smtpPort;
    private SmtpSecurity smtpSecurity = SmtpSecurity.STARTTLS;
    private String smtpUsername;
    private String smtpPassword;
    private boolean clearSmtpPassword;
    private String emailFrom;
    /** Comma or whitespace separated mailbox addresses. */
    private String emailRecipients;



}
