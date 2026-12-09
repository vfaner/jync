package com.qqmu.jync.service.alert;

import java.util.List;

import com.qqmu.jync.model.SmtpSecurity;

/**
 * One immutable snapshot of the decrypted email channel settings.
 *
 * <p>The evaluator resolves it once per round ({@code AlertConfigService.emailSettingsOrNull})
 * and hands it to {@link AlertEmailNotifier}; the password travels in memory only and must
 * never reach a log line or a rendered page.
 */
public record SmtpSettings(String host,
                           int port,
                           SmtpSecurity security,
                           String username,
                           String password,
                           String from,
                           List<String> recipients) {
}
