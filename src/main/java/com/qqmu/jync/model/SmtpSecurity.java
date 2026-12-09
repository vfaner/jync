package com.qqmu.jync.model;

/**
 * Transport security of the alert email (SMTP) channel.
 *
 * <p>Implicit TLS ({@link #SSL}, the {@code smtps} protocol, port 465 by convention) and
 * {@link #STARTTLS} (plain connect then upgrade, port 587 by convention) cover the two shapes
 * real mail servers offer; {@link #NONE} stays available for a relay on the same host or an
 * intranet gateway that rejects TLS on its listener.
 */
public enum SmtpSecurity {

    NONE("alert.smtp.security.none", 25),
    SSL("alert.smtp.security.ssl", 465),
    STARTTLS("alert.smtp.security.starttls", 587);

    private final String messageKey;
    private final int defaultPort;

    SmtpSecurity(String messageKey, int defaultPort) {
        this.messageKey = messageKey;
        this.defaultPort = defaultPort;
    }

    /** i18n key of the display name. */
    public String messageKey() {
        return messageKey;
    }

    /** The conventional port for this mode, used when the form leaves the port blank. */
    public int defaultPort() {
        return defaultPort;
    }
}
