package com.qqmu.jync.service.alert;

import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import jakarta.annotation.PreDestroy;
import jakarta.mail.Message;
import jakarta.mail.MessagingException;
import jakarta.mail.Session;
import jakarta.mail.Transport;
import jakarta.mail.internet.InternetAddress;
import jakarta.mail.internet.MimeMessage;

import org.springframework.stereotype.Service;

import com.qqmu.jync.model.SmtpSecurity;

import lombok.extern.slf4j.Slf4j;

/**
 * Sends one alert as a plain-text email through the configured SMTP server.
 *
 * <p>Mirror of {@link AlertNotifier}'s contract: delivery is best-effort and out of band (a
 * single daemon thread, so a mail server that is down can never hold up the evaluator), the
 * most recent outcome is kept for the settings page, a failing channel logs at most one line
 * per {@link #WARN_INTERVAL}, and the credential — here the SMTP password — never appears in
 * a log or in a failure detail. Unlike the webhook there is no response envelope to judge:
 * SMTP either accepts the message for delivery or throws.
 *
 * <p>The {@link Session} is built per delivery from the stored settings: the page can change
 * host, port or credentials at runtime, and an alert fires rarely enough that caching the
 * session would only add a stale-configuration failure mode.
 */
@Service
@Slf4j
public class AlertEmailNotifier {

    /** Connect/read/write ceilings for one delivery; an unreachable mail server must not park the thread. */
    static final int TIMEOUT_MS = 10_000;

    /** One failure log line per channel per interval: a down mail server must not flood the log. */
    static final Duration WARN_INTERVAL = Duration.ofMinutes(10);

    /** One delivery's outcome, shown on the settings page so a silent channel is visible. */
    public record Delivery(Instant at, boolean ok, String detail) {
    }

    /** Beyond this many queued alerts the new alert is dropped visibly instead of growing the queue forever. */
    static final int QUEUE_CAPACITY = 128;
    /** Two transient retries before a delivery is given up; the last outcome stays visible. */
    static final long[] RETRY_DELAYS_MS = {2_000L, 5_000L};

    private final ExecutorService executor;
    private final long[] retryDelaysMs;
    private final AtomicReference<Delivery> lastDelivery = new AtomicReference<>();
    private final AtomicLong lastWarnAt = new AtomicLong();

    public AlertEmailNotifier() {
        this(RETRY_DELAYS_MS);
    }

    /** Test seam: zero delays make retry behavior observable without slowing the suite. */
    AlertEmailNotifier(long[] retryDelaysMs) {
        this.retryDelaysMs = retryDelaysMs.clone();
        this.executor = new java.util.concurrent.ThreadPoolExecutor(1, 1, 0L,
                java.util.concurrent.TimeUnit.MILLISECONDS,
                new java.util.concurrent.ArrayBlockingQueue<>(QUEUE_CAPACITY),
                runnable -> {
                    Thread thread = new Thread(runnable, "jync-alert-email");
                    thread.setDaemon(true);
                    return thread;
                },
                (runnable, pool) -> {
                    lastDelivery.set(new Delivery(Instant.now(), false,
                            "delivery queue full; alert dropped"));
                    long now = System.currentTimeMillis();
                    if (now - lastWarnAt.get() >= WARN_INTERVAL.toMillis()) {
                        lastWarnAt.set(now);
                        log.warn("Alert email delivery queue is full; an alert was dropped");
                    }
                });
    }

    /** The most recent delivery attempt, or {@code null} before the first one. */
    public Delivery lastDelivery() {
        return lastDelivery.get();
    }

    /** Queues the alert; returns immediately. */
    public void send(SmtpSettings settings, String subject, String text) {
        executor.execute(() -> sendWithRetry(settings, subject, text));
    }

    /**
     * Asynchronous alerts retry transient transport failures; one-shot completion and event
     * notices otherwise vanished after a single timeout. Authentication and invalid-recipient
     * failures are not retried — the same attempt would fail again.
     */
    private void sendWithRetry(SmtpSettings settings, String subject, String text) {
        Delivery delivery = sendQuiet(settings, subject, text);
        for (int attempt = 0; !delivery.ok() && attempt < retryDelaysMs.length
                && retryable(delivery); attempt++) {
            try {
                Thread.sleep(retryDelaysMs[attempt]);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            delivery = sendQuiet(settings, subject, text);
        }
    }

    /** One asynchronous attempt: delivery + the settings-page outcome + throttled warning. */
    private Delivery sendQuiet(SmtpSettings settings, String subject, String text) {
        Delivery delivery = deliverQuiet(settings, subject, text);
        lastDelivery.set(delivery);
        if (!delivery.ok()) {
            warnOnce(settings, delivery.detail());
        }
        return delivery;
    }

    static boolean retryable(Delivery delivery) {
        String detail = delivery == null ? null : delivery.detail();
        if (detail == null) {
            return false;
        }
        String lower = detail.toLowerCase(java.util.Locale.ROOT);
        if (lower.contains("auth") || lower.contains("535") || lower.contains("invalid addresses")) {
            return false;
        }
        return lower.contains("timeout") || lower.contains("timed out")
                || lower.contains("connect") || lower.contains("network")
                || lower.contains("reset") || lower.contains("temporarily")
                || lower.contains("421") || lower.contains("451");
    }

    /**
     * Sends synchronously and reports whether the server accepted the message.
     *
     * <p>Used by the settings page's test button, which must tell the administrator now whether
     * the mailbox works. Every failure is swallowed into {@code false}: an alert channel that
     * is down is never allowed to break the caller.
     */
    public boolean sendNow(SmtpSettings settings, String subject, String text) {
        return sendTest(settings, subject, text).ok();
    }

    /** The test-button face: the caller gets the transport's own verdict back. */
    public Delivery sendTest(SmtpSettings settings, String subject, String text) {
        Delivery delivery = deliverQuiet(settings, subject, text);
        lastDelivery.set(delivery);
        if (!delivery.ok()) {
            warnOnce(settings, delivery.detail());
        }
        return delivery;
    }

    /**
     * Synchronous delivery that leaves the "last delivery" line alone: the AI digest needs the
     * verdict, but that line belongs to real alerts.
     */
    public Delivery deliverQuiet(SmtpSettings settings, String subject, String text) {
        try {
            deliver(settings, subject, text);
            return new Delivery(Instant.now(), true, null);
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return new Delivery(Instant.now(), false, detailOf(e, settings));
        }
    }

    /**
     * Builds the message and hands it to the transport. Split out so tests can stub the wire
     * without an SMTP server; everything around it (threading, delivery record, log throttling)
     * stays under test through {@link #sendNow}.
     */
    protected void deliver(SmtpSettings settings, String subject, String text)
            throws MessagingException {
        Session session = Session.getInstance(propsFor(settings));
        MimeMessage message = new MimeMessage(session);
        message.setFrom(new InternetAddress(settings.from()));
        for (String recipient : settings.recipients()) {
            message.addRecipient(Message.RecipientType.TO, new InternetAddress(recipient));
        }
        message.setSubject(subject, "UTF-8");
        message.setText(text, "UTF-8");
        message.setSentDate(new Date());
        // The transport is chosen explicitly. Transport.send(message) would resolve the
        // provider from the recipient address type (rfc822 → the plain "smtp" provider),
        // so an SSL/tls configuration would silently connect in cleartext to the default
        // localhost:25 and ignore every mail.smtps.* setting.
        String protocol = transportProtocol(settings);
        Transport transport = session.getTransport(protocol);
        try {
            if (settings.username() != null && !settings.username().isBlank()) {
                transport.connect(settings.host(), settings.port(),
                        settings.username(), settings.password());
            } else {
                transport.connect(settings.host(), settings.port(), null, null);
            }
            transport.sendMessage(message, message.getAllRecipients());
        } finally {
            transport.close();
        }
    }

    /** The Jakarta Mail provider for the configured security mode: implicit TLS is smtps. */
    static String transportProtocol(SmtpSettings settings) {
        return settings.security() == SmtpSecurity.SSL ? "smtps" : "smtp";
    }

    /**
     * The Jakarta Mail session properties for one delivery: implicit TLS speaks {@code smtps},
     * STARTTLS upgrades a plain connection and is marked required (a server that silently
     * refuses the upgrade must fail the delivery, not send the password in clear), and every
     * mode carries the same connect/read/write ceilings so a dead server cannot park the
     * daemon thread.
     */
    static Properties propsFor(SmtpSettings settings) {
        String protocol = transportProtocol(settings);
        Properties props = new Properties();
        props.put("mail." + protocol + ".host", settings.host());
        props.put("mail." + protocol + ".port", String.valueOf(settings.port()));
        props.put("mail." + protocol + ".connectiontimeout", String.valueOf(TIMEOUT_MS));
        props.put("mail." + protocol + ".timeout", String.valueOf(TIMEOUT_MS));
        props.put("mail." + protocol + ".writetimeout", String.valueOf(TIMEOUT_MS));
        // Jakarta Mail verifies the certificate chain but NOT the server's identity by
        // default: any CA-signed certificate for any hostname would be accepted, and the
        // SMTP AUTH credentials travel in that session. Pin hostname verification on for
        // both implicit TLS (smtps) and the STARTTLS upgrade (smtp).
        props.put("mail." + protocol + ".ssl.checkserveridentity", "true");
        if (settings.security() == SmtpSecurity.STARTTLS) {
            props.put("mail.smtp.starttls.enable", "true");
            props.put("mail.smtp.starttls.required", "true");
        }
        return props;
    }

    /**
     * Failure details go to the log and the settings page. Mail libraries echo the server
     * conversation but never the password, which is sent in a separate AUTH step; scrub it
     * anyway so a driver that changes its mind cannot leak it.
     */
    private static String detailOf(Exception e, SmtpSettings settings) {
        String message = e.getMessage();
        String detail = message == null ? e.getClass().getSimpleName()
                : e.getClass().getSimpleName() + ": " + message;
        if (settings.password() != null && !settings.password().isBlank()) {
            detail = detail.replace(settings.password(), "<password>");
        }
        return AlertNotifier.truncate(detail);
    }

    private void warnOnce(SmtpSettings settings, String detail) {
        long now = System.currentTimeMillis();
        // Benign race with the settings page's synchronous test send, same as the webhook
        // notifier's throttle: the worst case is one extra warn line, never a lost failure.
        if (now - lastWarnAt.get() < WARN_INTERVAL.toMillis()) {
            return;
        }
        lastWarnAt.set(now);
        // The host is not a credential (it also sits in the settings page), but keep the
        // line shape identical to the webhook warn so both channels grep the same way.
        log.warn("Alert email delivery to {} failed: {}", settings.host(), detail);
    }

    @PreDestroy
    public void shutdown() {
        executor.shutdownNow();
    }
}
