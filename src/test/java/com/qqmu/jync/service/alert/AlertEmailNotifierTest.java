package com.qqmu.jync.service.alert;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import jakarta.mail.MessagingException;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.SmtpSecurity;

/**
 * The email channel's delivery contract, mirroring {@code AlertNotifierTest}'s concerns:
 * best-effort async delivery, a visible last-outcome record, log throttling, and a credential
 * that never reaches a failure detail. The wire itself is stubbed at {@code deliver}.
 */
class AlertEmailNotifierTest {

    static final SmtpSettings SETTINGS = new SmtpSettings("smtp.example.com", 465,
            SmtpSecurity.SSL, "alert", "s3cret-pass", "jync@example.com",
            List.of("ops@example.com"));

    /** Records deliveries instead of touching the network. */
    static class RecordingNotifier extends AlertEmailNotifier {
        final List<String[]> delivered = new ArrayList<>();
        RuntimeException failWith;
        CountDownLatch latch;
        int attempts;

        RecordingNotifier() {
            super();
        }

        RecordingNotifier(long[] retryDelaysMs) {
            super(retryDelaysMs);
        }

        @Override
        protected void deliver(SmtpSettings settings, String subject, String text)
                throws MessagingException {
            attempts++;
            try {
                if (failWith != null) {
                    throw failWith;
                }
                delivered.add(new String[]{settings.host(), subject, text});
            } finally {
                if (latch != null) {
                    latch.countDown();
                }
            }
        }
    }

    @Test
    void aTransientMailFailureIsRetried() throws Exception {
        RecordingNotifier notifier = new RecordingNotifier(new long[]{0L, 0L});
        notifier.failWith = new IllegalStateException(
                new MessagingException("MailConnectException: Could not connect to host"));

        notifier.send(SETTINGS, "subject", "body");

        for (int i = 0; i < 100 && notifier.attempts < 3; i++) {
            Thread.sleep(10L);
        }
        assertThat(notifier.attempts).isEqualTo(3);
        assertThat(notifier.lastDelivery().ok()).isFalse();
        assertThat(notifier.delivered).isEmpty();
        notifier.shutdown();
    }

    @Test
    void sendNowRecordsTheDeliveryAndReportsSuccess() {
        RecordingNotifier notifier = new RecordingNotifier();

        assertThat(notifier.sendNow(SETTINGS, "subject", "body")).isTrue();
        assertThat(notifier.delivered).containsExactly(
                new String[]{"smtp.example.com", "subject", "body"});

        AlertEmailNotifier.Delivery delivery = notifier.lastDelivery();
        assertThat(delivery).isNotNull();
        assertThat(delivery.ok()).isTrue();
        assertThat(delivery.detail()).isNull();
        notifier.shutdown();
    }

    @Test
    void aFailureIsSwallowedIntoFalseAndRecorded() {
        RecordingNotifier notifier = new RecordingNotifier();
        notifier.failWith = new IllegalStateException(new MessagingException("535 auth failed"));

        assertThat(notifier.sendNow(SETTINGS, "subject", "body")).isFalse();

        AlertEmailNotifier.Delivery delivery = notifier.lastDelivery();
        assertThat(delivery.ok()).isFalse();
        assertThat(delivery.detail()).contains("auth failed");
        notifier.shutdown();
    }

    @Test
    void thePasswordNeverReachesTheFailureDetail() {
        RecordingNotifier notifier = new RecordingNotifier();
        // A hypothetical driver that echoes the AUTH exchange must still not leak it onward:
        // the detail is rendered on the settings page and written to the log.
        notifier.failWith = new IllegalStateException(
                new MessagingException("AUTH LOGIN failed for s3cret-pass"));

        notifier.sendNow(SETTINGS, "subject", "body");

        assertThat(notifier.lastDelivery().detail()).doesNotContain("s3cret-pass");
        assertThat(notifier.lastDelivery().detail()).contains("<password>");
        notifier.shutdown();
    }

    @Test
    void sendIsAsynchronousSoADownMailServerCannotStallTheEvaluator() throws Exception {
        RecordingNotifier notifier = new RecordingNotifier();
        notifier.latch = new CountDownLatch(1);

        notifier.send(SETTINGS, "subject", "body");

        assertThat(notifier.latch.await(5, TimeUnit.SECONDS))
                .as("the queued delivery must run on the daemon thread").isTrue();
        assertThat(notifier.delivered).hasSize(1);
        notifier.shutdown();
    }

    /**
     * The transport is what actually encrypts a delivery: {@code Transport.send(message)}
     * resolves the provider from the recipient address type (rfc822 → plain {@code smtp}),
     * so an SSL configuration that only carries {@code mail.smtps.*} would connect in
     * cleartext to localhost:25. The explicit protocol selection is the fix.
     */
    @Test
    void sslChoosesTheSmtpsTransportWhileTheOtherModesStayPlainSmtp() {
        assertThat(AlertEmailNotifier.transportProtocol(SETTINGS)).isEqualTo("smtps");
        assertThat(AlertEmailNotifier.transportProtocol(new SmtpSettings(
                "smtp.example.com", 587, SmtpSecurity.STARTTLS, null, null,
                "jync@example.com", List.of("ops@example.com")))).isEqualTo("smtp");
        assertThat(AlertEmailNotifier.transportProtocol(new SmtpSettings(
                "relay.internal", 25, SmtpSecurity.NONE, null, null,
                "jync@example.com", List.of("ops@example.com")))).isEqualTo("smtp");
    }

    @Test
    void sslModeSpeaksSmtpsWithTheSharedTimeouts() {
        Properties props = AlertEmailNotifier.propsFor(SETTINGS);

        assertThat(props.getProperty("mail.smtps.host")).isEqualTo("smtp.example.com");
        assertThat(props.getProperty("mail.smtps.port")).isEqualTo("465");
        assertThat(props.getProperty("mail.smtps.connectiontimeout")).isEqualTo("10000");
        assertThat(props.getProperty("mail.smtps.timeout")).isEqualTo("10000");
        assertThat(props.getProperty("mail.smtps.writetimeout")).isEqualTo("10000");
        assertThat(props).doesNotContainKey("mail.smtp.starttls.enable");
        // Chain validation alone would accept any CA-signed certificate for any host,
        // exposing the AUTH credentials to an on-path impersonator.
        assertThat(props.getProperty("mail.smtps.ssl.checkserveridentity")).isEqualTo("true");
    }

    @Test
    void starttlsIsMandatorySoThePasswordCannotFallBackToCleartext() {
        Properties props = AlertEmailNotifier.propsFor(new SmtpSettings(
                "smtp.example.com", 587, SmtpSecurity.STARTTLS, null, null,
                "jync@example.com", List.of("ops@example.com")));

        assertThat(props.getProperty("mail.smtp.starttls.enable")).isEqualTo("true");
        assertThat(props.getProperty("mail.smtp.starttls.required")).isEqualTo("true");
        assertThat(props.getProperty("mail.smtp.host")).isEqualTo("smtp.example.com");
    }

    @Test
    void plaintextModeStaysAvailableForAnIntranetRelay() {
        Properties props = AlertEmailNotifier.propsFor(new SmtpSettings(
                "relay.internal", 25, SmtpSecurity.NONE, null, null,
                "jync@example.com", List.of("ops@example.com")));

        assertThat(props.getProperty("mail.smtp.host")).isEqualTo("relay.internal");
        assertThat(props.getProperty("mail.smtp.port")).isEqualTo("25");
        assertThat(props).doesNotContainKey("mail.smtp.starttls.enable");
        assertThat(props).doesNotContainKey("mail.smtps.host");
    }
}
