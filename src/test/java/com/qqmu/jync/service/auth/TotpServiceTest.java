package com.qqmu.jync.service.auth;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.util.CryptoUtil;

/** RFC 6238 附录 B 的 SHA-1 向量（截断为 6 位）+ 恢复码一次性语义。 */
class TotpServiceTest {

    private final TotpService totp = new TotpService(new CryptoUtil(new SyncProperties()),
            new org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder());

    /** ASCII "12345678901234567890" in Base32. */
    private static final String RFC_SECRET = "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ";

    @Test
    void rfc6238VectorsMatchForSha1() {
        assertThat(totp.verify(RFC_SECRET, "287082", Instant.ofEpochSecond(59))).isTrue();
        assertThat(totp.verify(RFC_SECRET, "081804", Instant.ofEpochSecond(1111111109))).isTrue();
        assertThat(totp.verify(RFC_SECRET, "005924", Instant.ofEpochSecond(1234567890))).isTrue();
    }

    @Test
    void atWindowBoundaryCodesStillVerifyAndGarbageDoesNot() {
        Instant now = Instant.ofEpochSecond(59);
        assertThat(totp.verify(RFC_SECRET, "287082", now.plusSeconds(30))).isTrue();
        assertThat(totp.verify(RFC_SECRET, "287082", now.plusSeconds(120))).isFalse();
        assertThat(totp.verify(RFC_SECRET, "abc", now)).isFalse();
        assertThat(totp.verify(null, "287082", now)).isFalse();
    }

    @Test
    void recoveryCodesAreSingleUseDigests() {
        var codes = totp.newRecoveryCodes();
        assertThat(codes).hasSize(10);
        String stored = totp.storeRecovery(codes);
        assertThat(stored).doesNotContain(codes.get(0));

        String remaining = totp.consumeRecovery(stored, codes.get(0));
        // Second use of the same code finds nothing left to consume.
        assertThat(totp.consumeRecovery(remaining, codes.get(0))).isNull();
    }

    @Test
    void secretsRoundTripThroughTheCryptoWrapper() {
        String secret = totp.newSecret();
        String stored = totp.encryptSecret(secret);
        assertThat(stored).startsWith(CryptoUtil.PREFIX);
        assertThat(totp.decryptSecret(stored)).isEqualTo(secret);
    }

    @org.junit.jupiter.api.Test
    void otpFailuresLockPerUserAcrossSessionsUntilCleared() {
        for (int i = 0; i < 5; i++) {
            totp.registerOtpFailure("alice");
        }

        assertThat(totp.isOtpLocked("alice")).isTrue();
        assertThat(totp.isOtpLocked("bob")).isFalse();

        totp.clearOtpFailures("alice");
        assertThat(totp.isOtpLocked("alice")).isFalse();
    }
}
