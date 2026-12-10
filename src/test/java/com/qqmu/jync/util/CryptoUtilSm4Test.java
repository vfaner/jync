package com.qqmu.jync.util;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;

/**
 * 国密一期：suite=gm 的新写入走 SM4-GCM（带版本化前缀），默认套件的老密文仍然可读；
 * 两个方向的混读都不需要迁移数据。
 */
class CryptoUtilSm4Test {

    private static CryptoUtil withSuite(String suite) {
        SyncProperties properties = new SyncProperties();
        properties.setCryptoPassword("gm-test-key");
        properties.setCryptoSalt("5c0744940b5c369b");
        properties.setCryptoSuite(suite);
        return new CryptoUtil(properties);
    }

    @Test
    void gmWritesTheVersionedSm4PrefixAndRoundTrips() {
        CryptoUtil crypto = withSuite("gm");
        String encrypted = crypto.encrypt("s3cr3t-密码");

        assertThat(encrypted).startsWith(CryptoUtil.SM4_PREFIX);
        assertThat(crypto.decrypt(encrypted)).isEqualTo("s3cr3t-密码");
    }

    @Test
    void aDefaultInstallStillWritesPlainAesAndReadsIt() {
        CryptoUtil crypto = withSuite("default");
        String encrypted = crypto.encrypt("pw");

        assertThat(encrypted).startsWith(CryptoUtil.PREFIX)
                .doesNotStartWith(CryptoUtil.SM4_PREFIX);
        assertThat(crypto.decrypt(encrypted)).isEqualTo("pw");
    }

    @Test
    void anSm4ValueStaysReadableAndIsNotDoubleEncrypted() {
        CryptoUtil crypto = withSuite("gm");
        String once = crypto.encrypt("value");

        assertThat(crypto.encrypt(once)).isEqualTo(once);
    }

    @Test
    void aLegacyAesValueWrittenBeforeTheSwitchStillDecrypts() {
        String legacy = withSuite("default").encrypt("legacy-password");

        CryptoUtil gm = withSuite("gm");
        assertThat(gm.decrypt(legacy)).isEqualTo("legacy-password");
        // Re-saving the untouched ciphertext keeps it as-is rather than wrapping it again.
        assertThat(gm.encrypt(legacy)).isEqualTo(legacy);
    }

    /** 系统配置里的切换即时生效：下一次写入换套件，旧值两种套件都能读。 */
    @Test
    void theRuntimeSwitchFlipsTheAlgorithmBetweenWrites() {
        CryptoUtil crypto = withSuite("default");
        com.qqmu.jync.service.settings.CryptoSuiteResolver resolver =
                org.mockito.Mockito.mock(
                        com.qqmu.jync.service.settings.CryptoSuiteResolver.class);
        org.springframework.test.util.ReflectionTestUtils.setField(
                crypto, "suiteResolver", resolver);

        org.mockito.Mockito.when(resolver.gm()).thenReturn(true);
        String sm4 = crypto.encrypt("after-switch");
        assertThat(sm4).startsWith(CryptoUtil.SM4_PREFIX);

        org.mockito.Mockito.when(resolver.gm()).thenReturn(false);
        String aes = crypto.encrypt("after-switch-back");
        assertThat(aes).startsWith(CryptoUtil.PREFIX).doesNotStartWith(CryptoUtil.SM4_PREFIX);
        assertThat(crypto.decrypt(sm4)).isEqualTo("after-switch");
        assertThat(crypto.decrypt(aes)).isEqualTo("after-switch-back");
    }

    @Test
    void rotatingTheKeyInsideGmReDerivesTheSm4Key() {
        CryptoUtil crypto = withSuite("gm");
        String old = crypto.encrypt("rotate-me");

        crypto.rotateTo("another-key", "0123456789abcdef");   // AES salts must be hex

        // The old ciphertext is no longer readable under the new key — same rule as AES.
        assertThat(crypto.encrypt("after")).startsWith(CryptoUtil.SM4_PREFIX);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> crypto.decrypt(old))
                .isInstanceOf(IllegalStateException.class);
    }
}
