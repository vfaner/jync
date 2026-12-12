package com.qqmu.jync.service.ai.bridge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.service.alert.AlertConfigService;
import com.qqmu.jync.service.settings.SystemSettingService;
import com.qqmu.jync.util.CryptoUtil;

/** 页面设置优先于 yml 默认值；AppSecret 加密落库、掩码回显、掩码/留空提交不覆盖。 */
@ExtendWith(MockitoExtension.class)
class AiBridgeSettingsTest {

    @Mock SystemSettingService settings;

    private SyncProperties properties;
    private CryptoUtil crypto;
    private AiBridgeSettings bridge;

    @BeforeEach
    void setUp() {
        properties = new SyncProperties();
        properties.getAi().getBridge().setEnabled(true);
        properties.getAi().getBridge().setAppKey("yml-key");
        properties.getAi().getBridge().setAppSecret("yml-secret");
        properties.getAi().getBridge().setAllowedConversations("cid-yml");
        properties.getAi().getBridge().setRateLimitPerMinute(9);
        crypto = new CryptoUtil(properties);
        bridge = new AiBridgeSettings(settings, properties, crypto);
        lenient().when(settings.findValue(anyString())).thenReturn(Optional.empty());
    }

    @Test
    void pageValuesOverrideTheConfigurationFile() {
        when(settings.findValue("ai.bridge.enabled")).thenReturn(Optional.of("false"));
        when(settings.findValue("ai.bridge.app-key")).thenReturn(Optional.of("page-key"));
        when(settings.findValue("ai.bridge.allowed-conversations"))
                .thenReturn(Optional.of("cid-page"));
        when(settings.findValue("ai.bridge.rate-limit-per-minute"))
                .thenReturn(Optional.of("3"));

        assertThat(bridge.enabled()).isFalse();
        assertThat(bridge.appKey()).isEqualTo("page-key");
        assertThat(bridge.allowedConversations()).isEqualTo("cid-page");
        assertThat(bridge.rateLimitPerMinute()).isEqualTo(3);
    }

    @Test
    void anEncryptedSecretIsDecryptedAndEchoedAsAMask() {
        when(settings.findValue("ai.bridge.app-secret"))
                .thenReturn(Optional.of(crypto.encrypt("page-secret")));

        assertThat(bridge.appSecret()).isEqualTo("page-secret");
        assertThat(bridge.secretDisplay()).isEqualTo(AlertConfigService.SECRET_MASK);
    }

    @Test
    void theConfigurationFileSuppliesDefaultsWhenNothingIsStored() {
        assertThat(bridge.enabled()).isTrue();
        assertThat(bridge.appKey()).isEqualTo("yml-key");
        assertThat(bridge.appSecret()).isEqualTo("yml-secret");
        assertThat(bridge.rateLimitPerMinute()).isEqualTo(9);
    }

    @Test
    void aMaskedSecretSubmissionKeepsTheStoredCiphertext() {
        bridge.save(false, "page-key", AlertConfigService.SECRET_MASK, "cid-1", 6);

        verify(settings, never()).putValue(eq("ai.bridge.app-secret"), anyString());
        verify(settings).putValue("ai.bridge.enabled", "false");
        verify(settings).putValue("ai.bridge.allowed-conversations", "cid-1");
        verify(settings).putValue("ai.bridge.rate-limit-per-minute", "6");
    }

    @Test
    void aNewSecretIsStoredEncrypted() {
        bridge.save(true, "k", "new-secret", "cid-1", 6);

        ArgumentCaptor<String> stored = ArgumentCaptor.forClass(String.class);
        verify(settings).putValue(eq("ai.bridge.app-secret"), stored.capture());
        assertThat(stored.getValue()).startsWith("enc:");
        assertThat(crypto.decrypt(stored.getValue())).isEqualTo("new-secret");
    }

    @Test
    void aBlankSecretAlsoKeepsTheStoredOne() {
        bridge.save(true, "k", "   ", "", 6);

        verify(settings, never()).putValue(eq("ai.bridge.app-secret"), anyString());
    }

    @Test
    void anEmptyStoredAllowlistDeniesEveryoneEvenWhenTheConfigurationFileNamesAGroup() {
        // Saving the page form with an empty allowlist stores "" on purpose: it must
        // override the yml value instead of resurrecting it (otherwise an operator who
        // empties the list would silently keep the yml conversations allowed).
        when(settings.findValue("ai.bridge.allowed-conversations"))
                .thenReturn(Optional.of(""));

        assertThat(bridge.allowedConversations()).isEmpty();
    }
}
