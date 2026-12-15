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

@ExtendWith(MockitoExtension.class)
class FeishuBridgeSettingsTest {

    @Mock SystemSettingService settings;

    private CryptoUtil crypto;
    private FeishuBridgeSettings bridge;

    @BeforeEach
    void setUp() {
        SyncProperties properties = new SyncProperties();
        properties.getAi().getBridge().getFeishu().setEnabled(true);
        properties.getAi().getBridge().getFeishu().setAppId("cli_yml");
        properties.getAi().getBridge().getFeishu().setAppSecret("secret-yml");
        properties.getAi().getBridge().getFeishu().setVerificationToken("token-yml");
        properties.getAi().getBridge().getFeishu().setEncryptKey("encrypt-yml");
        properties.getAi().getBridge().getFeishu().setAllowedConversations("oc_yml");
        properties.getAi().getBridge().getFeishu().setRateLimitPerMinute(7);
        crypto = new CryptoUtil(properties);
        bridge = new FeishuBridgeSettings(settings, properties, crypto);
        lenient().when(settings.findValue(anyString())).thenReturn(Optional.empty());
    }

    @Test
    void configurationFileSuppliesDefaults() {
        assertThat(bridge.enabled()).isTrue();
        assertThat(bridge.appId()).isEqualTo("cli_yml");
        assertThat(bridge.appSecret()).isEqualTo("secret-yml");
        assertThat(bridge.verificationToken()).isEqualTo("token-yml");
        assertThat(bridge.encryptKey()).isEqualTo("encrypt-yml");
        assertThat(bridge.rateLimitPerMinute()).isEqualTo(7);
    }

    @Test
    void secretsAreEncryptedMaskedAndKeptOnMaskedSubmission() {
        bridge.save(true, "cli_page", "new-secret", AlertConfigService.SECRET_MASK,
                "new-encrypt", "oc_page", 5);

        ArgumentCaptor<String> secret = ArgumentCaptor.forClass(String.class);
        verify(settings).putValue(eq("ai.feishu-bridge.app-secret"), secret.capture());
        assertThat(secret.getValue()).startsWith("enc:");
        assertThat(crypto.decrypt(secret.getValue())).isEqualTo("new-secret");
        verify(settings, never()).putValue(eq("ai.feishu-bridge.verification-token"), anyString());
        ArgumentCaptor<String> encrypt = ArgumentCaptor.forClass(String.class);
        verify(settings).putValue(eq("ai.feishu-bridge.encrypt-key"), encrypt.capture());
        assertThat(crypto.decrypt(encrypt.getValue())).isEqualTo("new-encrypt");
        verify(settings).putValue("ai.feishu-bridge.allowed-conversations", "oc_page");
    }

    @Test
    void pageSettingsOverrideTheFileAndMaskIsDisplayed() {
        when(settings.findValue("ai.feishu-bridge.enabled")).thenReturn(Optional.of("false"));
        when(settings.findValue("ai.feishu-bridge.app-id")).thenReturn(Optional.of("cli_page"));
        when(settings.findValue("ai.feishu-bridge.encrypt-key"))
                .thenReturn(Optional.of(crypto.encrypt("page-encrypt")));

        assertThat(bridge.enabled()).isFalse();
        assertThat(bridge.appId()).isEqualTo("cli_page");
        assertThat(bridge.encryptKey()).isEqualTo("page-encrypt");
        assertThat(bridge.encryptKeyDisplay()).isEqualTo(AlertConfigService.SECRET_MASK);
    }
}
