package com.qqmu.jync.service.settings;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;

class CryptoSuiteResolverTest {

    private final SystemSettingService settings = mock(SystemSettingService.class);

    private static SyncProperties properties(String suite) {
        SyncProperties properties = new SyncProperties();
        properties.setCryptoSuite(suite);
        return properties;
    }

    private CryptoSuiteResolver resolver(String ymlSuite) {
        when(settings.revision()).thenReturn(1L);
        return new CryptoSuiteResolver(settings, properties(ymlSuite), 60_000L);
    }

    @Test
    void theDatabaseSwitchWinsOverTheYmlDefault() {
        when(settings.findValue(any())).thenReturn(Optional.of("gm"));
        assertThat(resolver("default").gm()).isTrue();
    }

    @Test
    void absentSettingFallsBackToTheYmlValue() {
        when(settings.findValue(any())).thenReturn(Optional.empty());
        assertThat(resolver("gm").gm()).isTrue();
        assertThat(resolver("default").gm()).isFalse();
    }

    @Test
    void anUnrecognisedValueFallsBackInsteadOfFailingTheWrite() {
        when(settings.findValue(any())).thenReturn(Optional.of("sm9"));
        assertThat(resolver("default").gm()).isFalse();
    }

    @Test
    void theCacheFollowsTheSettingsRevision() {
        when(settings.revision()).thenReturn(1L);
        when(settings.findValue(any())).thenReturn(Optional.of("gm"));
        CryptoSuiteResolver resolver = new CryptoSuiteResolver(settings,
                properties("default"), 60_000L);
        assertThat(resolver.gm()).isTrue();

        when(settings.revision()).thenReturn(2L);
        when(settings.findValue(any())).thenReturn(Optional.of("default"));
        assertThat(resolver.gm()).isFalse();
    }
}
