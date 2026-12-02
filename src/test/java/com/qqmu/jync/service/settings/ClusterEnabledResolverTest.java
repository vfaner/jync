package com.qqmu.jync.service.settings;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

import com.qqmu.jync.service.settings.ClusterEnabledResolver.Effective;
import com.qqmu.jync.service.settings.ClusterEnabledResolver.Source;

/**
 * Priority: an explicit configuration value (environment variable or yml) pins the switch;
 * otherwise the shared page value decides, and the default is off — a single node needs no
 * registry row. Parsing an explicit value is strict so a typo in {@code SYNC_CLUSTER_ENABLED}
 * fails the boot instead of silently leaving the node unregistered.
 */
class ClusterEnabledResolverTest {

    private static final SystemSettingKey KEY = SystemSettingKey.CLUSTER_ENABLED;

    private final SystemSettingService settings = mock(SystemSettingService.class);

    @Test
    void anExplicitFalseWinsOverTheDatabase() {
        when(settings.revision()).thenReturn(1L);
        when(settings.findBoolean(KEY)).thenReturn(Optional.of(true));

        Effective effective = new ClusterEnabledResolver(settings, "false", 60_000).effective();

        assertThat(effective).isEqualTo(new Effective(false, Source.CONFIG));
        verify(settings, never()).findBoolean(any());
    }

    @Test
    void anExplicitTrueWinsOverTheDatabaseToo() {
        when(settings.revision()).thenReturn(1L);
        when(settings.findBoolean(KEY)).thenReturn(Optional.of(false));

        assertThat(new ClusterEnabledResolver(settings, "on", 60_000).effective())
                .isEqualTo(new Effective(true, Source.CONFIG));
    }

    @Test
    void anUnparseableExplicitValueFailsFast() {
        assertThatThrownBy(() -> new ClusterEnabledResolver(settings, "ture", 60_000))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sync.cluster.enabled");
    }

    @Test
    void aBlankConfigurationDefersToTheDatabase() {
        when(settings.revision()).thenReturn(1L);
        when(settings.findBoolean(KEY)).thenReturn(Optional.of(true));

        assertThat(new ClusterEnabledResolver(settings, "", 60_000).effective())
                .isEqualTo(new Effective(true, Source.DATABASE));
    }

    @Test
    void noConfigurationAndNoRowMeansTheRegistryIsOff() {
        when(settings.revision()).thenReturn(1L);
        when(settings.findBoolean(KEY)).thenReturn(Optional.empty());

        assertThat(new ClusterEnabledResolver(settings, "  ", 60_000).effective())
                .isEqualTo(new Effective(false, Source.DEFAULT));
    }

    @Test
    void theDatabaseValueIsCachedForTheTtl() throws Exception {
        when(settings.revision()).thenReturn(1L);
        when(settings.findBoolean(KEY)).thenReturn(Optional.of(false), Optional.of(true));

        ClusterEnabledResolver resolver = new ClusterEnabledResolver(settings, "", 40);
        assertThat(resolver.isEnabled()).isFalse();
        assertThat(resolver.isEnabled()).isFalse();
        verify(settings, times(1)).findBoolean(KEY);

        Thread.sleep(120);

        assertThat(resolver.isEnabled()).isTrue();
    }

    @Test
    void aWriteOnThisNodeInvalidatesTheCacheImmediately() {
        when(settings.revision()).thenReturn(1L);
        when(settings.findBoolean(KEY)).thenReturn(Optional.of(true));
        ClusterEnabledResolver resolver = new ClusterEnabledResolver(settings, "", 60_000);

        assertThat(resolver.isEnabled()).isTrue();

        when(settings.revision()).thenReturn(2L);
        when(settings.findBoolean(KEY)).thenReturn(Optional.of(false));

        assertThat(resolver.isEnabled()).isFalse();
    }

    @Test
    void aClosedMetadataStoreKeepsTheLastDecision() {
        when(settings.revision()).thenReturn(1L);
        when(settings.findBoolean(KEY)).thenReturn(Optional.of(true));
        ClusterEnabledResolver resolver = new ClusterEnabledResolver(settings, "", 60_000);
        assertThat(resolver.isEnabled()).isTrue();

        when(settings.revision()).thenThrow(
                new DataAccessResourceFailureException("database has been closed"));

        // Stopping the heartbeat because the store blipped would hide the node from the page
        // precisely while an operator is trying to diagnose it.
        assertThat(resolver.isEnabled()).isTrue();
    }

    @Test
    void aClosedMetadataStoreBeforeAnyReadFallsBackToOff() {
        when(settings.revision()).thenThrow(
                new DataAccessResourceFailureException("database has been closed"));

        assertThat(new ClusterEnabledResolver(settings, "", 60_000).effective())
                .isEqualTo(new Effective(false, Source.DEFAULT));
    }

    @Test
    void isConfigControlledTellsThePageWhenTheSwitchIsReadOnly() {
        assertThat(new ClusterEnabledResolver(settings, "true", 60_000).isConfigControlled())
                .isTrue();
        assertThat(new ClusterEnabledResolver(settings, "", 60_000).isConfigControlled())
                .isFalse();
    }
}
