package com.qqmu.jync.service.settings;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.UserRole;

class ConnectionDetailsPolicyTest {

    private SystemSettingService settings = mock(SystemSettingService.class);

    private ConnectionDetailsPolicy policy(String stored) {
        when(settings.find(any())).thenReturn(Optional.ofNullable(stored));
        when(settings.revision()).thenReturn(1L);
        return new ConnectionDetailsPolicy(settings, 60_000L);
    }

    @Test
    void anAbsentSettingReadsAsFull() {
        when(settings.find(any())).thenReturn(Optional.empty());
        when(settings.revision()).thenReturn(1L);
        ConnectionDetailsPolicy policy = new ConnectionDetailsPolicy(settings, 60_000L);

        assertThat(policy.level()).isEqualTo(ConnectionDetailsPolicy.Level.FULL);
        assertThat(policy.maskedFor(UserRole.ADMIN)).isFalse();
        assertThat(policy.strictFor(UserRole.ADMIN)).isFalse();
    }

    @Test
    void anUnrecognisedValueFallsBackToFullInsteadOfFailingThePage() {
        assertThat(policy("garbage").level()).isEqualTo(ConnectionDetailsPolicy.Level.FULL);
    }

    @Test
    void aViewerIsMaskedEvenUnderFull() {
        assertThat(policy("full").maskedFor(UserRole.VIEWER)).isTrue();
        assertThat(policy("full").maskedFor(UserRole.OPS)).isFalse();
        assertThat(policy("full").maskedFor(UserRole.ADMIN)).isFalse();
    }

    @Test
    void maskedAndStrictApplyToOperatorsAndAdmins() {
        assertThat(policy("masked").maskedFor(UserRole.ADMIN)).isTrue();
        assertThat(policy("masked").strictFor(UserRole.ADMIN)).isFalse();
        assertThat(policy("strict").maskedFor(UserRole.OPS)).isTrue();
        assertThat(policy("strict").strictFor(UserRole.OPS)).isTrue();
        // A viewer never gets the password prompt: the endpoint stays hidden entirely.
        assertThat(policy("strict").strictFor(UserRole.VIEWER)).isFalse();
    }

    @Test
    void theCacheFollowsTheSettingsRevision() {
        when(settings.find(any())).thenReturn(Optional.of("masked"));
        when(settings.revision()).thenReturn(1L);
        ConnectionDetailsPolicy policy = new ConnectionDetailsPolicy(settings, 60_000L);
        assertThat(policy.level()).isEqualTo(ConnectionDetailsPolicy.Level.MASKED);

        when(settings.find(any())).thenReturn(Optional.of("full"));
        when(settings.revision()).thenReturn(2L);
        assertThat(policy.level()).isEqualTo(ConnectionDetailsPolicy.Level.FULL);
    }
}
