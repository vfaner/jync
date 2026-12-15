package com.qqmu.jync.service.settings;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Optional;

import org.junit.jupiter.api.Test;

class SecurityPolicyServiceTest {

    private final SystemSettingService settings = mock(SystemSettingService.class);
    private final SecurityPolicyService service =
            new SecurityPolicyService(settings, 60_000L);

    private void store(String key, String value) {
        when(settings.findValue(anyString())).thenAnswer(inv ->
                key.equals(inv.getArgument(0)) ? Optional.of(value) : Optional.empty());
    }

    @Test
    void defaultsMatchTheBehaviourBeforeThePolicyExisted() {
        when(settings.findValue(anyString())).thenReturn(Optional.empty());
        when(settings.revision()).thenReturn(1L);
        var policy = service.policy();
        assertThat(policy.passwordMinLength()).isEqualTo(6);
        assertThat(policy.passwordComplexity()).isFalse();
        assertThat(policy.passwordRotationDays()).isZero();
        assertThat(policy.maxSessionsPerUser()).isZero();
        assertThat(policy.auditChain()).isFalse();
        assertThat(policy.mfa()).isEqualTo(SecurityPolicyService.MfaPolicy.OFF);
    }

    @Test
    void valuesAreClampedAndUnparseableNumbersFallBack() {
        when(settings.revision()).thenReturn(1L);
        when(settings.findValue(anyString())).thenAnswer(inv -> {
            String key = (String) inv.getArgument(0);
            if (SecurityPolicyService.KEY_MIN_LENGTH.equals(key)) {
                return Optional.of("999");
            }
            if (SecurityPolicyService.KEY_MAX_SESSIONS.equals(key)) {
                return Optional.of("not-a-number");
            }
            return Optional.empty();
        });
        var policy = service.policy();
        assertThat(policy.passwordMinLength()).isEqualTo(64);
        assertThat(policy.maxSessionsPerUser()).isZero();
    }

    @Test
    void mfaModeParsesAndUnknownValuesMeanOff() {
        when(settings.revision()).thenReturn(1L);
        when(settings.findValue(anyString())).thenAnswer(inv ->
                SecurityPolicyService.KEY_MFA.equals(inv.getArgument(0))
                        ? Optional.of("REQUIRED") : Optional.empty());
        assertThat(service.policy().mfa()).isEqualTo(SecurityPolicyService.MfaPolicy.REQUIRED);

        when(settings.revision()).thenReturn(2L);
        when(settings.findValue(anyString())).thenAnswer(inv ->
                SecurityPolicyService.KEY_MFA.equals(inv.getArgument(0))
                        ? Optional.of("sometimes") : Optional.empty());
        assertThat(service.policy().mfa()).isEqualTo(SecurityPolicyService.MfaPolicy.OFF);
    }

    @Test
    void unknownAuditForwardProtocolFallsBackToUdp() {
        when(settings.revision()).thenReturn(1L);
        when(settings.findValue(anyString())).thenAnswer(inv ->
                SecurityPolicyService.KEY_FORWARD_PROTOCOL.equals(inv.getArgument(0))
                        ? Optional.of("ftp") : Optional.empty());

        assertThat(service.policy().auditForwardProtocol()).isEqualTo("udp");
    }
}
