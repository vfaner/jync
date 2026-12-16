package com.qqmu.jync.service.settings;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

class SecurityPolicyServiceTest {

    private final SystemSettingService settings = mock(SystemSettingService.class);
    private final SecurityPolicyService service =
            new SecurityPolicyService(settings, 60_000L);

    private void stubValues(Map<String, String> stored) {
        when(settings.findAllValues(anyCollection())).thenAnswer(inv -> {
            Map<String, String> out = new HashMap<>();
            for (Object key : (Iterable<?>) inv.getArgument(0)) {
                if (stored.containsKey(key)) {
                    out.put((String) key, stored.get(key));
                }
            }
            return out;
        });
    }

    @Test
    void defaultsMatchTheBehaviourBeforeThePolicyExisted() {
        stubValues(Map.of());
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
        stubValues(Map.of(
                SecurityPolicyService.KEY_MIN_LENGTH, "999",
                SecurityPolicyService.KEY_MAX_SESSIONS, "not-a-number"));
        var policy = service.policy();
        assertThat(policy.passwordMinLength()).isEqualTo(64);
        assertThat(policy.maxSessionsPerUser()).isZero();
    }

    @Test
    void mfaModeParsesAndUnknownValuesMeanOff() {
        when(settings.revision()).thenReturn(1L);
        stubValues(Map.of(SecurityPolicyService.KEY_MFA, "REQUIRED"));
        assertThat(service.policy().mfa()).isEqualTo(SecurityPolicyService.MfaPolicy.REQUIRED);

        when(settings.revision()).thenReturn(2L);
        stubValues(Map.of(SecurityPolicyService.KEY_MFA, "sometimes"));
        assertThat(service.policy().mfa()).isEqualTo(SecurityPolicyService.MfaPolicy.OFF);
    }

    @Test
    void unknownAuditForwardProtocolFallsBackToUdp() {
        when(settings.revision()).thenReturn(1L);
        stubValues(Map.of(SecurityPolicyService.KEY_FORWARD_PROTOCOL, "ftp"));

        assertThat(service.policy().auditForwardProtocol()).isEqualTo("udp");
    }
}
