package com.qqmu.jync.service.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.servlet.http.HttpSession;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.service.settings.SecurityPolicyService;

class SessionLimitServiceTest {

    private static SecurityPolicyService.Policy policy(int maxSessions) {
        return new SecurityPolicyService.Policy(6, false, 0, 0, maxSessions, false,
                false, "", "udp", SecurityPolicyService.MfaPolicy.OFF);
    }

    private static HttpSession session() {
        HttpSession session = mock(HttpSession.class);
        when(session.getCreationTime()).thenReturn(System.currentTimeMillis());
        return session;
    }

    @Test
    void exceedingTheCapInvalidatesTheOldestSession() {
        SecurityPolicyService policyService = mock(SecurityPolicyService.class);
        when(policyService.policy()).thenReturn(policy(2));
        SessionLimitService service = new SessionLimitService(policyService);

        HttpSession first = session();
        HttpSession second = session();
        HttpSession third = session();
        service.onLogin(first, "admin");
        service.onLogin(second, "admin");
        service.onLogin(third, "admin");

        verify(first).invalidate();
        verify(second, never()).invalidate();
        verify(third, never()).invalidate();
    }

    @Test
    void zeroMeansUnlimited() {
        SecurityPolicyService policyService = mock(SecurityPolicyService.class);
        when(policyService.policy()).thenReturn(policy(0));
        SessionLimitService service = new SessionLimitService(policyService);

        HttpSession first = session();
        service.onLogin(first, "admin");
        verify(first, never()).invalidate();
        assertThat(first).isNotNull();
    }

    @Test
    void loggingOutRemovesTheSessionFromTheList() {
        SecurityPolicyService policyService = mock(SecurityPolicyService.class);
        when(policyService.policy()).thenReturn(policy(1));
        SessionLimitService service = new SessionLimitService(policyService);
        HttpSession first = session();
        service.onLogin(first, "admin");
        service.forget(first);

        HttpSession second = session();
        service.onLogin(second, "admin");
        verify(first, never()).invalidate();
    }

    @Test
    void forgetUserInvalidatesEverySessionOfThatUserOnly() {
        SecurityPolicyService policyService = mock(SecurityPolicyService.class);
        when(policyService.policy()).thenReturn(policy(5));
        SessionLimitService service = new SessionLimitService(policyService);

        HttpSession alice1 = session();
        HttpSession alice2 = session();
        HttpSession bob = session();
        service.onLogin(alice1, "alice");
        service.onLogin(alice2, "alice");
        service.onLogin(bob, "bob");

        service.forgetUser("alice", null);

        verify(alice1).invalidate();
        verify(alice2).invalidate();
        verify(bob, never()).invalidate();
    }
}
