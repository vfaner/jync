package com.qqmu.jync.service.auth;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.UserRole;

/**
 * The two login gates must not form a loop: with required-MFA and a default/expired password
 * the TOTP gate yields to the password gate, and the enrol page stays reachable through the
 * password gate's redirect to home — every state has a way out.
 */
class MfaPasswordPriorityTest {

    @AfterEach
    void clearContext() {
        SecurityContextHolder.clearContext();
    }

    private static SyncUserDetails principal(boolean defaultPassword, boolean expired,
                                             boolean enrolled, boolean enrollRequired) {
        AppUser user = new AppUser();
        user.setId(1L);
        user.setUsername("admin");
        user.setPasswordHash("x");
        user.setRole(UserRole.ADMIN);
        return new SyncUserDetails(user, defaultPassword, expired, enrolled, enrollRequired);
    }

    private static void authenticate(SyncUserDetails principal) {
        SecurityContextHolder.getContext().setAuthentication(
                new UsernamePasswordAuthenticationToken(principal, null, List.of()));
    }

    @Test
    void theTotpGateYieldsWhileAPasswordChangeIsOwed() throws Exception {
        authenticate(principal(true, false, false, true));

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/");
        MockHttpServletResponse response = new MockHttpServletResponse();
        AtomicBoolean chained = new AtomicBoolean();
        new MfaGateFilter().doFilter(request, response,
                new MockFilterChain() {
                    @Override
                    public void doFilter(jakarta.servlet.ServletRequest rq,
                                         jakarta.servlet.ServletResponse rs) {
                        chained.set(true);
                    }
                });

        assertThat(chained.get()).isTrue();
        assertThat(response.getStatus()).isEqualTo(200);
    }

    @Test
    void theTotpGateStillRedirectsWhenThePasswordIsFine() throws Exception {
        authenticate(principal(false, false, false, true));

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/");
        MockHttpServletResponse response = new MockHttpServletResponse();
        new MfaGateFilter().doFilter(request, response, new MockFilterChain());

        assertThat(response.getRedirectedUrl()).endsWith("/account/totp");
    }

    @Test
    void thePasswordGateBouncesTheEnrolPageHomeSoTheCycleCloses() throws Exception {
        authenticate(principal(true, false, false, true));

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/account/totp");
        MockHttpServletResponse response = new MockHttpServletResponse();
        new ForcePasswordChangeFilter().doFilter(request, response, new MockFilterChain());

        // Home is on the password gate's allow-list and the TOTP gate yields there, so
        // /account/totp -> / -> (password modal) terminates instead of looping.
        assertThat(response.getRedirectedUrl()).isEqualTo("/");
    }

    @Test
    void enrolSubPathsStayOpenButLookAlikesDoNot() throws Exception {
        authenticate(principal(false, false, false, true));

        // The enrol form posts to sub-paths of /account/totp; an unverified principal
        // must reach them or enrolment could never complete.
        MockHttpServletRequest sub = new MockHttpServletRequest("POST", "/account/totp/start");
        MockHttpServletResponse subResponse = new MockHttpServletResponse();
        AtomicBoolean chained = new AtomicBoolean();
        new MfaGateFilter().doFilter(sub, subResponse,
                new MockFilterChain() {
                    @Override
                    public void doFilter(jakarta.servlet.ServletRequest rq,
                                         jakarta.servlet.ServletResponse rs) {
                        chained.set(true);
                    }
                });
        assertThat(chained.get()).isTrue();

        // A bare prefix match would also wave through look-alikes; those stay gated.
        MockHttpServletRequest lookalike =
                new MockHttpServletRequest("GET", "/account/totpSecrets");
        MockHttpServletResponse lookalikeResponse = new MockHttpServletResponse();
        new MfaGateFilter().doFilter(lookalike, lookalikeResponse, new MockFilterChain());
        assertThat(lookalikeResponse.getRedirectedUrl()).endsWith("/account/totp");
    }

    @Test
    void anEnrolledSessionCannotUseEnrolmentPathsToBypassOtp() throws Exception {
        authenticate(principal(false, false, true, false));

        MockHttpServletRequest sub = new MockHttpServletRequest("POST", "/account/totp/start");
        MockHttpServletResponse subResponse = new MockHttpServletResponse();
        new MfaGateFilter().doFilter(sub, subResponse, new MockFilterChain());

        assertThat(subResponse.getRedirectedUrl()).endsWith("/login/otp");
    }

    @Test
    void thePasswordPageIsReachableUnderBothGates() throws Exception {
        authenticate(principal(true, false, true, false));

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/account/password");
        MockHttpServletResponse response = new MockHttpServletResponse();
        AtomicBoolean chained = new AtomicBoolean();
        new MfaGateFilter().doFilter(request, response, new MockFilterChain() {
            @Override
            public void doFilter(jakarta.servlet.ServletRequest rq,
                                 jakarta.servlet.ServletResponse rs) {
                chained.set(true);
            }
        });
        assertThat(chained.get()).isTrue();

        MockHttpServletRequest request2 = new MockHttpServletRequest("GET", "/account/password");
        MockHttpServletResponse response2 = new MockHttpServletResponse();
        AtomicBoolean chained2 = new AtomicBoolean();
        new ForcePasswordChangeFilter().doFilter(request2, response2, new MockFilterChain() {
            @Override
            public void doFilter(jakarta.servlet.ServletRequest rq,
                                 jakarta.servlet.ServletResponse rs) {
                chained2.set(true);
            }
        });
        assertThat(chained2.get()).isTrue();
    }
}
