package com.qqmu.jync.service.auth;

import java.io.IOException;
import java.util.List;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpSession;

import org.springframework.http.MediaType;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Makes the TOTP policy a gate rather than advice.
 *
 * <p>After the password step the principal knows whether this user enrolled TOTP and whether
 * the hardening policy requires enrolment. Until the code is verified (session marker), every
 * page except the OTP page, the enrolment page and static assets is redirected; API calls get
 * JSON. A required-but-not-enrolled user is sent to the enrolment page, which the policy makes
 * reachable for exactly that purpose.
 */
public class MfaGateFilter extends OncePerRequestFilter {

    public static final String SESSION_FLAG = "jync.otp.ok";
    public static final String OTP_PATH = "/login/otp";
    public static final String ENROL_PATH = "/account/totp";
    static final String MESSAGE_KEY = "account.error.mfaRequired";

    private static final List<String> ALLOWED_PREFIXES = List.of(
            "/css/", "/js/", "/vendor/", "/assets/");

    private static final List<String> ALLOWED_PATHS = List.of(
            OTP_PATH, ENROL_PATH, "/logout", "/login", "/favicon.ico");

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        SyncUserDetails principal = principal();
        if (principal == null || principal.isExternal()
                || (!principal.isTotpEnrolled() && !principal.isTotpEnrollRequired())) {
            filterChain.doFilter(request, response);
            return;
        }
        // Priority chain: a password that must change wins over the TOTP gate. Without this
        // yield, required-MFA plus a default/expired password bounces
        // /account/totp -> / -> /account/totp forever, because the force-change filter only
        // lets its own pages through and the gate only lets the enrol page through.
        if (principal.isUsingDefaultPassword() || principal.isPasswordExpired()) {
            filterChain.doFilter(request, response);
            return;
        }
        HttpSession session = request.getSession(false);
        boolean verified = session != null
                && Boolean.TRUE.equals(session.getAttribute(SESSION_FLAG));
        String path = request.getRequestURI().substring(request.getContextPath().length());
        if (verified || allowed(path, principal.isTotpEnrolled())) {
            filterChain.doFilter(request, response);
            return;
        }
        if (isApi(path)) {
            response.setStatus(HttpServletResponse.SC_FORBIDDEN);
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            response.setCharacterEncoding("UTF-8");
            response.getWriter().write("{\"success\":false,\"message\":\"" + MESSAGE_KEY + "\"}");
            return;
        }
        String target = principal.isTotpEnrolled() ? OTP_PATH : ENROL_PATH;
        response.sendRedirect(request.getContextPath() + target);
    }

    private static boolean allowed(String path, boolean totpEnrolled) {
        if (ALLOWED_PATHS.contains(path)) {
            // An already-enrolled session must verify a code before it may open the
            // enrolment page or POST start/confirm/disable: allowing those sub-paths let a
            // password-only session replace its own secret and satisfy MFA by itself.
            return !(totpEnrolled && path.equals(ENROL_PATH));
        }
        // Sub-paths of the enrol page only; a bare startsWith would also wave through
        // look-alikes such as /account/totpAnything.
        if (path.startsWith(ENROL_PATH + "/")) {
            return !totpEnrolled;
        }
        return ALLOWED_PREFIXES.stream().anyMatch(path::startsWith);
    }

    private static boolean isApi(String path) {
        return path.startsWith("/api/") || path.startsWith("/open-api/");
    }

    private static SyncUserDetails principal() {
        Authentication auth = SecurityContextHolder.getContext().getAuthentication();
        if (auth == null || !auth.isAuthenticated()
                || !(auth.getPrincipal() instanceof SyncUserDetails details)) {
            return null;
        }
        return details;
    }
}
