package com.qqmu.jync.service.auth;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

import com.qqmu.jync.model.ApiToken;
import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.repository.AppUserRepository;

import lombok.extern.slf4j.Slf4j;

/**
 * Bearer-token authentication for {@code /open-api/**}, the machine-to-machine surface.
 *
 * <p>The principal is the token's owner: name and role come from the owner's account row, so
 * {@link AccessGuard}, ownership and the audit trail treat an API call exactly like the same
 * user clicking in the browser. The token's scopes ride along as {@code SCOPE_openapi_*}
 * authorities; the controllers refuse verbs the scope does not cover.
 *
 * <p>Rejections answer 401 with a JSON body and a {@code WWW-Authenticate} hint instead of
 * the browser login redirect: the callers here are programs. A per-token request cap keeps a
 * leaked token from turning into an unlimited metadata-store hammer.
 */
@Slf4j
public class OpenApiAuthFilter extends OncePerRequestFilter {

    public static final String SCOPE_PREFIX = "SCOPE_openapi_";
    private static final int RATE_WINDOW_MS = 10_000;
    private static final int RATE_LIMIT = 100;

    private final ApiTokenService tokenService;
    private final AppUserRepository users;
    private final Map<Long, Window> windows = new ConcurrentHashMap<>();

    public OpenApiAuthFilter(ApiTokenService tokenService, AppUserRepository users) {
        this.tokenService = tokenService;
        this.users = users;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        String context = request.getContextPath();
        if (context != null && !context.isEmpty() && path.startsWith(context)) {
            path = path.substring(context.length());
        }
        return !path.startsWith("/open-api/");
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain chain) throws ServletException, IOException {
        String header = request.getHeader("Authorization");
        String secret = header != null && header.startsWith("Bearer ")
                ? header.substring("Bearer ".length()).trim() : null;
        if (secret == null || secret.isEmpty()) {
            // Bearer-only surface: a browser session gets the same JSON 401 as a program, so
            // integrations never receive a login redirect and sessions never gain scope-less
            // access through the scope gate below.
            reject(response, HttpServletResponse.SC_UNAUTHORIZED,
                    "error.openapi.unauthorized");
            return;
        }
        ApiToken token = tokenService.verify(secret).orElse(null);
        if (token == null) {
            reject(response, HttpServletResponse.SC_UNAUTHORIZED,
                    "error.openapi.unauthorized");
            return;
        }
        if (!allow(token.getId())) {
            reject(response, 429, "error.openapi.rateLimited");
            return;
        }
        AppUser owner = users.findByUsername(token.getOwnerUsername()).orElse(null);
        if (owner == null) {
            reject(response, HttpServletResponse.SC_UNAUTHORIZED,
                    "error.openapi.unauthorized");
            return;
        }
        List<GrantedAuthority> authorities = new ArrayList<>();
        authorities.add(new SimpleGrantedAuthority(owner.getRole().authority()));
        for (String scope : ApiTokenService.scopesOf(token)) {
            authorities.add(new SimpleGrantedAuthority(SCOPE_PREFIX + scope));
        }
        UsernamePasswordAuthenticationToken authentication =
                new UsernamePasswordAuthenticationToken(owner.getUsername(), null, authorities);
        authentication.setDetails(Map.of("apiToken", token.getName()));
        SecurityContextHolder.getContext().setAuthentication(authentication);
        try {
            chain.doFilter(request, response);
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    /** True while the token stays inside its request budget for the current window. */
    private boolean allow(Long tokenId) {
        long now = System.currentTimeMillis();
        Window window = windows.compute(tokenId, (id, current) -> {
            if (current == null || now - current.startedAt > RATE_WINDOW_MS) {
                return new Window(now, 1);
            }
            current.count++;
            return current;
        });
        return window.count <= RATE_LIMIT;
    }

    private void reject(HttpServletResponse response, int status, String key)
            throws IOException {
        response.setStatus(status);
        response.setContentType("application/json;charset=UTF-8");
        response.setHeader("WWW-Authenticate", "Bearer realm=\"jync-open-api\"");
        response.getWriter().write("{\"error\":\"" + key + "\"}");
    }

    private static final class Window {
        private final long startedAt;
        private int count;

        private Window(long startedAt, int count) {
            this.startedAt = startedAt;
            this.count = count;
        }
    }
}
