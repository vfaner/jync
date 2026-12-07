package com.qqmu.jync.service.auth;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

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
public class OpenApiAuthFilter extends OncePerRequestFilter {

    public static final String SCOPE_PREFIX = "SCOPE_openapi_";
    private static final int RATE_WINDOW_MS = 10_000;
    private static final int RATE_LIMIT = 100;
    /**
     * Coarse per-client budget in front of the per-secret one. Without it every unique guessed
     * secret is a fresh bucket, so a guessing flood would still reach the metadata store at
     * request rate.
     *
     * <p>Uses {@code getRemoteAddr()}: behind a reverse proxy that is the proxy address, so
     * several integrations share this bucket. Keep it well above the sum of realistic
     * per-token rates (100/10s each); it is a flood brake, not the primary limit.
     */
    private static final int IP_RATE_LIMIT = 2_000;
    /** Hard bound on tracked windows; the least recently used bucket is evicted past it. */
    private static final int RATE_KEYS_CAP = 2_000;

    private final ApiTokenService tokenService;
    private final AppUserRepository users;
    /**
     * Keyed by SHA-256 of the presented secret, so unknown tokens are throttled too.
     *
     * <p>Insertion/access-ordered and hard-bounded: once the cap is reached the least
     * recently used bucket is evicted on the next insert. The previous stale-window scan ran
     * on every request once the map passed the cap, so a flood of unique secrets made each
     * request O(n) — a cheap CPU/memory amplifier on a public endpoint.
     */
    private final Map<String, Window> windows =
            new java.util.LinkedHashMap<>(16, 0.75f, true);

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
        // Throttle before the hash lookup: a flood of guesses or a leaked token must not
        // hammer the metadata store just because the token is unknown. The per-client bucket
        // is what bounds a flood of distinct (invalid) secrets; the per-secret bucket then
        // bounds one leaked token.
        String client = request.getRemoteAddr() == null ? "unknown" : request.getRemoteAddr();
        if (!allow("ip:" + client, IP_RATE_LIMIT)) {
            response.setHeader("Retry-After", "10");
            reject(response, 429, "error.openapi.rateLimited");
            return;
        }
        String bucket = "tok:" + ApiTokenService.sha256(secret);
        if (!allow(bucket, RATE_LIMIT)) {
            response.setHeader("Retry-After", "10");
            reject(response, 429, "error.openapi.rateLimited");
            return;
        }
        ApiToken token = tokenService.verify(secret).orElse(null);
        if (token == null) {
            reject(response, HttpServletResponse.SC_UNAUTHORIZED,
                    "error.openapi.unauthorized");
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

    /** True while the bucket stays inside its request budget for the window. */
    private boolean allow(String bucket, int limit) {
        long now = System.currentTimeMillis();
        synchronized (windows) {
            Window window = windows.get(bucket); // access order: this bucket is now newest
            if (window == null || now - window.startedAt > RATE_WINDOW_MS) {
                window = new Window(now, 1);
                windows.put(bucket, window);
                while (windows.size() > RATE_KEYS_CAP) {
                    java.util.Iterator<String> oldest = windows.keySet().iterator();
                    oldest.next();
                    oldest.remove();
                }
            } else {
                window.count++;
            }
            return window.count <= limit;
        }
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
