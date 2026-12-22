package com.qqmu.jync.config;

import java.io.IOException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Sends a direct visit to a polling fragment back to the page that owns it.
 *
 * <p>The project detail, dashboard and ETL monitor refresh individual cards through
 * fragment endpoints ({@code /projects/{id}/cdc-card}, {@code /dashboard/live-stats},
 * {@code /etl/workflows/runs/{id}/card}, ...). Those responses are bare Thymeleaf fragments
 * with no {@code <head>} or stylesheet; when one is opened in the address bar — a bookmark,
 * the browser replaying a saved login request, or a stale tab after an upgrade — the page
 * looks like unstyled HTML.
 *
 * <p>Only document navigations are redirected ({@code Sec-Fetch-Mode: navigate}, or an
 * {@code Accept: text/html} request without {@code X-Requested-With}). The 5-second
 * {@code fetch()} polls keep reaching the controllers, so the refresh loops are unaffected.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 5)
public class FragmentNavigationRedirectFilter extends OncePerRequestFilter {

    private static final Pattern PROJECT_FRAGMENT = Pattern.compile(
            "^(.*/projects/\\d+)/(?:cdc-card|full-load-card|mq-card|fanout-status)$");
    private static final Pattern ETL_RUN_CARD = Pattern.compile(
            "^(.*/etl/workflows)/runs/\\d+/card$");
    private static final Pattern ETL_TREND_CARD = Pattern.compile(
            "^(.*/etl/workflows/\\d+)/trend-card$");

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain chain) throws ServletException, IOException {
        if (!"GET".equalsIgnoreCase(request.getMethod()) || !isDocumentNavigation(request)) {
            chain.doFilter(request, response);
            return;
        }
        String context = request.getContextPath();
        String path = request.getRequestURI();
        if (context != null && !context.isEmpty() && path.startsWith(context)) {
            path = path.substring(context.length());
        }
        String query = request.getQueryString();
        String queryUrl = path + (query == null || query.isEmpty() ? "" : "?" + query);
        String stripped = com.qqmu.jync.service.auth.LoginRedirects.stripFragmentQuery(queryUrl);
        if (stripped != null) {
            response.sendRedirect((context == null ? "" : context) + stripped);
            return;
        }
        String parent = parentOf(path);
        if (parent == null) {
            chain.doFilter(request, response);
            return;
        }
        response.sendRedirect((context == null ? "" : context) + parent);
    }

    /** The full page a fragment belongs to, or {@code null} when the path is not a fragment. */
    static String parentOf(String path) {
        if (path == null) {
            return null;
        }
        Matcher matcher = PROJECT_FRAGMENT.matcher(path);
        if (matcher.matches()) {
            return matcher.group(1);
        }
        matcher = ETL_RUN_CARD.matcher(path);
        if (matcher.matches()) {
            return matcher.group(1);
        }
        matcher = ETL_TREND_CARD.matcher(path);
        if (matcher.matches()) {
            return matcher.group(1);
        }
        if (path.startsWith("/dashboard/")) {
            return "/dashboard";
        }
        return null;
    }

    /** A browser address-bar visit, as opposed to a fetch/XHR used by the card pollers. */
    static boolean isDocumentNavigation(HttpServletRequest request) {
        String mode = request.getHeader("Sec-Fetch-Mode");
        if (mode != null) {
            return "navigate".equalsIgnoreCase(mode);
        }
        String accept = request.getHeader("Accept");
        return accept != null && accept.contains("text/html")
                && request.getHeader("X-Requested-With") == null;
    }
}
