package com.qqmu.jync.service.auth;

import java.net.URI;
import java.util.regex.Pattern;

import jakarta.servlet.http.HttpServletRequest;

/**
 * Shared rules for resuming a pre-login URL after authentication.
 *
 * <p>Both the local form login ({@code SecurityConfig}'s request cache) and the external
 * OA/ticket sign-in ({@link ExternalSessionSignIn}) must apply the same rules: a polling
 * fragment is not a page, and a {@code /?denied} URL is a banner for a signed-in user rather
 * than a legitimate landing page. Replaying either after login makes an administrator land
 * on a bare card or under a "no permission" dialog that was never true.
 */
public final class LoginRedirects {

    /** Polling fragment paths: they render a card, never a full page shell. */
    private static final Pattern FRAGMENT_PATH = Pattern.compile(
            ".*/projects/\\d+/(?:cdc-card|full-load-card|mq-card|fanout-status)"
                    + "|.*/dashboard/(?:resource-gauges|live-stats|activity-feed|activity-series)"
                    + "|.*/etl/workflows/runs/\\d+/card"
                    + "|.*/etl/workflows/\\d+/trend-card");

    /** Query values used by controllers that render a bare card for background polling. */
    private static final java.util.Set<String> QUERY_FRAGMENT_VALUES =
            java.util.Set.of("log-card", "etl-live");

    private LoginRedirects() {
    }

    /** True when this request is worth resuming after sign-in: a top-level document navigation. */
    public static boolean isResumableNavigation(HttpServletRequest request) {
        if (!"GET".equalsIgnoreCase(request.getMethod())) {
            return false;
        }
        String mode = request.getHeader("Sec-Fetch-Mode");
        if (mode != null && !"navigate".equalsIgnoreCase(mode)) {
            return false;
        }
        String accept = request.getHeader("Accept");
        return accept == null || accept.contains("text/html");
    }

    /**
     * Whether the URL points at a polling fragment rather than a page that renders a shell.
     * Besides dedicated fragment endpoints, several pages return a bare card when the
     * {@code fragment} query parameter is present ({@code change-logs?fragment=log-card},
     * {@code etl?fragment=etl-live}); those URLs must never become a post-login destination
     * or be replayed as a top-level navigation.
     */
    public static boolean isFragmentUrl(String url) {
        if (url == null) {
            return false;
        }
        String path = stripQueryAndFragment(url);
        int scheme = path.indexOf("://");
        if (scheme >= 0) {
            int slash = path.indexOf('/', scheme + 3);
            path = slash >= 0 ? path.substring(slash) : "/";
        }
        return FRAGMENT_PATH.matcher(path).matches() || carriesFragmentQuery(url);
    }

    /**
     * Removes the {@code fragment} query parameter from a query-fragment URL, preserving
     * other parameters and any path. Returns {@code null} when the URL is not a query
     * fragment, so callers can fall back to their normal routing.
     */
    public static String stripFragmentQuery(String url) {
        if (!carriesFragmentQuery(url)) {
            return null;
        }
        int mark = url.indexOf('?');
        int hash = url.indexOf('#', mark + 1);
        String path = url.substring(0, mark);
        String query = url.substring(mark + 1, hash < 0 ? url.length() : hash);
        StringBuilder kept = new StringBuilder();
        for (String pair : query.split("&")) {
            if (pair.isEmpty()) {
                continue;
            }
            int equals = pair.indexOf('=');
            String name = equals < 0 ? pair : pair.substring(0, equals);
            if ("fragment".equals(name)) {
                continue;
            }
            if (kept.length() > 0) {
                kept.append('&');
            }
            kept.append(pair);
        }
        return path + (kept.length() > 0 ? "?" + kept : "")
                + (hash < 0 ? "" : url.substring(hash));
    }

    private static boolean carriesFragmentQuery(String url) {
        if (url == null) {
            return false;
        }
        int mark = url.indexOf('?');
        if (mark < 0) {
            return false;
        }
        String query = url.substring(mark + 1);
        int fragment = query.indexOf('#');
        if (fragment >= 0) {
            query = query.substring(0, fragment);
        }
        for (String pair : query.split("&")) {
            int equals = pair.indexOf('=');
            if (equals <= 0) {
                continue;
            }
            if ("fragment".equals(pair.substring(0, equals))
                    && QUERY_FRAGMENT_VALUES.contains(pair.substring(equals + 1))) {
                return true;
            }
        }
        return false;
    }

    private static String stripQueryAndFragment(String url) {
        String path = url;
        int cut = path.length();
        int query = path.indexOf('?');
        if (query >= 0 && query < cut) {
            cut = query;
        }
        int fragment = path.indexOf('#');
        if (fragment >= 0 && fragment < cut) {
            cut = fragment;
        }
        return path.substring(0, cut);
    }

    /** Whether a URL's query names {@code denied}, the home page's banner trigger. */
    public static boolean carriesDeniedFlag(String url) {
        if (url == null) {
            return false;
        }
        int mark = url.indexOf('?');
        if (mark < 0) {
            return false;
        }
        String query = url.substring(mark + 1);
        int fragment = query.indexOf('#');
        if (fragment >= 0) {
            query = query.substring(0, fragment);
        }
        for (String pair : query.split("&")) {
            int equals = pair.indexOf('=');
            String name = equals < 0 ? pair : pair.substring(0, equals);
            if ("denied".equals(name)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Reduces a stored redirect URL to a local path. A redirect target taken from session state
     * is still reduced so no stored absolute URL or protocol-relative one can send the browser
     * to another host.
     */
    public static String localPath(String redirectUrl) {
        if (redirectUrl == null) {
            return "/";
        }
        try {
            URI uri = URI.create(redirectUrl);
            String path = uri.getRawPath();
            if (path == null || !path.startsWith("/") || path.startsWith("//")) {
                return "/";
            }
            String query = uri.getRawQuery();
            return query == null ? path : path + "?" + query;
        } catch (IllegalArgumentException ex) {
            return "/";
        }
    }

    /** A local, replayable landing path; denied banners and bare polling fragments fall home. */
    public static String replayable(String redirectUrl) {
        String path = localPath(redirectUrl);
        return isFragmentUrl(path) || carriesDeniedFlag(path) ? "/" : path;
    }
}
