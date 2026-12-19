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

    /** Whether the URL points at a polling fragment rather than a page that renders a shell. */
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
        return FRAGMENT_PATH.matcher(path).matches();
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
