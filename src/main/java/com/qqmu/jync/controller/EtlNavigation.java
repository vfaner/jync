package com.qqmu.jync.controller;

import java.net.URI;
import java.net.URISyntaxException;

import jakarta.servlet.http.HttpServletRequest;

/**
 * Keeps ETL actions on the tab and filter state the user was looking at.
 *
 * <p>The list POSTs used to redirect to a bare {@code /etl}, which silently switched a batch
 * action to the task tab and dropped the search/filter/expanded-batch state. A list action now
 * returns to the referring {@code /etl} URL; create/edit forms carry an explicit
 * {@code returnTo} (the edit page's own referer would only lead back to the form).
 */
final class EtlNavigation {

    private EtlNavigation() {
    }

    /** Redirect to the referring ETL page, or {@code fallback} when there is none. */
    static String back(HttpServletRequest request, String fallback) {
        if (request == null) {
            return "redirect:" + fallback;
        }
        String referer = request.getHeader("Referer");
        if (referer == null || referer.isBlank()) {
            return "redirect:" + fallback;
        }
        try {
            URI uri = new URI(referer);
            if (uri.getScheme() != null
                    && !uri.getScheme().equalsIgnoreCase("http")
                    && !uri.getScheme().equalsIgnoreCase("https")) {
                return "redirect:" + fallback;
            }
            String host = uri.getHost();
            if (host != null) {
                // Behind a reverse proxy request.getServerName() can be the internal
                // address while the browser's Host/Referer carry the public one. Compare
                // against Host first, then fall back to the servlet's server identity.
                String expectedHost = request.getServerName();
                int expectedPort = request.getServerPort();
                String hostHeader = request.getHeader("Host");
                if (hostHeader != null && !hostHeader.isBlank()) {
                    String authority = hostHeader.trim();
                    if (authority.startsWith("[")) {
                        // IPv6 literal: [::1]:8443 — the closing bracket ends the host.
                        int end = authority.indexOf(']');
                        if (end > 0) {
                            expectedHost = authority.substring(0, end + 1);
                            if (authority.length() > end + 1
                                    && authority.charAt(end + 1) == ':') {
                                try {
                                    expectedPort = Integer.parseInt(
                                            authority.substring(end + 2));
                                } catch (NumberFormatException ignored) {
                                    // Keep the servlet port.
                                }
                            }
                        }
                    } else {
                        int colon = authority.lastIndexOf(':');
                        if (colon > 0) {
                            expectedHost = authority.substring(0, colon);
                            try {
                                expectedPort = Integer.parseInt(authority.substring(colon + 1));
                            } catch (NumberFormatException ignored) {
                                // Keep the servlet port.
                            }
                        } else {
                            expectedHost = authority;
                        }
                    }
                }
                if (!bareHost(host).equals(bareHost(expectedHost))) {
                    return "redirect:" + fallback;
                }
                if (uri.getPort() != -1 && uri.getPort() != expectedPort) {
                    return "redirect:" + fallback;
                }
            }
            String path = uri.getRawPath();
            String context = request.getContextPath() == null ? "" : request.getContextPath();
            String expected = context + "/etl";
            if (path == null || !(path.equals(expected) || path.startsWith(expected + "/"))) {
                return "redirect:" + fallback;
            }
            String relative = path.substring(context.length());
            String query = uri.getRawQuery();
            return "redirect:" + relative + (query == null ? "" : "?" + query);
        } catch (URISyntaxException e) {
            return "redirect:" + fallback;
        }
    }

    /** Compares hosts the same way whether the URI/servlet kept IPv6 brackets or not. */
    private static String bareHost(String host) {
        if (host == null) {
            return "";
        }
        String value = host.trim().toLowerCase(java.util.Locale.ROOT);
        if (value.startsWith("[") && value.endsWith("]")) {
            value = value.substring(1, value.length() - 1);
        }
        return value;
    }

    /**
     * A form-supplied return path, or {@code fallback}. Only a path-relative ETL URL is
     * accepted: an absolute URL (or a protocol-relative {@code //host}) would turn a save
     * into an open redirect.
     */
    static String safeReturnTo(String value, String fallback) {
        if (value == null || value.isBlank()) {
            return fallback;
        }
        String path = value.trim();
        int queryAt = path.indexOf('?');
        String pathOnly = queryAt < 0 ? path : path.substring(0, queryAt);
        if (!(pathOnly.equals("/etl") || pathOnly.startsWith("/etl/"))
                || pathOnly.startsWith("//")
                || pathOnly.contains("..")
                || pathOnly.contains("://")
                || path.indexOf('\\') >= 0
                || path.indexOf('\r') >= 0
                || path.indexOf('\n') >= 0) {
            return fallback;
        }
        return path;
    }

    static String returnTo(String value, String fallback) {
        return "redirect:" + safeReturnTo(value, fallback);
    }
}
