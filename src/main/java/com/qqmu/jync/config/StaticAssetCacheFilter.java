package com.qqmu.jync.config;

import java.io.IOException;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * Immutable caching for versioned static URLs ({@code /js/app.js?v=<build>},
 * {@code /css/app.css?v=...}, {@code /assets/...?...}, {@code /vendor/...?...}). Templates
 * stamp asset references with the build token ({@code assetVersion}), so a given URL's
 * content never changes — yet without an explicit header each navigation revalidated every
 * file. A year-long immutable header removes those round trips; unversioned requests (the
 * metadata error page, a hand-typed path) keep the default revalidation.
 */
@Component
@Order(Ordered.LOWEST_PRECEDENCE)
public class StaticAssetCacheFilter extends OncePerRequestFilter {

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain chain) throws ServletException, IOException {
        // Servlet path, not request URI: a deployment under server.servlet.context-path
        // would otherwise never match "/js/" and silently lose the immutable header.
        String path = request.getServletPath();
        String version = request.getParameter("v");
        boolean versioned = version != null && !version.isBlank();
        boolean staticAsset = path.startsWith("/js/") || path.startsWith("/css/")
                || path.startsWith("/assets/") || path.startsWith("/vendor/");
        if (versioned && staticAsset
                && ("GET".equals(request.getMethod()) || "HEAD".equals(request.getMethod()))) {
            response.setHeader("Cache-Control", "public, max-age=31536000, immutable");
        }
        chain.doFilter(request, response);
    }
}
