package com.qqmu.jync.config;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Caps the body of the public chat-bot callbacks (DingTalk/Feishu): the signature check happens
 * after the request body is read, so an unauthenticated caller could otherwise make the node
 * buffer arbitrary payloads. 64 KB is far above any real robot message.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class CallbackBodyLimitFilter extends OncePerRequestFilter {

    static final long MAX_BYTES = 64L * 1024;
    private static final String CALLBACK_PREFIX = "/api/integrations/";

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        int ctx = request.getContextPath() == null ? 0 : request.getContextPath().length();
        return path == null || !path.substring(ctx).startsWith(CALLBACK_PREFIX);
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain chain) throws ServletException, IOException {
        if (request.getContentLengthLong() > MAX_BYTES) {
            response.setStatus(HttpServletResponse.SC_REQUEST_ENTITY_TOO_LARGE);
            return;
        }
        chain.doFilter(new LimitedRequest(request, MAX_BYTES), response);
    }

    /** Chunked bodies carry no length: count while reading and abort past the cap. */
    private static final class LimitedRequest extends HttpServletRequestWrapper {
        private final long limit;

        LimitedRequest(HttpServletRequest request, long limit) {
            super(request);
            this.limit = limit;
        }

        @Override
        public java.io.BufferedReader getReader() throws IOException {
            String encoding = getCharacterEncoding();
            return new java.io.BufferedReader(encoding == null
                    ? new java.io.InputStreamReader(getInputStream(), StandardCharsets.UTF_8)
                    : new java.io.InputStreamReader(getInputStream(), encoding));
        }

        @Override
        public ServletInputStream getInputStream() throws IOException {
            ServletInputStream delegate = super.getInputStream();
            return new ServletInputStream() {
                private long read;

                @Override
                public boolean isFinished() {
                    return delegate.isFinished();
                }

                @Override
                public boolean isReady() {
                    return delegate.isReady();
                }

                @Override
                public void setReadListener(jakarta.servlet.ReadListener listener) {
                    delegate.setReadListener(listener);
                }

                @Override
                public int read() throws IOException {
                    int value = delegate.read();
                    if (value >= 0 && ++read > limit) {
                        throw new IOException("callback body exceeds " + limit + " bytes");
                    }
                    return value;
                }

                @Override
                public int read(byte[] buffer, int offset, int length) throws IOException {
                    int count = delegate.read(buffer, offset, length);
                    if (count > 0 && (read += count) > limit) {
                        throw new IOException("callback body exceeds " + limit + " bytes");
                    }
                    return count;
                }
            };
        }
    }
}
