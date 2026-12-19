package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class StaticAssetCacheFilterTest {

    private final StaticAssetCacheFilter filter = new StaticAssetCacheFilter();

    private String cacheControl(String method, String path, String version) throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest(method, path);
        request.setServletPath(path);
        if (version != null) {
            request.addParameter("v", version);
        }
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, new MockFilterChain());
        return response.getHeader("Cache-Control");
    }

    @Test
    void versionedScriptsStylesImagesAndVendorIconsAreImmutable() throws Exception {
        String immutable = "public, max-age=31536000, immutable";
        assertThat(cacheControl("GET", "/js/app.js", "1.0.0")).isEqualTo(immutable);
        assertThat(cacheControl("GET", "/css/app.css", "1.0.0")).isEqualTo(immutable);
        assertThat(cacheControl("GET", "/assets/github.svg", "1.0.0")).isEqualTo(immutable);
        assertThat(cacheControl("GET", "/vendor/favicon.svg", "1.0.0")).isEqualTo(immutable);
        assertThat(cacheControl("HEAD", "/vendor/favicon-32.png", "1.0.0")).isEqualTo(immutable);
    }

    @Test
    void unversionedOrNonReadRequestsKeepDefaultRevalidation() throws Exception {
        assertThat(cacheControl("GET", "/assets/github.svg", null)).isNull();
        assertThat(cacheControl("GET", "/vendor/favicon.svg", " ")).isNull();
        assertThat(cacheControl("POST", "/assets/github.svg", "1.0.0")).isNull();
        assertThat(cacheControl("GET", "/api/projects", "1.0.0")).isNull();
    }
}
