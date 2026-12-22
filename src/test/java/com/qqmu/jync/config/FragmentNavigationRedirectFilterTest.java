package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

/** 片段接口只服务轮询；地址栏直接打开时跳回完整页面。 */
class FragmentNavigationRedirectFilterTest {

    private final FragmentNavigationRedirectFilter filter = new FragmentNavigationRedirectFilter();

    @Test
    void aDocumentVisitToTheCdcCardGoesBackToTheProjectPage() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/projects/3/cdc-card");
        request.addHeader("Accept", "text/html,application/xhtml+xml");
        request.addHeader("Sec-Fetch-Mode", "navigate");
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, new MockFilterChain());

        assertThat(response.getRedirectedUrl()).isEqualTo("/projects/3");
    }

    @Test
    void theContextPathIsKeptWhenRedirecting() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/jync/projects/3/cdc-card");
        request.setContextPath("/jync");
        request.addHeader("Accept", "text/html");
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, new MockFilterChain());

        assertThat(response.getRedirectedUrl()).isEqualTo("/jync/projects/3");
    }

    @Test
    void aFragmentPollKeepsReachingTheController() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/projects/3/cdc-card");
        request.addHeader("Accept", "*/*");
        request.addHeader("Sec-Fetch-Mode", "cors");
        MockHttpServletResponse response = new MockHttpServletResponse();
        MockFilterChain chain = new MockFilterChain();

        filter.doFilter(request, response, chain);

        assertThat(response.getRedirectedUrl()).isNull();
        assertThat(chain.getRequest()).isNotNull();
    }

    @Test
    void dashboardAndEtlFragmentsAlsoGoBackToTheirParents() throws Exception {
        assertThat(redirectFor("/dashboard/live-stats")).isEqualTo("/dashboard");
        assertThat(redirectFor("/etl/workflows/runs/9/card")).isEqualTo("/etl/workflows");
        assertThat(redirectFor("/etl/workflows/7/trend-card")).isEqualTo("/etl/workflows/7");
    }

    @Test
    void aRealPageIsNeverRedirected() throws Exception {
        assertThat(redirectFor("/projects/3")).isNull();
        assertThat(redirectFor("/dashboard")).isNull();
        assertThat(redirectFor("/etl/workflows/7")).isNull();
    }

    @Test
    void queryFragmentNavigationsDropOnlyTheFragmentParameter() throws Exception {
        MockHttpServletRequest changeLogs =
                new MockHttpServletRequest("GET", "/change-logs");
        changeLogs.setQueryString("fragment=log-card&continue");
        changeLogs.addHeader("Accept", "text/html");
        MockHttpServletResponse logsResponse = new MockHttpServletResponse();

        filter.doFilter(changeLogs, logsResponse, new MockFilterChain());

        assertThat(logsResponse.getRedirectedUrl()).isEqualTo("/change-logs?continue");

        MockHttpServletRequest etl = new MockHttpServletRequest("GET", "/etl");
        etl.setQueryString("view=TASKS&fragment=etl-live");
        etl.addHeader("Accept", "text/html");
        MockHttpServletResponse etlResponse = new MockHttpServletResponse();

        filter.doFilter(etl, etlResponse, new MockFilterChain());

        assertThat(etlResponse.getRedirectedUrl()).isEqualTo("/etl?view=TASKS");
    }

    @Test
    void aQueryFragmentPollStillReachesTheController() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/change-logs");
        request.setQueryString("fragment=log-card");
        request.addHeader("Accept", "*/*");
        request.addHeader("Sec-Fetch-Mode", "cors");
        MockHttpServletResponse response = new MockHttpServletResponse();
        MockFilterChain chain = new MockFilterChain();

        filter.doFilter(request, response, chain);

        assertThat(response.getRedirectedUrl()).isNull();
        assertThat(chain.getRequest()).isNotNull();
    }

    private String redirectFor(String uri) throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", uri);
        request.addHeader("Accept", "text/html");
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, new MockFilterChain());
        return response.getRedirectedUrl();
    }
}
