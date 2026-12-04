package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

class EtlNavigationTest {

    @Test
    void aListActionReturnsToTheTabAndFiltersItCameFrom() {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.setContextPath("/app");
        request.setServerName("localhost");
        request.setServerPort(8443);
        request.addHeader("Referer",
                "http://localhost:8443/app/etl?view=BATCHES&expandedBatchId=5&page=2&size=10");

        assertThat(EtlNavigation.back(request, "/etl"))
                .isEqualTo("redirect:/etl?view=BATCHES&expandedBatchId=5&page=2&size=10");
    }

    @Test
    void anIpv6HostHeaderDoesNotLoseTheBatchState() {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.setServerName("[::1]");
        request.setServerPort(8443);
        request.addHeader("Host", "[::1]:8443");
        request.addHeader("Referer",
                "https://[::1]:8443/etl?view=BATCHES&expandedBatchId=5");

        assertThat(EtlNavigation.back(request, "/etl"))
                .isEqualTo("redirect:/etl?view=BATCHES&expandedBatchId=5");
    }

    @Test
    void aForeignOrMissingRefererFallsBackToThePageDefault() {
        MockHttpServletRequest foreign = new MockHttpServletRequest();
        foreign.addHeader("Referer", "https://example.com/etl?view=BATCHES");
        assertThat(EtlNavigation.back(foreign, "/etl")).isEqualTo("redirect:/etl");

        assertThat(EtlNavigation.back(new MockHttpServletRequest(), "/etl"))
                .isEqualTo("redirect:/etl");
    }

    @Test
    void onlyPathRelativeEtlReturnPathsAreAccepted() {
        assertThat(EtlNavigation.returnTo("/etl?view=BATCHES&page=2", "/etl"))
                .isEqualTo("redirect:/etl?view=BATCHES&page=2");
        assertThat(EtlNavigation.returnTo("https://evil.example/etl", "/etl"))
                .isEqualTo("redirect:/etl");
        assertThat(EtlNavigation.returnTo("//evil.example/etl", "/etl"))
                .isEqualTo("redirect:/etl");
        assertThat(EtlNavigation.returnTo("/etl\\..\\evil", "/etl"))
                .isEqualTo("redirect:/etl");
        assertThat(EtlNavigation.returnTo("/etl/../admin", "/etl"))
                .isEqualTo("redirect:/etl");
    }
}
