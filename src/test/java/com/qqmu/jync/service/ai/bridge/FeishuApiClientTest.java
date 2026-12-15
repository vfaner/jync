package com.qqmu.jync.service.ai.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpServer;

class FeishuApiClientTest {

    @Test
    void acquiresTokenOnceAndSendsTheExpectedMessagePayload() throws Exception {
        AtomicInteger tokenCalls = new AtomicInteger();
        AtomicReference<String> sentBody = new AtomicReference<>();
        AtomicReference<String> authHeader = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/open-apis/auth/v3/tenant_access_token/internal", exchange -> {
            tokenCalls.incrementAndGet();
            byte[] response = "{\"code\":0,\"tenant_access_token\":\"t-1\",\"expire\":7200}"
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.createContext("/open-apis/im/v1/messages", exchange -> {
            authHeader.set(exchange.getRequestHeaders().getFirst("Authorization"));
            sentBody.set(new String(exchange.getRequestBody().readAllBytes(),
                    StandardCharsets.UTF_8));
            byte[] response = "{\"code\":0,\"msg\":\"success\"}"
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            FeishuApiClient client = new FeishuApiClient(
                    "http://127.0.0.1:" + server.getAddress().getPort(),
                    HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build());

            assertThat(client.sendText("app", "secret", "oc_1", "你好")).isTrue();
            assertThat(client.sendText("app", "secret", "oc_1", "再见")).isTrue();

            assertThat(tokenCalls.get()).isEqualTo(1);
            assertThat(authHeader.get()).isEqualTo("Bearer t-1");
            assertThat(sentBody.get())
                    .contains("\"receive_id\":\"oc_1\"")
                    .contains("\"msg_type\":\"text\"")
                    .contains("{\\\"text\\\":\\\"再见\\\"}");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void missingCredentialsFailWithoutNetwork() {
        FeishuApiClient client = new FeishuApiClient("http://127.0.0.1:1",
                HttpClient.newHttpClient());
        assertThat(client.sendText("", "", "oc_1", "hi")).isFalse();
        assertThat(client.sendText("app", "secret", "", "hi")).isFalse();
    }
}
