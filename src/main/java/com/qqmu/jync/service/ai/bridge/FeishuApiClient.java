package com.qqmu.jync.service.ai.bridge;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

import org.springframework.stereotype.Service;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Minimal Feishu Open Platform client for bot replies. The base URL is fixed to
 * {@code https://open.feishu.cn} (no user-supplied endpoint, no redirects), and credentials /
 * tokens never appear in logs. Tenant tokens are cached until shortly before expiry.
 */
@Service
@Slf4j
public class FeishuApiClient {

    static final String BASE_URL = "https://open.feishu.cn";
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final int MAX_RESPONSE_BYTES = 64 * 1024;

    private final String baseUrl;
    private final HttpClient client;
    private final ObjectMapper mapper = new ObjectMapper();

    public FeishuApiClient() {
        this(BASE_URL, HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build());
    }

    /** Test seam: points the client at a local HTTP server and injects the transport. */
    FeishuApiClient(String baseUrl, HttpClient client) {
        this.baseUrl = baseUrl.endsWith("/")
                ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.client = client;
    }

    private record CachedToken(String key, String token, long expiresAtMillis) {
    }

    private volatile CachedToken cachedToken;

    /** Sends one text message to a chat; returns true when Feishu accepted it. */
    public boolean sendText(String appId, String appSecret, String chatId, String text) {
        if (chatId == null || chatId.isBlank() || text == null || text.isBlank()) {
            return false;
        }
        String token = tenantToken(appId, appSecret, false);
        if (token == null) {
            return false;
        }
        Result result = sendWithToken(token, chatId, text);
        if (!result.ok() && result.refreshToken()) {
            token = tenantToken(appId, appSecret, true);
            if (token != null) {
                result = sendWithToken(token, chatId, text);
            }
        }
        if (!result.ok()) {
            log.warn("Feishu reply failed: {}", result.detail());
        }
        return result.ok();
    }

    private Result sendWithToken(String token, String chatId, String text) {
        ObjectNode content = mapper.createObjectNode();
        content.put("text", text);
        ObjectNode body = mapper.createObjectNode();
        body.put("receive_id", chatId);
        body.put("msg_type", "text");
        body.put("content", content.toString());
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + "/open-apis/im/v1/messages"
                            + "?receive_id_type=chat_id"))
                    .timeout(TIMEOUT)
                    .header("Authorization", "Bearer " + token)
                    .header("Content-Type", "application/json; charset=UTF-8")
                    .POST(HttpRequest.BodyPublishers.ofString(body.toString(),
                            StandardCharsets.UTF_8))
                    .build();
            HttpResponse<InputStream> response = client.send(request,
                    HttpResponse.BodyHandlers.ofInputStream());
            JsonNode root = parse(readBody(response));
            int code = codeOf(root);
            if (response.statusCode() >= 200 && response.statusCode() < 300 && code == 0) {
                return new Result(true, null, false);
            }
            boolean refresh = response.statusCode() == 401
                    || code == 99991661 || code == 99991663 || code == 99991664;
            String message = textOf(root, "msg", "message");
            return new Result(false, truncate("HTTP " + response.statusCode()
                    + (code == 0 ? "" : " code " + code)
                    + (message == null ? "" : ": " + message)), refresh);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Result(false, "interrupted", false);
        } catch (Exception e) {
            return new Result(false,
                    e.getClass().getSimpleName() + ": " + truncate(e.getMessage()), false);
        }
    }

    private String tenantToken(String appId, String appSecret, boolean forceRefresh) {
        if (appId == null || appId.isBlank() || appSecret == null || appSecret.isBlank()) {
            return null;
        }
        String key = tokenKey(appId, appSecret);
        long now = System.currentTimeMillis();
        CachedToken current = cachedToken;
        if (!forceRefresh && current != null && current.key().equals(key)
                && current.expiresAtMillis() > now) {
            return current.token();
        }
        try {
            ObjectNode body = mapper.createObjectNode();
            body.put("app_id", appId);
            body.put("app_secret", appSecret);
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl
                            + "/open-apis/auth/v3/tenant_access_token/internal"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json; charset=UTF-8")
                    .POST(HttpRequest.BodyPublishers.ofString(body.toString(),
                            StandardCharsets.UTF_8))
                    .build();
            HttpResponse<InputStream> response = client.send(request,
                    HttpResponse.BodyHandlers.ofInputStream());
            JsonNode root = parse(readBody(response));
            int code = codeOf(root);
            String token = textOf(root, "tenant_access_token");
            if (response.statusCode() < 200 || response.statusCode() >= 300
                    || code != 0 || token == null || token.isBlank()) {
                log.warn("Feishu tenant_access_token request failed: HTTP {} code {} {}",
                        response.statusCode(), code,
                        truncate(textOf(root, "msg", "message")));
                return null;
            }
            long expireSeconds = root.has("expire") && root.get("expire").isNumber()
                    ? root.get("expire").asLong() : 7200L;
            long safeMillis = Math.max(30L, expireSeconds - 60L) * 1000L;
            cachedToken = new CachedToken(key, token, now + safeMillis);
            return token;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (Exception e) {
            log.warn("Feishu tenant_access_token request failed: {}",
                    e.getClass().getSimpleName() + ": " + truncate(e.getMessage()));
            return null;
        }
    }

    private static String tokenKey(String appId, String appSecret) {
        return Integer.toHexString((appId + "\u0000" + appSecret).hashCode()) + ":"
                + appSecret.length();
    }

    private static String readBody(HttpResponse<InputStream> response) throws java.io.IOException {
        try (InputStream stream = response.body()) {
            return new String(stream.readNBytes(MAX_RESPONSE_BYTES), StandardCharsets.UTF_8);
        }
    }

    private JsonNode parse(String body) {
        if (body == null || body.isBlank()) {
            return null;
        }
        try {
            return mapper.readTree(body);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static int codeOf(JsonNode root) {
        if (root == null || !root.isObject()) {
            return -1;
        }
        JsonNode code = root.get("code");
        return code != null && code.isNumber() ? code.asInt() : 0;
    }

    private static String textOf(JsonNode root, String... fields) {
        if (root == null || !root.isObject()) {
            return null;
        }
        for (String field : fields) {
            JsonNode node = root.get(field);
            if (node != null && node.isString() && !node.asString().isBlank()) {
                return truncate(node.asString());
            }
        }
        return null;
    }

    private static String truncate(String value) {
        if (value == null) {
            return null;
        }
        String flat = value.replaceAll("[\\r\\n\\t]+", " ").trim();
        return flat.length() <= 240 ? flat : flat.substring(0, 240) + "…";
    }

    private record Result(boolean ok, String detail, boolean refreshToken) {
    }
}
