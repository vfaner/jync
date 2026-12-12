package com.qqmu.jync.service.version;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * The official site's artifact manifest ({@code release-artifact.json}): the SHA-256 of the
 * jar published for one version. It exists because the Chinese mirror's API carries no
 * digest, so without it a same-version re-upload can only be detected by byte count.
 *
 * <p>The URL is a fixed, compiled-in HTTPS endpoint — never user input — so there is no SSRF
 * surface. The body is read with a hard 4 KB cap (streamed, not fully buffered) and parsed as
 * one JSON object; a missing/malformed manifest or a version mismatch answers {@code null}
 * and the caller falls back to its other evidence. Positive answers cache 10 minutes, misses
 * 1 minute.
 */
@Slf4j
@Component
public class OfficialArtifactManifest {

    static final String OFFICIAL_ARTIFACT_URL =
            "https://jync.qqmu.com/release-artifact.json";
    private static final int MAX_BODY_BYTES = 4096;
    private static final long POSITIVE_TTL_MS = 10 * 60_000L;
    private static final long MISS_TTL_MS = 60_000L;
    private static final Pattern SHA256 = Pattern.compile("^[0-9a-f]{64}$");
    private static final ObjectMapper JSON = new ObjectMapper();

    private final HttpClient http;
    private final Map<String, CachedDigest> cache = new ConcurrentHashMap<>();

    public OfficialArtifactManifest(
            @Value("${app.update-check.timeout-ms:5000}") long timeoutMs) {
        Duration timeout = Duration.ofMillis(Math.max(1L, timeoutMs));
        this.http = HttpClient.newBuilder()
                .connectTimeout(timeout)
                // Apex→www or CDN normalisation is common; without this the fallback is
                // silently inert because only 200 is accepted below.
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
        this.timeout = timeout;
    }

    private final Duration timeout;

    /** SHA-256 for the published jar of {@code version}, or null when unavailable. */
    public String sha256(String version) {
        String wanted = normalizeVersion(version);
        if (wanted == null) {
            return null;
        }
        long now = System.currentTimeMillis();
        CachedDigest cached = cache.get(wanted);
        if (cached != null && now - cached.at < (cached.sha == null
                ? MISS_TTL_MS : POSITIVE_TTL_MS)) {
            return cached.sha;
        }
        String sha = fetch(wanted);
        cache.put(wanted, new CachedDigest(sha, now));
        return sha;
    }

    private String fetch(String version) {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(OFFICIAL_ARTIFACT_URL))
                    .timeout(timeout)
                    .header("User-Agent", "jync-update-check")
                    .GET()
                    .build();
            HttpResponse<InputStream> response =
                    http.send(request, HttpResponse.BodyHandlers.ofInputStream());
            if (response.statusCode() != 200) {
                closeQuietly(response.body());
                return null;
            }
            String body;
            try (InputStream in = response.body()) {
                byte[] bytes = in.readNBytes(MAX_BODY_BYTES + 1);
                if (bytes.length > MAX_BODY_BYTES) {
                    return null;
                }
                body = new String(bytes, StandardCharsets.UTF_8);
            }
            return parse(body, version);
        } catch (Exception e) {
            log.debug("Official artifact manifest fetch failed: {}", e.toString());
            return null;
        }
    }

    private static void closeQuietly(InputStream in) {
        try {
            if (in != null) {
                in.close();
            }
        } catch (Exception ignored) {
            // Nothing to do.
        }
    }

    /** Parses one manifest object; package-private so the field/version rules are testable. */
    static String parse(String body, String version) {
        String wanted = normalizeVersion(version);
        if (wanted == null || body == null || body.isBlank()) {
            return null;
        }
        try {
            JsonNode root = JSON.readTree(body);
            if (root == null || !root.isObject()) {
                return null;
            }
            String manifestVersion = root.path("version").asString(null);
            String sha = root.path("sha256").asString(null);
            if (manifestVersion == null || sha == null) {
                return null;
            }
            if (!wanted.equals(normalizeVersion(manifestVersion))) {
                return null;
            }
            String digest = sha.trim().toLowerCase(Locale.ROOT);
            return SHA256.matcher(digest).matches() ? digest : null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    static String normalizeVersion(String version) {
        if (version == null) {
            return null;
        }
        String v = version.trim();
        if (v.startsWith("v") || v.startsWith("V")) {
            v = v.substring(1);
        }
        return v.isEmpty() ? null : v;
    }

    private record CachedDigest(String sha, long at) {
    }
}
