package com.qqmu.jync.service.version;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.regex.Pattern;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * The official site's artifact manifest ({@code release-artifact.json}): the version, SHA-256
 * and size of the jar published for the current release. It exists because the Chinese
 * mirror's API carries no digest, and it also acts as a rate-limit-free release source for
 * in-app upgrades.
 *
 * <p>The URL is a fixed, compiled-in HTTPS endpoint — never user input — so there is no SSRF
 * surface. The body is read with a hard 4 KB cap (streamed, not fully buffered) and parsed as
 * one JSON object; a missing/malformed manifest answers {@code null}. Positive answers cache
 * 10 minutes, misses 1 minute.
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
    private static final DateTimeFormatter UPDATED_AT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");

    /** One parsed manifest; fields are normalized and already validated. */
    public record Manifest(String version, String sha256, Long sizeBytes, Instant updatedAt) {
        public String tag() {
            return "v" + version;
        }
    }

    private final HttpClient http;
    private final Duration timeout;
    private volatile CachedManifest cached;

    public OfficialArtifactManifest(
            @Value("${app.update-check.timeout-ms:5000}") long timeoutMs) {
        Duration timeout = Duration.ofMillis(Math.max(1L, timeoutMs));
        this.timeout = timeout;
        this.http = HttpClient.newBuilder()
                .connectTimeout(timeout)
                // Apex→www or CDN normalisation is common; without this the fallback is
                // silently inert because only 200 is accepted below.
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
    }

    /** The current published manifest, or null when the site is unreachable/malformed. */
    public Manifest current() {
        long now = System.currentTimeMillis();
        CachedManifest entries = cached;
        if (entries != null && now - entries.at() < (entries.manifest() == null
                ? MISS_TTL_MS : POSITIVE_TTL_MS)) {
            return entries.manifest();
        }
        Manifest fetched = fetch();
        cached = new CachedManifest(fetched, now);
        return fetched;
    }

    /**
     * Ignores both positive and negative cache entries. Used when an administrator explicitly
     * clicks upgrade: a recent failed background check must not turn the retry into an
     * instant stale failure.
     */
    public Manifest refresh() {
        Manifest fetched = fetch();
        cached = new CachedManifest(fetched, System.currentTimeMillis());
        return fetched;
    }

    /**
     * Like {@link #refresh()} but lets the caller tell a timeout/network failure from a
     * malformed manifest, so an explicit in-app upgrade can report the real reason.
     */
    public Manifest refreshChecked() throws Exception {
        Manifest fetched = fetchChecked();
        cached = new CachedManifest(fetched, System.currentTimeMillis());
        return fetched;
    }

    /** SHA-256 for the published jar of {@code version}, or null when unavailable. */
    public String sha256(String version) {
        String wanted = normalizeVersion(version);
        if (wanted == null) {
            return null;
        }
        Manifest manifest = current();
        return manifest != null && wanted.equals(manifest.version())
                ? manifest.sha256() : null;
    }

    private Manifest fetch() {
        try {
            return fetchChecked();
        } catch (Exception e) {
            log.debug("Official artifact manifest fetch failed: {}", e.toString());
            return null;
        }
    }

    private Manifest fetchChecked() throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(OFFICIAL_ARTIFACT_URL))
                .timeout(timeout)
                .header("User-Agent", "jync-update-check")
                .GET()
                .build();
        HttpResponse<InputStream> response =
                http.send(request, HttpResponse.BodyHandlers.ofInputStream());
        if (response.statusCode() != 200) {
            closeQuietly(response.body());
            throw new java.io.IOException("Official site manifest HTTP "
                    + response.statusCode());
        }
        String body;
        try (InputStream in = response.body()) {
            byte[] bytes = in.readNBytes(MAX_BODY_BYTES + 1);
            if (bytes.length > MAX_BODY_BYTES) {
                throw new java.io.IOException("Official site manifest is larger than "
                        + MAX_BODY_BYTES + " bytes");
            }
            body = new String(bytes, StandardCharsets.UTF_8);
        }
        Manifest manifest = parseManifest(body);
        if (manifest == null) {
            throw new java.io.IOException("Official site manifest is malformed");
        }
        return manifest;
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
    static Manifest parseManifest(String body) {
        if (body == null || body.isBlank()) {
            return null;
        }
        try {
            JsonNode root = JSON.readTree(body);
            if (root == null || !root.isObject()) {
                return null;
            }
            String version = normalizeVersion(root.path("version").asString(null));
            String sha = root.path("sha256").asString(null);
            if (version == null || sha == null) {
                return null;
            }
            String digest = sha.trim().toLowerCase(Locale.ROOT);
            if (!SHA256.matcher(digest).matches()) {
                return null;
            }
            Long size = null;
            JsonNode sizeNode = root.get("sizeBytes");
            if (sizeNode != null && sizeNode.isNumber() && sizeNode.asLong() > 0L) {
                size = sizeNode.asLong();
            }
            Instant updatedAt = null;
            String updated = root.path("updatedAt").asString(null);
            if (updated != null && !updated.isBlank()) {
                try {
                    updatedAt = LocalDateTime.parse(updated.trim(), UPDATED_AT)
                            .atZone(ZoneId.systemDefault()).toInstant();
                } catch (DateTimeParseException ignored) {
                    // Display metadata only; the manifest is still usable without it.
                }
            }
            return new Manifest(version, digest, size, updatedAt);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * Parses one manifest object for a specific version; package-private so the old
     * field/version contract stays directly testable.
     */
    static String parse(String body, String version) {
        String wanted = normalizeVersion(version);
        if (wanted == null) {
            return null;
        }
        Manifest manifest = parseManifest(body);
        return manifest != null && wanted.equals(manifest.version())
                ? manifest.sha256() : null;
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

    private record CachedManifest(Manifest manifest, long at) {
    }
}
