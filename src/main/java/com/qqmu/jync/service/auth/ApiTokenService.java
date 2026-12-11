package com.qqmu.jync.service.auth;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ApiToken;
import com.qqmu.jync.repository.ApiTokenRepository;

import lombok.extern.slf4j.Slf4j;

/**
 * Issues and verifies the bearer tokens of the Open API.
 *
 * <p>The secret leaves this service exactly once, at creation; everything persisted is its
 * SHA-256. Verification is a hash lookup plus a revocation/expiry check, and the "last used"
 * stamp is throttled to one write per minute per token so a busy integration does not turn
 * every API call into a metadata-store update.
 */
@Slf4j
@Service
public class ApiTokenService {

    public static final List<String> ALL_SCOPES = List.of("read", "run", "write");
    private static final String PREFIX_LITERAL = "jync_";
    private static final long LAST_USED_THROTTLE_MS = 60_000L;

    private final ApiTokenRepository tokens;
    /**
     * 国密模式下新令牌用 SM3 摘要存储。可选注入：手工构造的测试与历史路径没有该配置，
     * 按 SHA-256 处理；验证端两种摘要都会尝试，所以切换套件不会让旧令牌失效。
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.config.SyncProperties properties;
    /** Runtime suite switch (系统配置); absent reads the yml value. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.CryptoSuiteResolver suiteResolver;

    private final SecureRandom random = new SecureRandom();
    private final Map<Long, Long> lastUsedWrite = new ConcurrentHashMap<>();

    public ApiTokenService(ApiTokenRepository tokens) {
        this.tokens = tokens;
    }

    public record Issued(ApiToken token, String plaintext) {
    }

    @Transactional
    public Issued create(String name, List<String> scopes, Instant expiresAt,
                         String description, AccessGuard actor) {
        String cleanName = name == null ? "" : name.trim();
        if (cleanName.isEmpty() || cleanName.length() > 128) {
            throw new IllegalArgumentException("error.openapi.token.name");
        }
        if (tokens.countByNameIgnoreCase(cleanName) > 0) {
            throw new IllegalArgumentException("error.openapi.token.duplicate");
        }
        List<String> cleanScopes = normalizeScopes(scopes);
        if (cleanScopes.isEmpty()) {
            throw new IllegalArgumentException("error.openapi.token.scopes");
        }
        String plaintext = PREFIX_LITERAL + randomHex(40);
        ApiToken token = new ApiToken();
        token.setName(cleanName);
        token.setPrefix(plaintext.substring(0, 12));
        token.setTokenHash(hashFor(plaintext));
        token.setScopes(String.join(",", cleanScopes));
        token.setOwnerUsername(actor.username());
        token.setCreatedAt(Instant.now());
        token.setExpiresAt(expiresAt);
        token.setRevoked(false);
        String cleanDescription = description == null || description.isBlank()
                ? null : description.trim();
        if (cleanDescription != null && cleanDescription.length() > 512) {
            throw new IllegalArgumentException("error.openapi.token.description");
        }
        token.setDescription(cleanDescription);
        return new Issued(tokens.save(token), plaintext);
    }

    public List<ApiToken> findAll() {
        return tokens.findAllByOrderByIdDesc();
    }

    /**
     * Compromise-response companion of {@code UserAdminService.resetPassword}: tokens were
     * issued under the password being retired, so they must not outlive it — kicking every
     * HTTP session while a stolen token keeps answering {@code /open-api/**} would leave the
     * reset half-done. Returns how many live tokens were revoked.
     */
    @Transactional
    public int revokeAllForOwner(String ownerUsername) {
        List<ApiToken> owned = tokens.findByOwnerUsernameAndRevokedFalse(ownerUsername);
        for (ApiToken token : owned) {
            token.setRevoked(true);
        }
        tokens.saveAll(owned);
        return owned.size();
    }

    @Transactional
    public void revoke(Long id, AccessGuard actor) {
        ApiToken token = tokens.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.openapi.token.missing"));
        actor.requireEditable(token.getOwnerUsername());
        token.setRevoked(true);
        tokens.save(token);
    }

    @Transactional
    public void delete(Long id, AccessGuard actor) {
        ApiToken token = tokens.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.openapi.token.missing"));
        actor.requireEditable(token.getOwnerUsername());
        tokens.delete(token);
    }

    /** The token behind a presented secret, empty when it is unknown, revoked or expired. */
    public Optional<ApiToken> verify(String plaintext) {
        if (plaintext == null || !plaintext.startsWith(PREFIX_LITERAL)) {
            return Optional.empty();
        }
        // Both digests are tried: tokens issued before a suite switch carry the other one.
        Optional<ApiToken> found = tokens.findByTokenHash(sha256(plaintext));
        if (found.isEmpty()) {
            found = tokens.findByTokenHash(sm3(plaintext));
        }
        if (found.isEmpty()) {
            return Optional.empty();
        }
        ApiToken token = found.get();
        if (Boolean.TRUE.equals(token.getRevoked())) {
            return Optional.empty();
        }
        if (token.getExpiresAt() != null && token.getExpiresAt().isBefore(Instant.now())) {
            return Optional.empty();
        }
        touch(token);
        return Optional.of(token);
    }

    public static List<String> scopesOf(ApiToken token) {
        List<String> scopes = new ArrayList<>();
        for (String part : token.getScopes().split(",")) {
            if (!part.isBlank()) {
                scopes.add(part.trim().toLowerCase(Locale.ROOT));
            }
        }
        return scopes;
    }

    private void touch(ApiToken token) {
        long now = System.currentTimeMillis();
        Long previous = lastUsedWrite.get(token.getId());
        if (previous != null && now - previous < LAST_USED_THROTTLE_MS) {
            return;
        }
        lastUsedWrite.put(token.getId(), now);
        try {
            // Re-read before writing: saving the verify-time snapshot would write
            // revoked=false back over a revocation that landed in between.
            ApiToken fresh = tokens.findById(token.getId()).orElse(null);
            if (fresh == null || Boolean.TRUE.equals(fresh.getRevoked())) {
                return;
            }
            fresh.setLastUsedAt(Instant.now());
            tokens.save(fresh);
        } catch (RuntimeException e) {
            log.debug("Could not stamp the last-used time of API token {}: {}",
                    token.getId(), e.getMessage());
        }
    }

    private static List<String> normalizeScopes(List<String> scopes) {
        List<String> clean = new ArrayList<>();
        if (scopes != null) {
            for (String scope : scopes) {
                String value = scope == null ? "" : scope.trim().toLowerCase(Locale.ROOT);
                if (ALL_SCOPES.contains(value) && !clean.contains(value)) {
                    clean.add(value);
                }
            }
        }
        return clean;
    }

    private String randomHex(int chars) {
        byte[] bytes = new byte[chars / 2];
        random.nextBytes(bytes);
        return hex(bytes);
    }

    /** The digest new tokens are stored under: SM3 when the runtime suite is {@code gm}. */
    private String hashFor(String value) {
        com.qqmu.jync.service.settings.CryptoSuiteResolver resolver = suiteResolver;
        boolean gm = resolver != null ? resolver.gm()
                : properties != null && "gm".equalsIgnoreCase(properties.getCryptoSuite());
        return gm ? sm3(value) : sha256(value);
    }

    public static String sha256(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return hex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    /**
     * SM3 digest, 256 bits — the same hex length as SHA-256, so the existing hash column and
     * its unique index need no migration.
     */
    public static String sm3(String value) {
        com.qqmu.jync.util.CryptoProviders.ensure();
        try {
            java.security.MessageDigest digest = java.security.MessageDigest.getInstance(
                    "SM3", org.bouncycastle.jce.provider.BouncyCastleProvider.PROVIDER_NAME);
            return hex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException("SM3 is unavailable", e);
        }
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }
}
