package com.qqmu.jync.service.settings;

import java.util.Locale;

import org.springframework.stereotype.Component;

import com.qqmu.jync.config.SyncProperties;

import lombok.extern.slf4j.Slf4j;

/**
 * Which digest/encryption suite new writes use: {@code default} (AES-256-GCM / SHA-256) or
 * {@code gm} (SM4-GCM / SM3).
 *
 * <p>Priority: the value saved on 系统配置 (runtime switch, takes effect on the next write) →
 * {@code sync.crypto-suite} in application.yml → {@code default}. The database lookup is cached
 * for a few seconds and invalidated by {@link SystemSettingService#revision()}, the same pattern
 * the HTTPS and connection-details resolvers use; other nodes converge when their TTL lapses.
 *
 * <p>Existing ciphertext is not affected: {@code enc:sm4:} values are recognised by prefix and
 * {@code enc:} values keep decrypting with AES, and API tokens are verified against both
 * digests. Switching suites therefore needs no data migration.
 */
@Component
@Slf4j
public class CryptoSuiteResolver {

    private static final long DEFAULT_TTL_MILLIS = 5_000L;

    private final SystemSettingService settings;
    private final boolean configuredGm;
    private final long ttlMillis;

    private volatile Boolean cached;
    private volatile long cachedAtMillis;
    private volatile long cachedRevision = -1;

    @org.springframework.beans.factory.annotation.Autowired
    public CryptoSuiteResolver(SystemSettingService settings, SyncProperties properties) {
        this(settings, properties, DEFAULT_TTL_MILLIS);
    }

    CryptoSuiteResolver(SystemSettingService settings, SyncProperties properties,
                        long ttlMillis) {
        this.settings = settings;
        this.configuredGm = properties != null
                && "gm".equalsIgnoreCase(properties.getCryptoSuite());
        this.ttlMillis = ttlMillis;
    }

    /** True when new secrets, token digests and webhook signatures use the SM4/SM3 suite. */
    public boolean gm() {
        long revision = settings.revision();
        long now = System.currentTimeMillis();
        Boolean current = cached;
        if (current != null && cachedRevision == revision
                && now - cachedAtMillis < ttlMillis) {
            return current;
        }
        boolean value = parse(settings.findValue(SystemSettingKey.SECURITY_CRYPTO_SUITE.key()))
                .orElse(configuredGm);
        cached = value;
        cachedAtMillis = now;
        cachedRevision = revision;
        return value;
    }

    private static java.util.Optional<Boolean> parse(java.util.Optional<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return java.util.Optional.empty();
        }
        String value = raw.get().trim().toLowerCase(Locale.ROOT);
        if ("gm".equals(value)) {
            return java.util.Optional.of(true);
        }
        if ("default".equals(value) || "aes".equals(value)) {
            return java.util.Optional.of(false);
        }
        log.warn("Unrecognised crypto-suite value '{}'; falling back to the configured default",
                raw.get());
        return java.util.Optional.empty();
    }
}
