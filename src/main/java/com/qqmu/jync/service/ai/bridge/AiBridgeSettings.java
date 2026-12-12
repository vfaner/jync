package com.qqmu.jync.service.ai.bridge;

import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.service.alert.AlertConfigService;
import com.qqmu.jync.service.settings.SystemSettingService;
import com.qqmu.jync.util.CryptoUtil;

import lombok.extern.slf4j.Slf4j;

/**
 * 钉钉机器人接入设置：页面保存的值存在元数据库（{@code ai.bridge.*}），未保存过的键
 * 回落到 {@code sync.ai.bridge.*} 配置。这样一处部署可以先在页面里试通，再由运维
 * 用 yml 固定默认值——与更新检查、连接信息展示等现有开关同一套解析顺序。
 *
 * <p>AppSecret 落库前用当前加密套件加密（与连接口令一致）；页面只回显固定掩码，
 * 原样提交视为未修改。
 */
@Component
@Slf4j
public class AiBridgeSettings {

    private static final String KEY_ENABLED = "ai.bridge.enabled";
    private static final String KEY_APP_KEY = "ai.bridge.app-key";
    private static final String KEY_SECRET = "ai.bridge.app-secret";
    private static final String KEY_ALLOWED = "ai.bridge.allowed-conversations";
    private static final String KEY_RATE = "ai.bridge.rate-limit-per-minute";

    /** The resolved values as one record, so a page render or a callback reads one snapshot. */
    public record Snapshot(boolean enabled, String appKey, String appSecret,
                           String allowedConversations, int rateLimitPerMinute) {
    }

    private static final long DEFAULT_TTL_MILLIS = 5_000L;

    private final SystemSettingService settings;
    private final SyncProperties properties;
    private final CryptoUtil crypto;
    private final long ttlMillis;

    private volatile Snapshot cached;
    private volatile long cachedAtMillis;
    private volatile long cachedRevision = Long.MIN_VALUE;

    @org.springframework.beans.factory.annotation.Autowired
    public AiBridgeSettings(SystemSettingService settings, SyncProperties properties,
                            CryptoUtil crypto) {
        this(settings, properties, crypto, DEFAULT_TTL_MILLIS);
    }

    /** Test seam: ttl 0 disables the cache. */
    AiBridgeSettings(SystemSettingService settings, SyncProperties properties,
                     CryptoUtil crypto, long ttlMillis) {
        this.settings = settings;
        this.properties = properties;
        this.crypto = crypto;
        this.ttlMillis = ttlMillis;
    }

    private SyncProperties.Bridge defaults() {
        return properties.getAi().getBridge();
    }

    /**
     * One revision+TTL snapshot (same pattern as the update-check and connection-details
     * resolvers): the settings page renders five fields and every public callback reads the
     * same five keys — five row reads per request would be the only uncached settings path.
     * A metadata-store hiccup falls back to the configuration file instead of failing the
     * callback (which would turn one DB blip into a DingTalk retry storm).
     */
    private Snapshot snapshot() {
        long revision = settings.revision();
        long now = System.currentTimeMillis();
        Snapshot current = cached;
        if (current != null && cachedRevision == revision && now - cachedAtMillis < ttlMillis) {
            return current;
        }
        Snapshot resolved;
        try {
            resolved = new Snapshot(
                    parseEnabled(settings.findValue(KEY_ENABLED).orElse(null),
                            defaults().isEnabled()),
                    // A key that EXISTS overrides the file even when blank: clearing the
                    // allowlist on the page must actually revoke access, not fall back to a
                    // yml allowlist the operator cannot see.
                    settings.findValue(KEY_APP_KEY).orElse(defaults().getAppKey()),
                    resolveSecret(),
                    settings.findValue(KEY_ALLOWED)
                            .orElse(defaults().getAllowedConversations()),
                    parseRate(settings.findValue(KEY_RATE).orElse(null)));
        } catch (RuntimeException e) {
            log.warn("Reading DingTalk bridge settings failed; using configuration defaults: "
                    + e.toString());
            resolved = new Snapshot(defaults().isEnabled(), defaults().getAppKey(),
                    defaults().getAppSecret(), defaults().getAllowedConversations(),
                    defaults().getRateLimitPerMinute());
        }
        cached = resolved;
        cachedAtMillis = now;
        cachedRevision = revision;
        return resolved;
    }

    /** Same vocabulary as every other switch in the app (the raw store may hold "1"). */
    private static boolean parseEnabled(String value, boolean fallback) {
        if (value == null) {
            return fallback;
        }
        String v = value.trim().toLowerCase(java.util.Locale.ROOT);
        return switch (v) {
            case "true", "on", "yes", "1" -> true;
            case "false", "off", "no", "0" -> false;
            default -> fallback;
        };
    }

    private int parseRate(String value) {
        int fallback = defaults().getRateLimitPerMinute();
        if (value == null) {
            return fallback;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private String resolveSecret() {
        String stored = settings.findValue(KEY_SECRET).orElse(null);
        if (stored == null || stored.isBlank()) {
            return defaults().getAppSecret();
        }
        try {
            return crypto.decrypt(stored);
        } catch (RuntimeException e) {
            log.warn("Stored DingTalk AppSecret cannot be decrypted with the current key; "
                    + "re-enter it on the system settings page");
            return null;
        }
    }

    public boolean enabled() {
        return snapshot().enabled();
    }

    public String appKey() {
        return snapshot().appKey();
    }

    /** The decrypted secret; null when nothing usable is stored. */
    public String appSecret() {
        return snapshot().appSecret();
    }

    public String allowedConversations() {
        return snapshot().allowedConversations();
    }

    public int rateLimitPerMinute() {
        return snapshot().rateLimitPerMinute();
    }

    /** What the page echoes for the secret: a fixed mask when something is stored. */
    public String secretDisplay() {
        String current = appSecret();
        return current == null || current.isBlank() ? "" : AlertConfigService.SECRET_MASK;
    }

    /**
     * Persists the page values. A blank or still-masked secret keeps the stored one; the rest
     * are written as typed (empty allowlist explicitly means "deny everyone").
     */
    @Transactional
    public void save(boolean enabled, String appKey, String appSecret,
                     String allowedConversations, int rateLimitPerMinute) {
        // One transaction: a failure halfway must not leave half the card applied. The value
        // column holds 1024 chars; oversized fields are refused before the writes.
        if (appKey != null && appKey.trim().length() > 128) {
            throw new IllegalArgumentException("error.ai.bridge.tooLong");
        }
        if (appSecret != null && appSecret.trim().length() > 256) {
            throw new IllegalArgumentException("error.ai.bridge.tooLong");
        }
        if (allowedConversations != null && allowedConversations.trim().length() > 1024) {
            throw new IllegalArgumentException("error.ai.bridge.tooLong");
        }
        settings.putValue(KEY_ENABLED, Boolean.toString(enabled));
        settings.putValue(KEY_APP_KEY, appKey == null ? "" : appKey.trim());
        String secret = appSecret == null ? "" : appSecret.trim();
        if (!secret.isEmpty() && !AlertConfigService.isMaskedDisplay(secret)) {
            settings.putValue(KEY_SECRET, crypto.encrypt(secret));
        } else if (secret.isEmpty()) {
            // Blank keeps a readable secret, but an unreadable one (key rotated) must not
            // survive forever: leaving it makes "blank keeps" preserve garbage.
            settings.findValue(KEY_SECRET).ifPresent(stored -> {
                try {
                    crypto.decrypt(stored);
                } catch (RuntimeException e) {
                    settings.removeValue(KEY_SECRET);
                    log.warn("Removed an unreadable DingTalk AppSecret on save; re-enter it");
                }
            });
        }
        settings.putValue(KEY_ALLOWED,
                allowedConversations == null ? "" : allowedConversations.trim());
        settings.putValue(KEY_RATE, Integer.toString(rateLimitPerMinute));
    }
}
