package com.qqmu.jync.service.ai.bridge;

import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.service.alert.AlertConfigService;
import com.qqmu.jync.service.settings.SystemSettingService;
import com.qqmu.jync.util.CryptoUtil;

import lombok.extern.slf4j.Slf4j;

/**
 * 飞书机器人接入设置：页面保存在元数据库（{@code ai.feishu-bridge.*}），未保存过的键回落到
 * {@code sync.ai.bridge.feishu.*}。AppSecret / Verification Token / Encrypt Key 均按当前
 * 加密套件加密落库，页面只回显固定掩码，留空或掩码提交保留已存值。
 */
@Component
@Slf4j
public class FeishuBridgeSettings {

    private static final String KEY_ENABLED = "ai.feishu-bridge.enabled";
    private static final String KEY_APP_ID = "ai.feishu-bridge.app-id";
    private static final String KEY_APP_SECRET = "ai.feishu-bridge.app-secret";
    private static final String KEY_VERIFICATION_TOKEN = "ai.feishu-bridge.verification-token";
    private static final String KEY_ENCRYPT_KEY = "ai.feishu-bridge.encrypt-key";
    private static final String KEY_ALLOWED = "ai.feishu-bridge.allowed-conversations";
    private static final String KEY_RATE = "ai.feishu-bridge.rate-limit-per-minute";
    private static final long DEFAULT_TTL_MILLIS = 5_000L;

    public record Snapshot(boolean enabled, String appId, String appSecret,
                           String verificationToken, String encryptKey,
                           String allowedConversations, int rateLimitPerMinute) {
    }

    private final SystemSettingService settings;
    private final SyncProperties properties;
    private final CryptoUtil crypto;
    private final long ttlMillis;

    private volatile Snapshot cached;
    private volatile long cachedAtMillis;
    private volatile long cachedRevision = Long.MIN_VALUE;

    @org.springframework.beans.factory.annotation.Autowired
    public FeishuBridgeSettings(SystemSettingService settings, SyncProperties properties,
                                 CryptoUtil crypto) {
        this(settings, properties, crypto, DEFAULT_TTL_MILLIS);
    }

    /** Test seam: ttl 0 disables the cache. */
    FeishuBridgeSettings(SystemSettingService settings, SyncProperties properties,
                         CryptoUtil crypto, long ttlMillis) {
        this.settings = settings;
        this.properties = properties;
        this.crypto = crypto;
        this.ttlMillis = ttlMillis;
    }

    private SyncProperties.Bridge.Feishu defaults() {
        return properties.getAi().getBridge().getFeishu();
    }

    public Snapshot snapshot() {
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
                    settings.findValue(KEY_APP_ID).orElse(defaults().getAppId()),
                    resolveSecret(KEY_APP_SECRET, defaults().getAppSecret()),
                    resolveSecret(KEY_VERIFICATION_TOKEN, defaults().getVerificationToken()),
                    resolveSecret(KEY_ENCRYPT_KEY, defaults().getEncryptKey()),
                    settings.findValue(KEY_ALLOWED)
                            .orElse(defaults().getAllowedConversations()),
                    parseRate(settings.findValue(KEY_RATE).orElse(null)));
        } catch (RuntimeException e) {
            log.warn("Reading Feishu bridge settings failed; using configuration defaults: "
                    + e.toString());
            resolved = new Snapshot(defaults().isEnabled(), defaults().getAppId(),
                    defaults().getAppSecret(), defaults().getVerificationToken(),
                    defaults().getEncryptKey(), defaults().getAllowedConversations(),
                    defaults().getRateLimitPerMinute());
        }
        cached = resolved;
        cachedAtMillis = now;
        cachedRevision = revision;
        return resolved;
    }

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

    private String resolveSecret(String key, String fallback) {
        String stored = settings.findValue(key).orElse(null);
        if (stored == null || stored.isBlank()) {
            return fallback;
        }
        try {
            return crypto.decrypt(stored);
        } catch (RuntimeException e) {
            log.warn("Stored Feishu bridge secret {} cannot be decrypted with the current key; "
                    + "re-enter it on the system settings page", key);
            return null;
        }
    }

    public boolean enabled() {
        return snapshot().enabled();
    }

    public String appId() {
        return snapshot().appId();
    }

    public String appSecret() {
        return snapshot().appSecret();
    }

    public String verificationToken() {
        return snapshot().verificationToken();
    }

    public String encryptKey() {
        return snapshot().encryptKey();
    }

    public String allowedConversations() {
        return snapshot().allowedConversations();
    }

    public int rateLimitPerMinute() {
        return snapshot().rateLimitPerMinute();
    }

    public String appSecretDisplay() {
        return mask(appSecret());
    }

    public String verificationTokenDisplay() {
        return mask(verificationToken());
    }

    public String encryptKeyDisplay() {
        return mask(encryptKey());
    }

    private static String mask(String value) {
        return value == null || value.isBlank() ? "" : AlertConfigService.SECRET_MASK;
    }

    @Transactional
    public void save(boolean enabled, String appId, String appSecret,
                     String verificationToken, String encryptKey,
                     String allowedConversations, int rateLimitPerMinute) {
        if (appId != null && appId.trim().length() > 128) {
            throw new IllegalArgumentException("error.ai.feishuBridge.tooLong");
        }
        if (appSecret != null && appSecret.trim().length() > 256) {
            throw new IllegalArgumentException("error.ai.feishuBridge.tooLong");
        }
        if (verificationToken != null && verificationToken.trim().length() > 256) {
            throw new IllegalArgumentException("error.ai.feishuBridge.tooLong");
        }
        if (encryptKey != null && encryptKey.trim().length() > 256) {
            throw new IllegalArgumentException("error.ai.feishuBridge.tooLong");
        }
        if (allowedConversations != null && allowedConversations.trim().length() > 1024) {
            throw new IllegalArgumentException("error.ai.feishuBridge.tooLong");
        }
        settings.putValue(KEY_ENABLED, Boolean.toString(enabled));
        settings.putValue(KEY_APP_ID, appId == null ? "" : appId.trim());
        saveSecret(KEY_APP_SECRET, appSecret);
        saveSecret(KEY_VERIFICATION_TOKEN, verificationToken);
        saveSecret(KEY_ENCRYPT_KEY, encryptKey);
        settings.putValue(KEY_ALLOWED,
                allowedConversations == null ? "" : allowedConversations.trim());
        settings.putValue(KEY_RATE, Integer.toString(rateLimitPerMinute));
    }

    private void saveSecret(String key, String submitted) {
        String secret = submitted == null ? "" : submitted.trim();
        if (!secret.isEmpty() && !AlertConfigService.isMaskedDisplay(secret)) {
            settings.putValue(key, crypto.encrypt(secret));
            return;
        }
        if (secret.isEmpty()) {
            // Blank keeps a readable secret, but an unreadable one (key rotated) must not
            // survive forever: leaving it makes "blank keeps" preserve garbage.
            settings.findValue(key).ifPresent(stored -> {
                try {
                    crypto.decrypt(stored);
                } catch (RuntimeException e) {
                    settings.removeValue(key);
                    log.warn("Removed an unreadable Feishu bridge secret {} on save; re-enter it",
                            key);
                }
            });
        }
    }
}
