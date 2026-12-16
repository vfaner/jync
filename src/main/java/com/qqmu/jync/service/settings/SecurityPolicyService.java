package com.qqmu.jync.service.settings;

import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

/**
 * The hardening switches behind 系统配置 → 安全加固, stored as raw settings values so they can
 * be changed at runtime without a restart (cached for a few seconds, invalidated by the
 * settings revision like the other resolvers).
 *
 * <p>Every default equals the behaviour of the releases before this page existed: six-character
 * passwords with no complexity rule, no rotation, unlimited sessions, no audit chain, no log
 * forwarding, MFA off. An installation is stricter only when someone asked it to be — or
 * applied the 等保三级 baseline button, which writes the recommended values in one go.
 */
@Component
@Slf4j
public class SecurityPolicyService {

    public enum MfaPolicy { OFF, OPTIONAL, REQUIRED }

    /** Immutable snapshot; all fields already sanitised to their allowed range. */
    public record Policy(int passwordMinLength, boolean passwordComplexity,
                         int passwordRotationDays, int passwordHistoryCount,
                         int maxSessionsPerUser, boolean auditChain,
                         boolean auditForwardEnabled, String auditForwardTarget,
                         String auditForwardProtocol, MfaPolicy mfa) {
    }

    public static final String KEY_MIN_LENGTH = "security.password.min-length";
    public static final String KEY_COMPLEXITY = "security.password.complexity";
    public static final String KEY_ROTATION_DAYS = "security.password.rotation-days";
    public static final String KEY_HISTORY = "security.password.history";
    public static final String KEY_MAX_SESSIONS = "security.session.max-per-user";
    public static final String KEY_AUDIT_CHAIN = "security.audit.hash-chain";
    public static final String KEY_FORWARD = "security.audit.forward";
    public static final String KEY_FORWARD_TARGET = "security.audit.forward-target";
    public static final String KEY_FORWARD_PROTOCOL = "security.audit.forward-protocol";
    public static final String KEY_MFA = "security.mfa";

    private static final long DEFAULT_TTL_MILLIS = 5_000L;

    private final SystemSettingService settings;
    private final long ttlMillis;

    private volatile Policy cached;
    private volatile long cachedAtMillis;
    private volatile long cachedRevision = -1;

    @org.springframework.beans.factory.annotation.Autowired
    public SecurityPolicyService(SystemSettingService settings) {
        this(settings, DEFAULT_TTL_MILLIS);
    }

    SecurityPolicyService(SystemSettingService settings, long ttlMillis) {
        this.settings = settings;
        this.ttlMillis = ttlMillis;
    }

    public Policy policy() {
        long revision = settings.revision();
        long now = System.currentTimeMillis();
        Policy current = cached;
        if (current != null && cachedRevision == revision
                && now - cachedAtMillis < ttlMillis) {
            return current;
        }
        Policy loaded = load();
        cached = loaded;
        cachedAtMillis = now;
        cachedRevision = revision;
        return loaded;
    }

    private Policy load() {
        Map<String, String> values = settings.findAllValues(List.of(
                KEY_MIN_LENGTH, KEY_COMPLEXITY, KEY_ROTATION_DAYS, KEY_HISTORY,
                KEY_MAX_SESSIONS, KEY_AUDIT_CHAIN, KEY_FORWARD, KEY_FORWARD_TARGET,
                KEY_FORWARD_PROTOCOL, KEY_MFA));
        return new Policy(
                clamp(intValue(values, KEY_MIN_LENGTH, 6), 6, 64),
                boolValue(values, KEY_COMPLEXITY, false),
                clamp(intValue(values, KEY_ROTATION_DAYS, 0), 0, 365),
                clamp(intValue(values, KEY_HISTORY, 0), 0, 24),
                clamp(intValue(values, KEY_MAX_SESSIONS, 0), 0, 100),
                boolValue(values, KEY_AUDIT_CHAIN, false),
                boolValue(values, KEY_FORWARD, false),
                value(values, KEY_FORWARD_TARGET, ""),
                protocol(value(values, KEY_FORWARD_PROTOCOL, "udp")),
                mfa(value(values, KEY_MFA, "off")));
    }

    private static String protocol(String raw) {
        String value = raw == null ? "udp" : raw.trim().toLowerCase(Locale.ROOT);
        return switch (value) {
            case "tcp", "http" -> value;
            default -> "udp";
        };
    }

    private static String value(Map<String, String> values, String key, String fallback) {
        String raw = values == null ? null : values.get(key);
        return raw == null ? fallback : raw.trim().isEmpty() ? fallback : raw.trim();
    }

    private int intValue(Map<String, String> values, String key, int fallback) {
        String raw = value(values, key, null);
        if (raw == null) {
            return fallback;
        }
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            // A hand-edited row must not break login; the default applies and the page shows it.
            log.warn("Unrecognised security setting {}; using {}", key, fallback);
            return fallback;
        }
    }

    private static boolean boolValue(Map<String, String> values, String key, boolean fallback) {
        String raw = value(values, key, null);
        if (raw == null) {
            return fallback;
        }
        return SystemSettingService.parseBoolean(raw).orElse(fallback);
    }

    private static MfaPolicy mfa(String raw) {
        try {
            return MfaPolicy.valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            return MfaPolicy.OFF;
        }
    }

    private static int clamp(int value, int min, int max) {
        return Math.max(min, Math.min(max, value));
    }
}
