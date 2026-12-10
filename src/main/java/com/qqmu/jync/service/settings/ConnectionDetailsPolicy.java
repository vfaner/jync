package com.qqmu.jync.service.settings;

import java.util.Locale;
import java.util.Optional;

import org.springframework.stereotype.Component;

import com.qqmu.jync.model.UserRole;

import lombok.extern.slf4j.Slf4j;

/**
 * How much of a connection's endpoint is shown on screen and over the read API.
 *
 * <p>Three levels, saved on 系统配置 → 安全加固 and read through {@link SystemSettingService}, so
 * the switch takes effect on the next request without a restart:
 *
 * <ul>
 *   <li><b>FULL</b> — as before; every signed-in user sees host, port and account;</li>
 *   <li><b>MASKED</b> — lists, the performance header, read APIs and diagnostics show a partial
 *       mask ({@code 10.20.*.*:****}); the edit form still shows the real values, and a
 *       per-row reveal goes through an audited POST;</li>
 *   <li><b>STRICT</b> — as MASKED, but the list offers no reveal at all: real endpoints are
 *       seen on the edit form, which is already permission-gated.</li>
 * </ul>
 *
 * <p>Independent of the level, a VIEWER never sees endpoints: reading production addresses is
 * not part of the read-only role, and that rule survives a FULL setting.
 */
@Component
@Slf4j
public class ConnectionDetailsPolicy {

    public enum Level { FULL, MASKED, STRICT }

    private static final long DEFAULT_TTL_MILLIS = 5_000L;

    private final SystemSettingService settings;
    private final long ttlMillis;

    private volatile Level cached;
    private volatile long cachedAtMillis;
    private volatile long cachedRevision = -1;

    @org.springframework.beans.factory.annotation.Autowired
    public ConnectionDetailsPolicy(SystemSettingService settings) {
        this(settings, DEFAULT_TTL_MILLIS);
    }

    ConnectionDetailsPolicy(SystemSettingService settings, long ttlMillis) {
        this.settings = settings;
        this.ttlMillis = ttlMillis;
    }

    /** The configured level; an unreadable value reads as FULL rather than failing the page. */
    public Level level() {
        long revision = settings.revision();
        long now = System.currentTimeMillis();
        Level current = cached;
        if (current != null && cachedRevision == revision
                && now - cachedAtMillis < ttlMillis) {
            return current;
        }
        Level parsed = parse(settings.find(SystemSettingKey.SECURITY_CONNECTION_DETAILS))
                .orElse(Level.FULL);
        cached = parsed;
        cachedAtMillis = now;
        cachedRevision = revision;
        return parsed;
    }

    /** True when this role must see masked endpoints instead of the real ones. */
    public boolean maskedFor(UserRole role) {
        return role == UserRole.VIEWER || level() != Level.FULL;
    }

    /** True when the list must not offer a reveal — the edit form is the only way. */
    public boolean strictFor(UserRole role) {
        return role != UserRole.VIEWER && level() == Level.STRICT;
    }

    static Optional<Level> parse(Optional<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return Optional.empty();
        }
        try {
            return Optional.of(Level.valueOf(raw.get().trim().toUpperCase(Locale.ROOT)));
        } catch (IllegalArgumentException e) {
            log.warn("Unrecognised connection-details value '{}'; falling back to FULL", raw.get());
            return Optional.empty();
        }
    }
}
