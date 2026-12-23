package com.qqmu.jync.service.projection.redis;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

import com.qqmu.jync.dto.RedisProjectionConfig;

/**
 * The key-space contract of a cache projection: the value format plus the key prefix.
 *
 * <p>Recorded on the CDC position row when a baseline completes, so start and rebuild can tell
 * whether the keys already in Redis were written with the contract the project now holds.
 * Everything else in {@link RedisProjectionConfig} (TTL, excluded columns, size limits) changes
 * only what is written from now on and never conflicts with existing keys, so it stays out of
 * the signature; the two fields here are the ones whose change turns the next write into a
 * {@code WRONGTYPE} error or leaves a whole old namespace behind.
 *
 * <p>The plain text form is deliberate: a rebuild that sweeps also has to delete the OLD prefix,
 * which is only recoverable if the stored signature carries it.
 *
 * <p>Field naming is part of the contract only when it is non-default: changing a field name
 * leaves old JSON keys or HASH fields behind until a rebuild rewrites/sweeps every key. The
 * default (no naming strategy, no explicit mappings) keeps the legacy {@code FORMAT|prefix}
 * form so upgrading an existing project never looks like a contract change. Configured field
 * naming uses a versioned {@code v2|FORMAT|base64url(prefix)|fingerprint} form; the prefix is
 * base64-encoded because a user prefix may itself contain the separator.
 */
public final class RedisProjectionSignature {

    private static final char SEPARATOR = '|';
    private static final String V2_PREFIX = "v2" + SEPARATOR;

    private RedisProjectionSignature() {
    }

    /** The signature of {@code projection}, or null when there is no contract to record. */
    public static String of(RedisProjectionConfig projection) {
        if (projection == null || projection.getKeyPrefix() == null
                || projection.getKeyPrefix().isBlank()) {
            return null;
        }
        RedisValueFormat format = projection.getValueFormat() == null
                ? RedisValueFormat.JSON
                : projection.getValueFormat();
        if (!hasFieldContract(projection)) {
            return format.name() + SEPARATOR + projection.getKeyPrefix();
        }
        String encodedPrefix = Base64.getUrlEncoder().withoutPadding().encodeToString(
                projection.getKeyPrefix().getBytes(StandardCharsets.UTF_8));
        return V2_PREFIX + format.name() + SEPARATOR + encodedPrefix + SEPARATOR
                + fieldFingerprint(projection);
    }

    /** The prefix encoded in a stored signature, or null when it cannot be read. */
    public static String prefixOf(String signature) {
        if (signature == null || signature.isBlank()) {
            return null;
        }
        if (signature.startsWith(V2_PREFIX)) {
            String[] parts = signature.split("\\|", -1);
            if (parts.length != 4 || parts[1].isBlank() || parts[2].isBlank()) {
                return null;
            }
            try {
                String prefix = new String(Base64.getUrlDecoder().decode(parts[2]),
                        StandardCharsets.UTF_8);
                return prefix.isBlank() ? null : prefix;
            } catch (IllegalArgumentException e) {
                return null;
            }
        }
        int at = signature.indexOf(SEPARATOR);
        if (at < 0 || at == signature.length() - 1) {
            return null;
        }
        String prefix = signature.substring(at + 1);
        return prefix.isBlank() ? null : prefix;
    }

    private static boolean hasFieldContract(RedisProjectionConfig projection) {
        if (projection.getFieldNamingStrategy() != null
                && !projection.getFieldNamingStrategy().isNoOp()) {
            return true;
        }
        Map<String, Map<String, String>> mappings = projection.getFieldMappings();
        if (mappings == null || mappings.isEmpty()) {
            return false;
        }
        for (Map.Entry<String, Map<String, String>> table : mappings.entrySet()) {
            if (table.getKey() == null || table.getKey().isBlank()
                    || table.getValue() == null) {
                continue;
            }
            for (Map.Entry<String, String> mapping : table.getValue().entrySet()) {
                if (mapping.getKey() != null && !mapping.getKey().isBlank()
                        && mapping.getValue() != null && !mapping.getValue().isBlank()) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Stable SHA-256 over the naming strategy and explicit mappings, with table and source
     * names sorted case-insensitively and target names preserved case-sensitively.
     */
    private static String fieldFingerprint(RedisProjectionConfig projection) {
        StringBuilder canonical = new StringBuilder();
        RedisFieldNamingStrategy strategy = projection.getFieldNamingStrategy() == null
                ? RedisFieldNamingStrategy.NONE : projection.getFieldNamingStrategy();
        canonical.append(strategy.name()).append('\n');
        Map<String, Map<String, String>> tables =
                new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (projection.getFieldMappings() != null) {
            for (Map.Entry<String, Map<String, String>> table
                    : projection.getFieldMappings().entrySet()) {
                if (table.getKey() == null || table.getKey().isBlank()
                        || table.getValue() == null) {
                    continue;
                }
                Map<String, String> bySource = tables.computeIfAbsent(
                        table.getKey().trim(), ignored -> new TreeMap<>(
                                String.CASE_INSENSITIVE_ORDER));
                for (Map.Entry<String, String> mapping : table.getValue().entrySet()) {
                    if (mapping.getKey() == null || mapping.getKey().isBlank()
                            || mapping.getValue() == null || mapping.getValue().isBlank()) {
                        continue;
                    }
                    bySource.putIfAbsent(mapping.getKey().trim(),
                            mapping.getValue().trim());
                }
            }
        }
        for (Map.Entry<String, Map<String, String>> table : tables.entrySet()) {
            canonical.append(table.getKey().toLowerCase(Locale.ROOT)).append('\u001f');
            for (Map.Entry<String, String> mapping : table.getValue().entrySet()) {
                canonical.append(mapping.getKey().toLowerCase(Locale.ROOT)).append('=')
                        .append(mapping.getValue()).append('\u001e');
            }
            canonical.append('\n');
        }
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] bytes = digest.digest(canonical.toString().getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(bytes.length * 2);
            for (byte b : bytes) {
                hex.append(Character.forDigit((b >> 4) & 0xF, 16));
                hex.append(Character.forDigit(b & 0xF, 16));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }
}
