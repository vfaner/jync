package com.qqmu.jync.service.auth;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import org.springframework.stereotype.Component;

import com.qqmu.jync.util.CryptoUtil;

/**
 * RFC 6238 TOTP (SHA-1, 30-second step, 6 digits) and the recovery codes shown once at
 * enrolment. Secrets are stored encrypted with the same {@link CryptoUtil} as other secrets,
 * so 国密 mode protects them too; recovery codes are stored as BCrypt hashes.
 */
@Component
public class TotpService {

    private static final int STEP_SECONDS = 30;
    private static final int DIGITS = 6;
    private static final int SECRET_BYTES = 20;
    private static final int WINDOW = 1;
    private static final String BASE32 = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

    private final CryptoUtil crypto;
    private final SecureRandom random = new SecureRandom();

    /** OTP brute-force lock: per user, across sessions, 15 minutes from the last failure. */
    private static final int OTP_MAX_ATTEMPTS = 5;
    private static final long OTP_LOCK_MS = 15 * 60_000L;
    private final Map<String, long[]> otpFailures = new java.util.concurrent.ConcurrentHashMap<>();

    private final org.springframework.security.crypto.password.PasswordEncoder passwordEncoder;

    public TotpService(CryptoUtil crypto,
                       org.springframework.security.crypto.password.PasswordEncoder encoder) {
        this.passwordEncoder = encoder;
        this.crypto = crypto;
    }

    /** New Base32 secret (160 bits). */
    public String newSecret() {
        byte[] bytes = new byte[SECRET_BYTES];
        random.nextBytes(bytes);
        return base32(bytes);
    }

    public String encryptSecret(String secret) {
        return crypto.encrypt(secret);
    }

    public String decryptSecret(String stored) {
        return stored == null || stored.isBlank() ? null : crypto.decrypt(stored);
    }

    /** {@code otpauth://} URI for manual entry or QR rendering by the client. */
    public String otpauthUri(String issuer, String account, String secret) {
        return "otpauth://totp/" + url(issuer) + ":" + url(account)
                + "?secret=" + secret + "&issuer=" + url(issuer)
                + "&algorithm=SHA1&digits=" + DIGITS + "&period=" + STEP_SECONDS;
    }

    /** Verifies a 6-digit code against the current step ±1 (clock drift tolerance). */
    public boolean verify(String secret, String code, Instant now) {
        if (secret == null || code == null) {
            return false;
        }
        String trimmed = code.trim();
        if (!trimmed.matches("\\d{" + DIGITS + "}")) {
            return false;
        }
        long counter = now.getEpochSecond() / STEP_SECONDS;
        for (int offset = -WINDOW; offset <= WINDOW; offset++) {
            if (hotp(secret, counter + offset).equals(trimmed)) {
                return true;
            }
        }
        return false;
    }

    /** Ten human-friendly recovery codes; callers store only {@link #hashCodeValue}. */
    public List<String> newRecoveryCodes() {
        List<String> codes = new ArrayList<>(10);
        for (int i = 0; i < 10; i++) {
            byte[] bytes = new byte[5];
            random.nextBytes(bytes);
            String raw = base32(bytes);            // 8 chars
            codes.add(raw.substring(0, 4) + "-" + raw.substring(4));
        }
        return codes;
    }

    /** Removes a used recovery code from the stored list; null when the code is unknown. */
    public String consumeRecovery(String storedHashes, String code) {
        if (storedHashes == null || storedHashes.isBlank() || code == null) {
            return null;
        }
        String candidate = code.trim().toUpperCase(java.util.Locale.ROOT);
        List<String> remaining = new ArrayList<>();
        boolean matched = false;
        for (String hash : storedHashes.split(",")) {
            if (!matched && !hash.isBlank() && passwordEncoder.matches(candidate, hash)) {
                matched = true;
            } else if (!hash.isBlank()) {
                remaining.add(hash);
            }
        }
        return matched ? String.join(",", remaining) : null;
    }

    /**
     * Recovery codes are a second factor in their own right, so they get the same treatment
     * as passwords: a slow hash per code instead of a flat SHA-256 an offline attacker with a
     * database dump could brute-force (the code space is only ~2^40).
     */
    public String storeRecovery(List<String> codes) {
        List<String> hashes = new ArrayList<>(codes.size());
        for (String code : codes) {
            hashes.add(passwordEncoder.encode(code.toUpperCase(java.util.Locale.ROOT)));
        }
        return String.join(",", hashes);
    }

    public boolean isOtpLocked(String username) {
        long[] state = otpFailures.get(username);
        if (state == null) {
            return false;
        }
        synchronized (state) {
            if (System.currentTimeMillis() - state[1] > OTP_LOCK_MS) {
                otpFailures.remove(username, state);
                return false;
            }
            return state[0] >= OTP_MAX_ATTEMPTS;
        }
    }

    public void registerOtpFailure(String username) {
        long[] state = otpFailures.computeIfAbsent(username,
                k -> new long[] {0L, System.currentTimeMillis()});
        synchronized (state) {
            state[0] += 1;
            state[1] = System.currentTimeMillis();
        }
    }

    public void clearOtpFailures(String username) {
        otpFailures.remove(username);
    }

    private static String hotp(String secret, long counter) {
        try {
            byte[] key = base32Decode(secret);
            byte[] data = new byte[8];
            for (int i = 7; i >= 0; i--) {
                data[i] = (byte) (counter & 0xFF);
                counter >>= 8;
            }
            Mac mac = Mac.getInstance("HmacSHA1");
            mac.init(new SecretKeySpec(key, "HmacSHA1"));
            byte[] hash = mac.doFinal(data);
            int offset = hash[hash.length - 1] & 0xF;
            int binary = ((hash[offset] & 0x7F) << 24)
                    | ((hash[offset + 1] & 0xFF) << 16)
                    | ((hash[offset + 2] & 0xFF) << 8)
                    | (hash[offset + 3] & 0xFF);
            return String.format("%06d", binary % 1_000_000);
        } catch (Exception e) {
            throw new IllegalStateException("TOTP computation failed", e);
        }
    }

    private static String base32(byte[] bytes) {
        StringBuilder out = new StringBuilder();
        int buffer = 0;
        int bits = 0;
        for (byte b : bytes) {
            buffer = (buffer << 8) | (b & 0xFF);
            bits += 8;
            while (bits >= 5) {
                out.append(BASE32.charAt((buffer >> (bits - 5)) & 0x1F));
                bits -= 5;
            }
        }
        if (bits > 0) {
            out.append(BASE32.charAt((buffer << (5 - bits)) & 0x1F));
        }
        return out.toString();
    }

    private static byte[] base32Decode(String value) {
        String clean = value.replace("=", "").replace(" ", "")
                .toUpperCase(java.util.Locale.ROOT);
        int buffer = 0;
        int bits = 0;
        byte[] out = new byte[clean.length() * 5 / 8];
        int index = 0;
        for (int i = 0; i < clean.length(); i++) {
            int v = BASE32.indexOf(clean.charAt(i));
            if (v < 0) {
                throw new IllegalArgumentException("invalid base32");
            }
            buffer = (buffer << 5) | v;
            bits += 5;
            if (bits >= 8) {
                out[index++] = (byte) ((buffer >> (bits - 8)) & 0xFF);
                bits -= 8;
            }
        }
        return out;
    }

    private static String url(String value) {
        return java.net.URLEncoder.encode(value, StandardCharsets.UTF_8);
    }
}
