package com.qqmu.jync.service.auth;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import org.springframework.stereotype.Component;

import com.qqmu.jync.util.CryptoUtil;

/**
 * RFC 6238 TOTP (SHA-1, 30-second step, 6 digits) and the recovery codes shown once at
 * enrolment. Secrets are stored encrypted with the same {@link CryptoUtil} as other secrets,
 * so 国密 mode protects them too; recovery codes are stored as digests only.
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

    public TotpService(CryptoUtil crypto) {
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

    public String hashCodeValue(String code) {
        return keyedDigest(code);
    }

    /** Removes a used recovery code from the stored list; null when the code is unknown. */
    public String consumeRecovery(String storedHashes, String code) {
        if (storedHashes == null || storedHashes.isBlank() || code == null) {
            return null;
        }
        String candidate = keyedDigest(code.trim().toUpperCase(java.util.Locale.ROOT));
        List<String> remaining = new ArrayList<>();
        boolean matched = false;
        for (String hash : storedHashes.split(",")) {
            if (hash.equals(candidate)) {
                matched = true;
            } else if (!hash.isBlank()) {
                remaining.add(hash);
            }
        }
        return matched ? String.join(",", remaining) : null;
    }

    public String storeRecovery(List<String> codes) {
        List<String> hashes = new ArrayList<>(codes.size());
        for (String code : codes) {
            hashes.add(keyedDigest(code.toUpperCase(java.util.Locale.ROOT)));
        }
        return String.join(",", hashes);
    }

    private static String keyedDigest(String value) {
        try {
            byte[] raw = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(raw.length * 2);
            for (byte b : raw) {
                sb.append(Character.forDigit((b >> 4) & 0xF, 16));
                sb.append(Character.forDigit(b & 0xF, 16));
            }
            return sb.toString();
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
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
