package com.qqmu.jync.util;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.springframework.security.crypto.encrypt.TextEncryptor;
import org.springframework.stereotype.Component;

import com.qqmu.jync.config.SyncProperties;

import lombok.extern.slf4j.Slf4j;

/**
 * Encrypts stored database passwords at rest.
 *
 * <p>Values are stored with an {@value #PREFIX} marker so an already-encrypted value is
 * never double-encrypted when an entity is re-saved without the password being edited,
 * and so plaintext left by an earlier version can still be read.
 *
 * <p>The marker alone is ambiguous — a user password may literally start with
 * {@value #PREFIX} — so "already encrypted" means "prefixed <em>and</em> decryptable by
 * this encryptor". A prefixed value that fails to decrypt (genuine plaintext, or
 * ciphertext from a different key) is encrypted like any other value, which keeps
 * encrypt/decrypt symmetric: every stored value that carries the marker decrypts to
 * exactly what the caller passed in.
 */
@Component
@Slf4j
public class CryptoUtil {

    /** Marks a stored value as ciphertext, so it is not encrypted twice on re-save. */
    public static final String PREFIX = "enc:";

    /** The shipped defaults; used only to warn. Kept in sync by CryptoDefaultsTest. */
    private static final String DEFAULT_CRYPTO_PASSWORD = "synctool-default-key-change-me";
    private static final String DEFAULT_CRYPTO_SALT = "5c0744940b5c369b";

    /**
     * Versioned marker for SM4-GCM ciphertext. The bare {@code enc:} prefix stays AES: every
     * value written before 国密一期 keeps decrypting, and the two formats are told apart by
     * prefix rather than by trial decryption.
     */
    public static final String SM4_PREFIX = "enc:sm4:";

    private static final int GCM_IV_BYTES = 12;
    private static final int GCM_TAG_BITS = 128;
    private static final SecureRandom RANDOM = new SecureRandom();

    static {
        CryptoProviders.ensure();
    }

    private volatile TextEncryptor encryptor;

    /** True while the encryptor is still the publicly shipped default. */
    private volatile boolean usingDefaultKey;

    /**
     * The yml default, used only while no {@link CryptoSuiteResolver} is wired (early startup,
     * hand-built tests). At runtime the 系统配置 switch decides, per write.
     */
    private final boolean configuredGm;

    /**
     * Runtime suite switch; optional so hand-built tests and very early beans fall back to the
     * yml value. Cached inside the resolver, so this is a volatile read, not a query.
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.CryptoSuiteResolver suiteResolver;

    /**
     * 16-byte SM4 key derived from the same password/salt pair as the AES encryptor.
     * Volatile for the same reason {@link #encryptor} is: key rotation rewrites it while
     * sync threads may be encrypting, and a stale array would decrypt with the old key.
     */
    private volatile byte[] sm4Key;

    public CryptoUtil(SyncProperties properties) {
        this.configuredGm = "gm".equalsIgnoreCase(properties.getCryptoSuite());
        applyKey(properties.getCryptoPassword(), properties.getCryptoSalt());
        if (configuredGm) {
            log.info("Crypto suite is set to gm: new secrets are written with SM4-GCM/SM3. "
                    + "Existing enc: values keep decrypting with AES-256-GCM.");
        }
        if (usingDefaultKey) {
            // Same treatment as the default-login-password banner: the built-in key is public
            // source, so anything "encrypted" with it is merely obfuscated.
            log.warn("Using the built-in default crypto key/salt: stored database passwords and API "
                    + "keys are decryptable by anyone who knows the open-source defaults. Set "
                    + "sync.crypto-password and sync.crypto-salt before saving real credentials.");
        }
    }

    private void applyKey(String password, String salt) {
        // AES-256 GCM with a random IV per value, hex-encoded (the format legacy
        // Encryptors.delux wrote, so existing rows keep decrypting).
        this.encryptor = DeluxTextEncryptor.create(password, salt);
        this.sm4Key = deriveSm4Key(password, salt);
        this.usingDefaultKey = DEFAULT_CRYPTO_PASSWORD.equals(password)
                || DEFAULT_CRYPTO_SALT.equals(salt);
    }

    /** Whether stored secrets still rely on the publicly known built-in key. */
    public boolean isUsingDefaultKey() {
        return usingDefaultKey;
    }

    /**
     * Switches every later operation to a new key.
     *
     * <p>Callers must have already re-encrypted the stored values: old ciphertext is not
     * readable by the new key.
     */
    public synchronized void rotateTo(String password, String salt) {
        applyKey(password, salt);
        if (!usingDefaultKey) {
            log.info("Stored database passwords and API keys are now encrypted with a key "
                    + "generated for this installation.");
        }
    }

    public String encrypt(String plain) {
        if (plain == null || plain.isEmpty()) {
            return plain;
        }
        TextEncryptor current = encryptor;
        // Re-submitting a stored value must not double-wrap (decrypt peels one layer only).
        // A user-typed plaintext slipping through here would have to start with the prefix
        // AND carry a valid AES-GCM tag for the current key, which the authentication tag
        // makes cryptographically negligible; canDecrypt is what makes the shortcut safe.
        if (isEncrypted(plain) && canDecrypt(plain)) {
            return plain;
        }
        if (smSuite()) {
            return SM4_PREFIX + sm4Encrypt(plain);
        }
        return PREFIX + current.encrypt(plain);
    }

    public String decrypt(String stored) {
        if (stored == null || stored.isEmpty()) {
            return stored;
        }
        if (!isEncrypted(stored)) {
            // Written before encryption was enabled, or the key changed. Use as-is.
            return stored;
        }
        if (stored.startsWith(SM4_PREFIX)) {
            try {
                return sm4Decrypt(stored.substring(SM4_PREFIX.length()));
            } catch (Exception e) {
                log.error("Failed to decrypt an SM4 value; the crypto key may have changed "
                        + "since it was saved. Re-enter the password for this connection.");
                throw new IllegalStateException("error.password.decryptFailed", e);
            }
        }
        TextEncryptor current = encryptor;
        try {
            return current.decrypt(stored.substring(PREFIX.length()));
        } catch (Exception e) {
            log.error("Failed to decrypt stored password; the crypto key may have changed "
                    + "since it was saved. Re-enter the password for this connection.");
            throw new IllegalStateException("error.password.decryptFailed", e);
        }
    }

    /**
     * Re-encrypts a stored value under {@code target}, keeping its plaintext.
     *
     * <p>Used by the first-boot key migration. An unreadable value aborts instead of being
     * replaced: overwriting it would destroy the only copy of the ciphertext.
     */
    public String reencrypt(String stored, TextEncryptor target) {
        if (stored == null || stored.isEmpty()) {
            return stored;
        }
        if (!isEncrypted(stored)) {
            // Plaintext written before encryption was enabled.
            return PREFIX + target.encrypt(stored);
        }
        String plain;
        try {
            plain = decrypt(stored);
        } catch (Exception e) {
            log.error("Failed to migrate a stored password; the crypto key does not match "
                    + "the ciphertext. Re-enter the password for this connection.");
            throw new IllegalStateException("error.password.decryptFailed", e);
        }
        return PREFIX + target.encrypt(plain);
    }

    public boolean isEncrypted(String value) {
        return value != null && value.startsWith(PREFIX);
    }

    /** Prefix-aware: an SM4 value is probed with SM4, a legacy value with AES. */
    private boolean canDecrypt(String stored) {
        try {
            if (stored.startsWith(SM4_PREFIX)) {
                sm4Decrypt(stored.substring(SM4_PREFIX.length()));
            } else {
                encryptor.decrypt(stored.substring(PREFIX.length()));
            }
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /** Whether new values are written with the national-crypto suite right now. */
    public boolean smSuite() {
        com.qqmu.jync.service.settings.CryptoSuiteResolver resolver = suiteResolver;
        return resolver != null ? resolver.gm() : configuredGm;
    }

    /**
     * SM4 key = first 16 bytes of SM3(password + "|" + salt). The same password/salt pair
     * already seeds the AES encryptor, so switching suites needs no extra key management.
     */
    private static byte[] deriveSm4Key(String password, String salt) {
        try {
            byte[] digest = MessageDigest.getInstance("SM3", BouncyCastleProvider.PROVIDER_NAME)
                    .digest((password + "|" + salt).getBytes(StandardCharsets.UTF_8));
            byte[] key = new byte[16];
            System.arraycopy(digest, 0, key, 0, key.length);
            return key;
        } catch (Exception e) {
            throw new IllegalStateException("SM3 is unavailable", e);
        }
    }

    private String sm4Encrypt(String plain) {
        try {
            byte[] iv = new byte[GCM_IV_BYTES];
            RANDOM.nextBytes(iv);
            Cipher cipher = Cipher.getInstance("SM4/GCM/NoPadding",
                    BouncyCastleProvider.PROVIDER_NAME);
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(sm4Key, "SM4"),
                    new GCMParameterSpec(GCM_TAG_BITS, iv));
            byte[] ciphertext = cipher.doFinal(plain.getBytes(StandardCharsets.UTF_8));
            byte[] out = new byte[iv.length + ciphertext.length];
            System.arraycopy(iv, 0, out, 0, iv.length);
            System.arraycopy(ciphertext, 0, out, iv.length, ciphertext.length);
            return hex(out);
        } catch (Exception e) {
            throw new IllegalStateException("SM4 encryption failed", e);
        }
    }

    private String sm4Decrypt(String hexCiphertext) throws Exception {
        return sm4DecryptWithKey(hexCiphertext, sm4Key);
    }

    private static String sm4DecryptWithKey(String hexCiphertext, byte[] key) throws Exception {
        byte[] raw = unhex(hexCiphertext);
        if (raw.length <= GCM_IV_BYTES) {
            throw new IllegalArgumentException("ciphertext too short");
        }
        Cipher cipher = Cipher.getInstance("SM4/GCM/NoPadding",
                BouncyCastleProvider.PROVIDER_NAME);
        cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key, "SM4"),
                new GCMParameterSpec(GCM_TAG_BITS, raw, 0, GCM_IV_BYTES));
        byte[] plain = cipher.doFinal(raw, GCM_IV_BYTES, raw.length - GCM_IV_BYTES);
        return new String(plain, StandardCharsets.UTF_8);
    }

    /**
     * Decrypts one {@code enc:sm4:} value with an explicitly supplied key pair. The
     * configuration-package importer peels secrets written by the exporting deployment, whose
     * key is carried in the package rather than configured here. Any failure propagates: the
     * caller turns it into the package's readable "secret cannot be read" error.
     */
    public static String decryptSm4WithPassword(String stored, String password, String salt)
            throws Exception {
        String payload = stored.startsWith(SM4_PREFIX)
                ? stored.substring(SM4_PREFIX.length()) : stored;
        return sm4DecryptWithKey(payload, deriveSm4Key(password, salt));
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }

    private static byte[] unhex(String hex) {
        int len = hex.length();
        if ((len & 1) != 0) {
            throw new IllegalArgumentException("odd hex length");
        }
        byte[] out = new byte[len / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }
}
