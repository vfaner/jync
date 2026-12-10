package com.qqmu.jync.util;

import java.security.Security;

import org.bouncycastle.jce.provider.BouncyCastleProvider;

/**
 * One registration point for the BouncyCastle JCA provider that carries SM3/SM4.
 *
 * <p>Every 国密 entry point calls {@link #ensure()} before it asks for an SM algorithm: the
 * provider is JVM-wide state, and which of these classes loads first depends on configuration.
 */
public final class CryptoProviders {

    private CryptoProviders() {
    }

    public static void ensure() {
        if (Security.getProvider(BouncyCastleProvider.PROVIDER_NAME) == null) {
            Security.addProvider(new BouncyCastleProvider());
        }
    }
}
