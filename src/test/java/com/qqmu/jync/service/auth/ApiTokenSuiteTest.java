package com.qqmu.jync.service.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.ApiToken;
import com.qqmu.jync.repository.ApiTokenRepository;

/**
 * 国密一期：新令牌按套件选摘要，验证端两种摘要都试——切换套件不会让任何一侧的令牌失效。
 */
class ApiTokenSuiteTest {

    private static final String SECRET = "jync_0123456789abcdef";

    private static ApiToken token() {
        ApiToken token = new ApiToken();
        token.setId(1L);
        token.setName("ci");
        token.setScopes("read");
        token.setRevoked(false);
        token.setExpiresAt(Instant.now().plusSeconds(3600));
        token.setOwnerUsername("admin");
        token.setCreatedAt(Instant.now());
        return token;
    }

    @Test
    void aTokenStoredUnderSm3IsFoundEvenWhenSha256ComesUpEmpty() {
        ApiTokenRepository repo = mock(ApiTokenRepository.class);
        when(repo.findByTokenHash(any())).thenReturn(Optional.empty());
        when(repo.findByTokenHash(ApiTokenService.sm3(SECRET)))
                .thenReturn(Optional.of(token()));
        when(repo.save(any())).thenAnswer(inv -> inv.getArgument(0));

        Optional<ApiToken> found = new ApiTokenService(repo).verify(SECRET);

        assertThat(found).isPresent();
    }

    @Test
    void aLegacySha256TokenStillVerifies() {
        ApiTokenRepository repo = mock(ApiTokenRepository.class);
        when(repo.findByTokenHash(ApiTokenService.sha256(SECRET)))
                .thenReturn(Optional.of(token()));
        when(repo.save(any())).thenAnswer(inv -> inv.getArgument(0));

        assertThat(new ApiTokenService(repo).verify(SECRET)).isPresent();
    }

    @Test
    void sm3IsAStableDigestOfTheSameHexShapeAsSha256() {
        assertThat(ApiTokenService.sm3(SECRET)).hasSize(64)
                .isEqualTo(ApiTokenService.sm3(SECRET));
        assertThat(ApiTokenService.sm3(SECRET))
                .isNotEqualTo(ApiTokenService.sha256(SECRET));
    }

    @Test
    void theIssuedTokenCarriesTheConfiguredSuiteDigest() {
        ApiTokenRepository repo = mock(ApiTokenRepository.class);
        when(repo.countByNameIgnoreCase(any())).thenReturn(0L);
        when(repo.save(any())).thenAnswer(inv -> inv.getArgument(0));
        com.qqmu.jync.config.SyncProperties properties =
                new com.qqmu.jync.config.SyncProperties();
        properties.setCryptoSuite("gm");
        ApiTokenService service = new ApiTokenService(repo);
        org.springframework.test.util.ReflectionTestUtils.setField(
                service, "properties", properties);

        ApiTokenService.Issued issued = service.create("gm-token",
                List.of("read"), null, null, AccessGuard.system());

        assertThat(issued.token().getTokenHash())
                .isEqualTo(ApiTokenService.sm3(issued.plaintext()));
    }
}
