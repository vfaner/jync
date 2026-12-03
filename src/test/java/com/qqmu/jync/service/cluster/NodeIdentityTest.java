package com.qqmu.jync.service.cluster;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.service.tls.TlsConfig;
import com.qqmu.jync.service.tls.TlsKeystoreFormat;
import com.qqmu.jync.service.tls.TlsRuntimeState;

class NodeIdentityTest {

    @Test
    void theIdIsHostPortAndInstance() {
        NodeIdentity identity = new NodeIdentity("db-node-1", 8443, "abcdef123456", "2.6.0");

        assertThat(identity.id()).isEqualTo("db-node-1:8443:abcdef123456");
        assertThat(identity.registryId()).isEqualTo("db-node-1:8443:abcdef123456");
        assertThat(identity.host()).isEqualTo("db-node-1");
        assertThat(identity.port()).isEqualTo(8443);
        assertThat(identity.version()).isEqualTo("2.6.0");
        assertThat(identity.startedAt()).isNotNull();
    }

    @Test
    void aGeneratedIdentityCarriesThePortAndATwelveCharSuffix() {
        NodeIdentity identity = new NodeIdentity(18443, "2.6.0");

        assertThat(identity.id()).matches(".+:18443:[0-9a-f]{12}");
        assertThat(identity.port()).isEqualTo(18443);
    }

    @Test
    void aLongHostStillProducesALeaseIdThatFitsTheMetadataColumns() {
        String host = "a".repeat(120);
        NodeIdentity identity = new NodeIdentity(host, 8443, "abcdef123456", "2.6.0");

        assertThat(identity.id().length()).isLessThanOrEqualTo(128);
        assertThat(identity.id()).endsWith(":8443:abcdef123456");
        assertThat(identity.registryId()).isEqualTo(identity.host() + ":8443:abcdef123456");
    }

    @Test
    void twoProcessesNeverShareAnId() {
        NodeIdentity first = new NodeIdentity(8080, "2.6.0");
        NodeIdentity second = new NodeIdentity(8080, "2.6.0");

        assertThat(first.id()).isNotEqualTo(second.id());
        // Both the lease id and the registry key carry the process suffix, so cloned hosts
        // cannot overwrite each other's registry row while both are live.
        assertThat(first.registryId()).isNotEqualTo(second.registryId());
    }

    @Test
    void theRegistryKeyUsesTheStableHttpPortWhileTheLeaseIdUsesTheServingPort() {
        NodeIdentity identity = new NodeIdentity("h", 8443, 8080, "abc", "2.6.0");

        assertThat(identity.id()).isEqualTo("h:8443:abc");
        assertThat(identity.port()).isEqualTo(8443);
        assertThat(identity.registryPort()).isEqualTo(8080);
        assertThat(identity.registryId()).isEqualTo("h:8080:abc");
    }

    @Test
    void theServingPortFollowsTheActiveHttpsConnector() {
        TlsRuntimeState noCertificate = mock(TlsRuntimeState.class);
        when(noCertificate.active()).thenReturn(Optional.empty());
        assertThat(NodeIdentity.effectivePort(8080, noCertificate)).isEqualTo(8080);

        TlsRuntimeState active = mock(TlsRuntimeState.class);
        when(active.active()).thenReturn(Optional.of(new TlsConfig(
                TlsKeystoreFormat.PKCS12, "keystore-x.p12", "changeit", 8443, true,
                Instant.now(), "00")));
        assertThat(NodeIdentity.effectivePort(8080, active)).isEqualTo(8443);
    }
}
