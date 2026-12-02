package com.qqmu.jync.service.cluster;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class NodeIdentityTest {

    @Test
    void theIdIsHostPortAndInstance() {
        NodeIdentity identity = new NodeIdentity("db-node-1", 8443, "abcdef123456", "2.6.0");

        assertThat(identity.id()).isEqualTo("db-node-1:8443:abcdef123456");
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
    void twoProcessesNeverShareAnId() {
        NodeIdentity first = new NodeIdentity(8080, "2.6.0");
        NodeIdentity second = new NodeIdentity(8080, "2.6.0");

        assertThat(first.id()).isNotEqualTo(second.id());
    }
}
