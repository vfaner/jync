package com.qqmu.jync.util;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** The masks keep enough shape to tell connections apart and remove what leaks. */
class ConnectionMaskTest {

    @Test
    void ipv4KeepsTheNetworkPart() {
        assertThat(ConnectionMask.host("10.20.30.40")).isEqualTo("10.20.*.*");
        assertThat(ConnectionMask.host("127.0.0.1")).isEqualTo("127.0.*.*");
    }

    @Test
    void ipv6KeepsTheFirstTwoGroups() {
        assertThat(ConnectionMask.host("fe80::1")).isEqualTo("fe80::***");
        assertThat(ConnectionMask.host("2001:db8:85a3::8a2e")).isEqualTo("2001:db8:***");
    }

    @Test
    void hostnamesKeepTheFirstLabel() {
        assertThat(ConnectionMask.host("db-prod-01.internal")).isEqualTo("db-prod-01.***");
        assertThat(ConnectionMask.host("localhost")).isEqualTo("localhost.***");
    }

    @Test
    void portsAreAlwaysOpaque() {
        assertThat(ConnectionMask.address("10.20.30.40", 3306)).isEqualTo("10.20.*.*:****");
        assertThat(ConnectionMask.address("db1.internal", null)).isEqualTo("db1.***");
        assertThat(ConnectionMask.address("", 3306)).isEmpty();
    }


    @Test
    void usernamesKeepTwoCharactersAtMost() {
        assertThat(ConnectionMask.username("root")).isEqualTo("ro***");
        assertThat(ConnectionMask.username("c##jync_logminer")).isEqualTo("c#***");
        assertThat(ConnectionMask.username("ab")).isEqualTo("***");
        assertThat(ConnectionMask.username(null)).isNull();
    }

    @Test
    void brokerListsAreMaskedPerEntry() {
        assertThat(ConnectionMask.bootstrapServers("broker1:9092,broker2:9093"))
                .isEqualTo("broker1.***:****,broker2.***:****");
        assertThat(ConnectionMask.bootstrapServers("10.20.30.40:9092"))
                .isEqualTo("10.20.*.*:****");
        assertThat(ConnectionMask.bootstrapServers(null)).isNull();
        // RocketMQ NameServer lists use semicolons; the separator must survive masking.
        assertThat(ConnectionMask.bootstrapServers("ns1.example.com:9876;ns2.example.com:9876"))
                .isEqualTo("ns1.***:****;ns2.***:****");
        assertThat(ConnectionMask.bootstrapServers("10.0.0.1:9876;10.0.0.2:9876"))
                .isEqualTo("10.0.*.*:****;10.0.*.*:****");
        assertThat(ConnectionMask.bootstrapServers("[fe80::1]:9092,broker2:9093"))
                .isEqualTo("fe80::***:****,broker2.***:****");
    }
}
