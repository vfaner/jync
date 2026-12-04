package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Properties;

import org.apache.kafka.common.config.SslConfigs;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.util.CryptoUtil;

class KafkaClientsTest {

    private final CryptoUtil crypto = mock(CryptoUtil.class);
    private final KafkaClients clients = new KafkaClients(crypto);

    @Test
    void aCustomTruststoreAndKeystoreBecomeSslClientProperties() {
        when(crypto.decrypt("enc:trust")).thenReturn("trust-secret");
        when(crypto.decrypt("enc:store")).thenReturn("store-secret");
        when(crypto.decrypt("enc:key")).thenReturn("key-secret");
        KafkaTarget target = new KafkaTarget();
        target.setBootstrapServers("broker:9093");
        target.setSecurityProtocol("SASL_SSL");
        target.setSaslMechanism("SCRAM-SHA-512");
        target.setSaslUsername("jync");
        target.setSslStoreType("PKCS12");
        target.setSslTruststoreLocation("/etc/jync/trust.p12");
        target.setSslTruststorePasswordEnc("enc:trust");
        target.setSslKeystoreLocation("/etc/jync/client.p12");
        target.setSslKeystorePasswordEnc("enc:store");
        target.setSslKeyPasswordEnc("enc:key");

        Properties props = clients.properties(target, "sasl-secret");

        assertThat(props.getProperty("security.protocol")).isEqualTo("SASL_SSL");
        assertThat(props.getProperty(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG))
                .isEqualTo("/etc/jync/trust.p12");
        assertThat(props.getProperty(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG))
                .isEqualTo("PKCS12");
        assertThat(props.getProperty(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG))
                .isEqualTo("trust-secret");
        assertThat(props.getProperty(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG))
                .isEqualTo("/etc/jync/client.p12");
        assertThat(props.getProperty(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG))
                .isEqualTo("store-secret");
        assertThat(props.getProperty(SslConfigs.SSL_KEY_PASSWORD_CONFIG))
                .isEqualTo("key-secret");
        assertThat(props.getProperty("sasl.mechanism")).isEqualTo("SCRAM-SHA-512");
        assertThat(props.getProperty("sasl.jaas.config"))
                .contains("ScramLoginModule").contains("username=\"jync\"");
    }

    @Test
    void plaintextTargetsDoNotCarrySslStoreProperties() {
        KafkaTarget target = new KafkaTarget();
        target.setBootstrapServers("broker:9092");
        target.setSecurityProtocol("PLAINTEXT");

        Properties props = clients.properties(target, null);

        assertThat(props.getProperty("security.protocol")).isEqualTo("PLAINTEXT");
        assertThat(props.getProperty(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG)).isNull();
        assertThat(props.getProperty(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG)).isNull();
        assertThat(props.getProperty("sasl.mechanism")).isNull();
    }
}
