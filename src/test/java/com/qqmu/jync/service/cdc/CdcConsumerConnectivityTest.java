package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;

import org.junit.jupiter.api.Test;

/**
 * A target outage (process down, connection refused) must ride the capped-backoff reconnect
 * and recover on its own; counting those attempts as apply strikes parked projects through
 * the outage and kept them parked after the target came back.
 */
class CdcConsumerConnectivityTest {

    @Test
    void aRefusedConnectionDeepInTheCauseChainIsConnectivity() {
        SQLException wrapped = new SQLException("Kafka flush failed",
                new java.net.ConnectException("Connection refused"));

        assertThat(CdcFailureClassifier.isTargetConnectivity(wrapped)).isTrue();
    }

    @Test
    void aDriverLinkFailureMessageIsConnectivityEvenWithoutTheSocketCause() {
        assertThat(CdcFailureClassifier.isTargetConnectivity(
                new SQLException("Communications link failure\n\nThe last packet sent "
                        + "successfully to the server was 0 milliseconds ago.")))
                .isTrue();
    }

    @Test
    void jdbcConnectionExceptionTypesAreConnectivity() {
        assertThat(CdcFailureClassifier.isTargetConnectivity(
                new java.sql.SQLTransientConnectionException("pool exhausted")))
                .isTrue();
        assertThat(CdcFailureClassifier.isTargetConnectivity(
                new java.sql.SQLNonTransientConnectionException("refused")))
                .isTrue();
    }

    @Test
    void aHandleClosedByTheDatabaseOrPoolIsConnectivityNotAnApplyStrike() {
        // MySQL Connector/J's wording when the pool/database closed the statement under the
        // consumer. Reconnecting gets a fresh handle and replays; parking it as APPLY_STRIKE_OUT
        // made a transient idle-timeout look like a broken target.
        assertThat(CdcFailureClassifier.isTargetConnectivity(new SQLException(
                "No operations allowed after statement closed."))).isTrue();
        assertThat(CdcFailureClassifier.isTargetConnectivity(new SQLException(
                "No operations allowed after connection closed."))).isTrue();
        assertThat(CdcFailureClassifier.classify(new SQLException(
                "No operations allowed after statement closed.")))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSIENT);
    }

    @Test
    void deterministicApplyFailuresStillStrikeOut() {
        assertThat(CdcFailureClassifier.isTargetConnectivity(
                new SQLException("Deadlock found when trying to get lock"))).isFalse();
        assertThat(CdcFailureClassifier.isTargetConnectivity(
                new SQLException("Data too long for column 'name'"))).isFalse();
        assertThat(CdcFailureClassifier.isTargetConnectivity(
                new IllegalStateException("target table missing"))).isFalse();
    }
}
