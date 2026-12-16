package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * test_decoding must not receive the pgoutput-only "streaming" slot option: PostgreSQL 16
 * rejects it in the plugin startup callback ("option streaming = on is unknown").
 */
class PgStreamingPeekTest {

    @Test
    void testDecodingPeekDoesNotPassTheUnsupportedStreamingOption() {
        assertThat(PgLogicalDialect.POSTGRES.peekChangesSql())
                .doesNotContain("streaming")
                .contains("include-timestamp");
        assertThat(PgLogicalDialect.OPENGAUSS.peekChangesSql())
                .doesNotContain("streaming");
    }
}
