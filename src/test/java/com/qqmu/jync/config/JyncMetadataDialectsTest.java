package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;

import org.junit.jupiter.api.Test;

class JyncMetadataDialectsTest {

    @Test
    void damengUsesIntegerIdentityAndDmCompatibleDdl() {
        JyncDmDialect dialect = new JyncDmDialect();

        assertThat(dialect.columnType(Types.BIGINT)).isEqualTo("bigint");
        assertThat(dialect.columnType(Types.INTEGER)).isEqualTo("int");
        assertThat(dialect.columnType(Types.BOOLEAN)).isEqualTo("number(1,0)");
        assertThat(dialect.getDefaultTimestampPrecision()).isEqualTo(6);
        assertThat(dialect.getCascadeConstraintsString()).isEmpty();
        assertThat(dialect.getDropTableString("project")).isEqualTo("drop table project");
        assertThat(dialect.getIdentityColumnSupport().supportsIdentityColumns()).isTrue();
        assertThat(dialect.getIdentityColumnSupport().hasDataTypeInIdentityColumn()).isTrue();
        assertThat(dialect.getIdentityColumnSupport().getIdentityColumnString(Types.BIGINT))
                .isEqualTo("identity(1,1)");
    }

    @Test
    void gaussSuppliesTheAggregateSupportHibernateLeavesNull() {
        JyncGaussDialect dialect = new JyncGaussDialect();

        assertThat(dialect.getAggregateSupport()).isNotNull();
        assertThat(dialect.getIdentityColumnSupport().supportsIdentityColumns()).isTrue();
    }

    @Test
    void yashanReusesOracleDdlSemantics() {
        JyncYasDialect dialect = new JyncYasDialect();

        assertThat(dialect.getIdentityColumnSupport().supportsIdentityColumns()).isTrue();
        assertThat(dialect.getDropTableString("project")).contains("cascade constraints");
        // Oracle 族默认 timestamp(9)（崖山探针验证过 timestamp(9) 可用），区别于 DM 的 6。
        assertThat(dialect.getDefaultTimestampPrecision()).isEqualTo(9);
    }
}
