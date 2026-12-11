package com.qqmu.jync.service.converter;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * The Oracle direct-path decoration may only touch the plain INSERT shape: a hinted MERGE
 * would be a syntax error, and every other dialect must pass the statement through untouched.
 */
class DirectPathInsertSqlTest {

    @Test
    void oracleDecoratesThePlainInsertOnly() {
        OracleDialect oracle = new OracleDialect();
        assertThat(oracle.directPathInsertSql("INSERT INTO \"T\" (\"A\") VALUES (?)"))
                .isEqualTo("INSERT /*+ APPEND_VALUES */ INTO \"T\" (\"A\") VALUES (?)");
        assertThat(oracle.directPathInsertSql("MERGE INTO \"T\" USING (SELECT ? FROM dual)"))
                .isEqualTo("MERGE INTO \"T\" USING (SELECT ? FROM dual)");
        assertThat(oracle.directPathInsertSql(null)).isNull();
    }

    @Test
    void directPathIsANoOpOnEveryOtherDialect() {
        assertThat(new PostgresqlDialect().directPathInsertSql("INSERT INTO t VALUES (?)"))
                .isEqualTo("INSERT INTO t VALUES (?)");
        assertThat(new MySqlDialect().directPathInsertSql("INSERT INTO t VALUES (?)"))
                .isEqualTo("INSERT INTO t VALUES (?)");
    }
}
