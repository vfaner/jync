package com.qqmu.jync.util;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class DatabaseSpaceErrorsTest {

    @Test
    void recognisesEachVendorsSpaceErrors() {
        assertThat(DatabaseSpaceErrors.matches(
                "ORA-01653: unable to extend table APP.ORDERS by 8192 in tablespace ORDERS")).isTrue();
        assertThat(DatabaseSpaceErrors.matches(
                "ORA-01654: unable to extend index APP.IDX_ORDERS by 128 in tablespace IDX")).isTrue();
        assertThat(DatabaseSpaceErrors.matches(
                "ORA-00257: archiver error. Connect internal only, until freed.")).isTrue();
        assertThat(DatabaseSpaceErrors.matches(
                "ORA-19809: limit exceeded for recovery files")).isTrue();
        assertThat(DatabaseSpaceErrors.matches(
                "Error Code: 1114. The table 'orders' is full")).isTrue();
        assertThat(DatabaseSpaceErrors.matches(
                "Error Code: 1021. Disk full (./#innodb_temp/temp_1.ibt)")).isTrue();
        assertThat(DatabaseSpaceErrors.matches(
                "Got error 28 from storage engine")).isTrue();
        assertThat(DatabaseSpaceErrors.matches(
                "Could not allocate space for object 'dbo.t'.'PK' in database 'db' because"
                        + " the 'PRIMARY' filegroup is full")).isTrue();
        assertThat(DatabaseSpaceErrors.matches(
                "The transaction log for database 'db' is full due to 'LOG_BACKUP'")).isTrue();
        assertThat(DatabaseSpaceErrors.matches(
                "ERROR: could not extend file \"base/16384/2610\": No space left on device")).isTrue();
        assertThat(DatabaseSpaceErrors.matches("表空间 ORDERS 空间不足，无法扩展")).isTrue();
    }

    @Test
    void ignoresUnrelatedFailuresThatHappenToCarrySimilarWords() {
        assertThat(DatabaseSpaceErrors.matches("duplicate key value violates unique constraint"))
                .isFalse();
        assertThat(DatabaseSpaceErrors.matches("ORA-04088: error during execution of trigger"))
                .isFalse();
        assertThat(DatabaseSpaceErrors.matches("query timeout after 300 seconds")).isFalse();
        assertThat(DatabaseSpaceErrors.matches("SCN 53100 is older than the archive floor"))
                .isFalse();
        assertThat(DatabaseSpaceErrors.matches("deadlock detected")).isFalse();
        assertThat(DatabaseSpaceErrors.matches(null)).isFalse();
    }
}
