package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class CdcBinlogPositionsTest {

    @Test
    void comparesPositionsWithinTheSameFile() {
        assertThat(CdcBinlogPositions.atOrBefore("mysql-bin.000001", 100L,
                "mysql-bin.000001:150")).isTrue();
        assertThat(CdcBinlogPositions.atOrBefore("mysql-bin.000001", 150L,
                "mysql-bin.000001:150")).isTrue();
        assertThat(CdcBinlogPositions.atOrBefore("mysql-bin.000001", 151L,
                "mysql-bin.000001:150")).isFalse();
    }

    @Test
    void comparesRotatedFilesByTheirNumericSuffix() {
        assertThat(CdcBinlogPositions.atOrBefore("mysql-bin.000009", 900L,
                "mysql-bin.000010:4")).isTrue();
        assertThat(CdcBinlogPositions.atOrBefore("mysql-bin.000010", 5L,
                "mysql-bin.000009:999")).isFalse();
        assertThat(CdcBinlogPositions.compareFile("binlog.9", "binlog.10")).isNegative();
    }

    @Test
    void malformedAnchorsNeverMatch() {
        assertThat(CdcBinlogPositions.atOrBefore("mysql-bin.000001", 100L, "garbage"))
                .isFalse();
        assertThat(CdcBinlogPositions.atOrBefore(null, 100L, "mysql-bin.000001:150"))
                .isFalse();
    }
}
