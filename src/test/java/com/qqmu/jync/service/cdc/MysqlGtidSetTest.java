package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class MysqlGtidSetTest {

    private static final String UUID = "3E11FA47-71CA-11E1-9E33-C80AA9429562";

    @Test
    void coversSplitIntervalsAndMergesAdjacentRanges() {
        assertThat(MysqlGtidSet.covers(
                UUID + ":1-5:10-12\n," + UUID.toLowerCase() + ":6-9:13-20",
                UUID + ":1-20")).isTrue();
        assertThat(MysqlGtidSet.covers(UUID + ":1-5", UUID + ":1-6")).isFalse();
        assertThat(MysqlGtidSet.covers(UUID + ":1-10", UUID + ":8-12")).isFalse();
    }

    @Test
    void parsesMysql83TaggedGtidSets() {
        assertThat(MysqlGtidSet.covers(
                UUID + ":tag_a:1-5," + UUID + ":1-3",
                UUID + ":tag_a:2-4")).isTrue();
        assertThat(MysqlGtidSet.covers(UUID + ":1-5", UUID + ":tag_a:1-5")).isFalse();
        // Legacy tag-first spelling accepted by the connector.
        assertThat(MysqlGtidSet.covers("tag_a:" + UUID + ":1-5", UUID + ":tag_a:1-5"))
                .isTrue();
        // MySQL 8.3+ canonical chained TSIDs printed by Gtid_set::to_string and the
        // connector's getGtidSet(): the UUID appears once and tags chain after intervals.
        assertThat(MysqlGtidSet.covers(
                UUID + ":1-3:tag_a:1-5:tag_b:4-6",
                UUID + ":2-3," + UUID + ":tag_a:5:tag_b:4-6")).isTrue();
        assertThat(MysqlGtidSet.covers(
                UUID + ":1-3:tag_a:1-5", UUID + ":tag_a:6")).isFalse();
        assertThatThrownBy(() -> MysqlGtidSet.parse(UUID + ":tag_a:tag_b:1-5"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MysqlGtidSet.parse(UUID + ":1-5:tag_a"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsMalformedSets() {
        assertThatThrownBy(() -> MysqlGtidSet.parse("not-a-gtid"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MysqlGtidSet.parse(UUID + ":0-5"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MysqlGtidSet.parse(UUID + ":tag_a"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
