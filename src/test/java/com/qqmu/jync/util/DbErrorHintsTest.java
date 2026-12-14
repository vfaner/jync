package com.qqmu.jync.util;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;

import org.junit.jupiter.api.Test;

/** 空间类错误追加中文提示，普通错误与内存溢出错误保持原样。 */
class DbErrorHintsTest {

    @Test
    void outOfSpaceGetsTheOperatorHint() {
        SQLException error = new SQLException("Out of space");

        assertThat(DbErrorHints.spaceSuffix(error))
                .contains("out of space")
                .contains("not a heap issue")
                .contains("tablespace");
    }

    @Test
    void knownSpaceCodesAreRecognisedEvenWhenTheTextIsOpaque() {
        assertThat(DbErrorHints.spaceSuffix(new SQLException("failed", "HY000", 1653)))
                .contains("out of space");
        assertThat(DbErrorHints.spaceSuffix(new SQLException("failed", "53100", 0)))
                .contains("out of space");
        assertThat(DbErrorHints.spaceSuffix(new SQLException("failed", "HY000", 1114)))
                .contains("out of space");
    }

    @Test
    void vendorSpecificSpaceMessagesAreRecognisedByTheSharedMatcher() {
        assertThat(DbErrorHints.spaceSuffix(new SQLException(
                "Could not allocate space for object 'dbo.t' in database 'db' because the"
                        + " 'PRIMARY' filegroup is full"))).contains("out of space");
        assertThat(DbErrorHints.spaceSuffix(new SQLException(
                "Got error 28 from storage engine"))).contains("out of space");
        assertThat(DbErrorHints.spaceSuffix(new SQLException(
                "ORA-19809: limit exceeded for recovery files"))).contains("out of space");
        assertThat(DbErrorHints.spaceSuffix(new SQLException("failed", "HY000", 1688)))
                .contains("out of space");
    }

    @Test
    void anAlreadyAnnotatedErrorDoesNotGetTheSuffixTwice() {
        SQLException annotated = new SQLException("Batch write failed: ORA-01653"
                + DbErrorHints.spaceSuffix(new SQLException("ORA-01653")));
        SQLException outer = new SQLException("Row write failed", "HY000", 1653, annotated);

        assertThat(DbErrorHints.spaceSuffix(outer)).isEmpty();
    }

    @Test
    void aWrappedCauseIsInspected() {
        SQLException root = new SQLException("No space left on device");
        SQLException outer = new SQLException("Batch write failed", "HY000", 0, root);

        assertThat(DbErrorHints.spaceSuffix(outer)).contains("out of space");
    }

    @Test
    void ordinaryFailuresAreLeftAlone() {
        assertThat(DbErrorHints.spaceSuffix(new SQLException("Duplicate entry '1'")))
                .isEmpty();
        assertThat(DbErrorHints.spaceSuffix(new SQLException("Unknown column 'x'")))
                .isEmpty();
    }

    @Test
    void heapErrorsAreNotMistakenForDiskSpace() {
        assertThat(DbErrorHints.spaceSuffix(new OutOfMemoryError("Java heap space")))
                .isEmpty();
        assertThat(DbErrorHints.spaceSuffix(new SQLException("java heap space is exhausted")))
                .isEmpty();
    }
}
