package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;

import org.junit.jupiter.api.Test;

/**
 * A target generated/computed column added after the write plan was cached rejects writes
 * with a vendor-specific signature. Recognizing them lets the applier drop the plan and
 * replay with the column omitted instead of accumulating apply strikes.
 */
class CdcGeneratedColumnErrorTest {

    @Test
    void recognizesEachProductsSignature() {
        assertThat(CdcEventApplier.isGeneratedColumnError(
                new SQLException("cannot insert a non-DEFAULT value into column", "428C9", 0)))
                .isTrue();                                    // PostgreSQL
        assertThat(CdcEventApplier.isGeneratedColumnError(
                new SQLException("The value specified for generated column", "HY000", 3105)))
                .isTrue();                                    // MySQL
        assertThat(CdcEventApplier.isGeneratedColumnError(new SQLException(
                "The column 'TOTAL' cannot be modified because it is either a computed"
                        + " column or is the result of a UNION operator.", "HY000", 271)))
                .isTrue();                                    // SQL Server (by wording)
        assertThat(CdcEventApplier.isGeneratedColumnError(
                new SQLException("ORA-54013: INSERT operation disallowed on virtual columns",
                        "72000", 54013)))
                .isTrue();                                    // Oracle
        assertThat(CdcEventApplier.isGeneratedColumnError(
                new SQLException("Column TOTAL is a generated column")))
                .isTrue();                                    // wording fallback (H2)
    }

    @Test
    void ordinaryFailuresAreNotMistakenForGeneratedColumns() {
        assertThat(CdcEventApplier.isGeneratedColumnError(
                new SQLException("duplicate key value violates unique constraint", "23505", 0)))
                .isFalse();
        assertThat(CdcEventApplier.isGeneratedColumnError(
                new SQLException("Unknown column 'X' in 'field list'", "42S22", 1054)))
                .isFalse();
        // Oracle ORA-00271 shares code 271 but is completely unrelated.
        assertThat(CdcEventApplier.isGeneratedColumnError(
                new SQLException("ORA-00271: there are no files needing media recovery",
                        "72000", 271)))
                .isFalse();
    }
}
