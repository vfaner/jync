package com.qqmu.jync.util;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;

/**
 * 只有在错误措辞足够明确时才追加建议：二进制绑定格式错误是 GaussDB 私有批量报文的典型
 * 症状，运维可以按提示把 batchMode（以及 bytea 列的 blobMode）关掉再试；其他库、其他
 * 错误原样返回，不让建议误导人。
 */
class JdbcErrorAdviceTest {

    private static final String MESSAGE = "Batch write failed at row 1 of the batch:"
            + " ERROR: incorrect binary data format in bind parameter 1";

    @Test
    void aGaussDbTargetGetsTheConcreteRemedy() {
        assertThat(JdbcErrorAdvice.hintFor(MESSAGE, DatabaseType.GAUSSDB))
                .contains("batchMode=off")
                .contains("blobMode=off");
    }

    @Test
    void anUnknownTargetGetsTheConditionalWording() {
        assertThat(JdbcErrorAdvice.hintFor(MESSAGE, null))
                .contains("if the target is Huawei GaussDB")
                .contains("batchMode=off");
    }

    @Test
    void otherTargetsAndUnrelatedErrorsAreLeftAlone() {
        assertThat(JdbcErrorAdvice.hintFor(MESSAGE, DatabaseType.POSTGRESQL)).isEmpty();
        assertThat(JdbcErrorAdvice.hintFor("relation \"orders\" does not exist",
                DatabaseType.GAUSSDB)).isEmpty();
        assertThat(JdbcErrorAdvice.hintFor(null, DatabaseType.GAUSSDB)).isEmpty();
    }

    @Test
    void uniqueConstraintConflictsGetAnActionableHint() {
        String pgMessage = "ERROR: duplicate key value violates unique constraint"
                + " \"drug_apply_detail_uq_apply_detail$drug_id\" Detail: Key"
                + " (apply_id, drug_id, lot)=(1, 2, 3) already exists.";
        assertThat(JdbcErrorAdvice.hintFor(pgMessage, DatabaseType.KINGBASE))
                .contains("unique-constraint conflict")
                .contains("WHERE predicates")
                .contains("duplicate values");
        assertThat(JdbcErrorAdvice.hintFor("Duplicate entry '1' for key 'PRIMARY'",
                DatabaseType.MYSQL))
                .contains("unique-constraint conflict")
                .doesNotContain("WHERE predicates", "PostgreSQL", "Kingbase");
        assertThat(JdbcErrorAdvice.hintFor("ORA-00001: unique constraint (APP.UQ) violated",
                DatabaseType.ORACLE))
                .contains("unique-constraint conflict")
                .doesNotContain("WHERE predicates", "PostgreSQL", "Kingbase");
        String advised = pgMessage + JdbcErrorAdvice.hintFor(pgMessage, DatabaseType.KINGBASE);
        assertThat(JdbcErrorAdvice.hintFor(advised, DatabaseType.KINGBASE)).isEmpty();
    }

    @Test
    void aMessageThatAlreadyCarriesTheHintIsNotAdvisedTwice() {
        String advised = MESSAGE + JdbcErrorAdvice.hintFor(MESSAGE, DatabaseType.GAUSSDB);

        assertThat(JdbcErrorAdvice.hintFor(advised, DatabaseType.GAUSSDB)).isEmpty();
    }

    @Test
    void damengUniqueViolationGetsAnEtlSpecificHint() {
        String dm = "Violate unique constraint on [HR_ANNUAL_EXAM]"
                + " [D_PK_HR_ANNUAL_EXAM]";
        String etl = JdbcErrorAdvice.etlHintFor(dm, DatabaseType.DM);
        assertThat(etl)
                .contains("ETL upsert key conflict")
                .contains("upsert key columns")
                .contains("primary key/unique constraint");
        assertThat(JdbcErrorAdvice.hintFor(dm, DatabaseType.DM))
                .contains("unique-constraint conflict")
                .doesNotContain("WHERE predicates", "PostgreSQL", "Kingbase");
        String advised = dm + etl;
        assertThat(JdbcErrorAdvice.etlHintFor(advised, DatabaseType.DM)).isEmpty();
        assertThat(JdbcErrorAdvice.etlHintFor("违反唯一约束 [T] [PK_T]", DatabaseType.DM))
                .contains("ETL upsert key conflict");
    }
}
