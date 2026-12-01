package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;

/** 轮询失败文案：GaussDB 的二进制绑定错误后面要带可执行的连接参数建议。 */
class DataSyncServiceFailureAdviceTest {

    @Test
    void aGaussDbBinaryBindFailureCarriesTheRemedy() {
        SQLException failure = new SQLException("Batch write failed at row 1 of the batch:"
                + " ERROR: incorrect binary data format in bind parameter 1");

        assertThat(DataSyncService.explainFailure(failure, DatabaseType.GAUSSDB))
                .startsWith(failure.getMessage())
                .contains("batchMode=off");
    }

    @Test
    void theSameWordingOnAnotherTargetStaysVerbatim() {
        SQLException failure = new SQLException(
                "ERROR: incorrect binary data format in bind parameter 1");

        assertThat(DataSyncService.explainFailure(failure, DatabaseType.POSTGRESQL))
                .isEqualTo(failure.getMessage());
    }
}
