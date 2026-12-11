package com.qqmu.jync.model;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * sendStringParametersAsUnicode=false 让字符串参数按 varchar 发送：varchar 游标/键列上的
 * 比较不再被隐式 nvarchar 转换拖成索引扫描（轮询增量的经典提速项）。
 */
class SqlServerPresetUrlTest {

    @Test
    void sqlServerPresetsSendStringParamsAsVarchar() {
        assertThat(DatabaseType.SQLSERVER.getUrlTemplate())
                .contains("sendStringParametersAsUnicode=false");
    }
}
