package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** 同库不同表是合法方向：真正会自我覆盖的只有「读的就是写的那张表」。 */
class EtlTableReferencesTest {

    @Test
    void aQuerySelectingFromTheTargetTableIsAnOverlap() {
        assertThat(EtlTableReferences.reads(
                "SELECT * FROM old_orders WHERE status = 'NEW'", "new_orders")).isFalse();
        assertThat(EtlTableReferences.reads(
                "SELECT * FROM new_orders WHERE status = 'NEW'", "new_orders")).isTrue();
    }

    @Test
    void matchingIgnoresCaseQuotesAndTheSchemaPrefix() {
        String sql = "select * from \"NEW_ORDERS\" n join customers c on c.id = n.cid";
        assertThat(EtlTableReferences.reads(sql, "new_orders")).isTrue();
        assertThat(EtlTableReferences.reads(sql, "APP.NEW_ORDERS")).isTrue();
        assertThat(EtlTableReferences.reads("SELECT * FROM [New_Orders]", "new_orders")).isTrue();
    }

    @Test
    void commentsAndStringLiteralsDoNotCount() {
        assertThat(EtlTableReferences.reads(
                "SELECT 'new_orders' FROM old_orders", "new_orders")).isFalse();
        assertThat(EtlTableReferences.reads(
                "SELECT 1 FROM old_orders -- new_orders\n", "new_orders")).isFalse();
        assertThat(EtlTableReferences.reads(
                "SELECT /* new_orders */ 1 FROM old_orders", "new_orders")).isFalse();
    }

    @Test
    void anIdentifierPrefixIsNotATableMatch() {
        // new_orders_hist / xnew_orders are different tables; word boundaries must hold.
        assertThat(EtlTableReferences.reads("SELECT * FROM new_orders_hist", "new_orders"))
                .isFalse();
        assertThat(EtlTableReferences.reads("SELECT * FROM xnew_orders", "new_orders"))
                .isFalse();
    }

    @Test
    void mysqlEscapedQuotesDoNotSwallowTheRestOfTheQuery() {
        // MySQL 默认模式下 \' 与 "..." 都是字符串：扫描器若提前收尾，后面的目标表会被
        // 当成字面量吞掉，形成危险的漏判（评审代理实测的绕过路径）。
        assertThat(EtlTableReferences.reads(
                "SELECT * FROM old_orders WHERE note='O\\'Brien' "
                        + "AND id IN (SELECT id FROM new_orders)", "new_orders")).isTrue();
        assertThat(EtlTableReferences.reads(
                "SELECT * FROM old_orders WHERE note = \"it's\" "
                        + "AND id IN (SELECT id FROM new_orders)", "new_orders")).isTrue();
    }

    @Test
    void nonMysqlBackslashesAndMysqlHashCommentsDoNotHideTheTarget() {
        // PostgreSQL treats the backslash in 'C:\' literally; the quote closes the literal.
        assertThat(EtlTableReferences.reads(
                "SELECT * FROM old_orders WHERE note = 'C:\\' "
                        + "AND id IN (SELECT id FROM new_orders)", "new_orders",
                com.qqmu.jync.model.DatabaseType.DialectFamily.POSTGRES)).isTrue();
        // MySQL's # line comment may contain an apostrophe without opening a literal.
        assertThat(EtlTableReferences.reads(
                "SELECT * FROM old_orders # it's a comment\n"
                        + "AND id IN (SELECT id FROM new_orders)", "new_orders",
                com.qqmu.jync.model.DatabaseType.DialectFamily.MYSQL)).isTrue();
        // MySQL's backslash escape applies inside a double-quoted string too.
        assertThat(EtlTableReferences.reads(
                "SELECT \"a\\\"b\" FROM new_orders", "new_orders",
                com.qqmu.jync.model.DatabaseType.DialectFamily.MYSQL)).isTrue();
    }

    @Test
    void literalAndIdentifierFormsCannotHideTheTargetTable() {
        assertThat(EtlTableReferences.reads(
                "SELECT $$'$$ AS x FROM new_orders", "new_orders",
                com.qqmu.jync.model.DatabaseType.DialectFamily.POSTGRES)).isTrue();
        assertThat(EtlTableReferences.reads(
                "SELECT q'[a' --]' AS x FROM new_orders", "new_orders",
                com.qqmu.jync.model.DatabaseType.DialectFamily.ORACLE)).isTrue();
        assertThat(EtlTableReferences.reads(
                "SELECT [a--b] AS x FROM new_orders", "new_orders",
                com.qqmu.jync.model.DatabaseType.DialectFamily.SQLSERVER)).isTrue();
        assertThat(EtlTableReferences.reads(
                "SELECT 1--1 FROM new_orders", "new_orders",
                com.qqmu.jync.model.DatabaseType.DialectFamily.MYSQL)).isTrue();
    }

    @Test
    void missingInputNeverClaimsAnOverlap() {
        assertThat(EtlTableReferences.reads(null, "t")).isFalse();
        assertThat(EtlTableReferences.reads("SELECT 1", null)).isFalse();
        assertThat(EtlTableReferences.reads("  ", "t")).isFalse();
    }
}
