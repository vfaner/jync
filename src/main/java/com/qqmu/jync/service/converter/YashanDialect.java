package com.qqmu.jync.service.converter;

import com.qqmu.jync.model.DatabaseType;

/**
 * 崖山 YashanDB 原生 DDL 风格。
 *
 * <p>与达梦同因：YashanDB 是 Oracle 兼容产品，{@code NUMBER}/{@code VARCHAR2} 能建，但它自己
 * 也有 {@code TINYINT}/{@code SMALLINT}/{@code INT}/{@code BIGINT}/{@code VARCHAR} 等原生
 * 类型名，数据库字典与下游 DDL 工具更习惯后者。值域与 Oracle 写法一致，只影响新建/新增列。
 *
 * <p>其余语义沿用 Oracle 家族实现：{@code CHAR} 按字符计长、超过 1000 字符转 {@code CLOB}、
 * 序列+触发器模拟自增（Yashan 的 IDENTITY 语法未经真库验证，不贸然启用）、标识符大小写规则。
 */
final class YashanDialect extends OracleDialect {

    YashanDialect(Integer majorVersion, boolean emptyStringAsLob, boolean preserveIdentifierCase) {
        // dmProduct stays false: Yashan has no DM AUTO_INCREMENT, and its Oracle-family
        // source types keep the portable mapping (it does not share DM's preserved names).
        super(majorVersion, emptyStringAsLob, false, preserveIdentifierCase, false);
    }

    @Override
    public SqlDialect withServerMajorVersion(Integer majorVersion) {
        return new YashanDialect(majorVersion, emptyStringAsLob(), preservesIdentifierCase());
    }

    @Override
    public SqlDialect withEmptyStringAsLob(boolean enabled) {
        return new YashanDialect(majorVersion(), enabled, preservesIdentifierCase());
    }

    @Override
    public SqlDialect withPreserveIdentifierCase(boolean preserve) {
        return new YashanDialect(majorVersion(), emptyStringAsLob(), preserve);
    }

    @Override
    public SqlDialect forProduct(DatabaseType type) {
        return type == DatabaseType.YASHANDB ? this : super.forProduct(type);
    }

    @Override
    protected String tinyIntType() {
        return "TINYINT";
    }

    @Override
    protected String smallIntType() {
        return "SMALLINT";
    }

    @Override
    protected String intType() {
        return "INT";
    }

    @Override
    protected String bigIntType() {
        return "BIGINT";
    }

    @Override
    protected String varcharType(int size) {
        if (size > 0 && size <= 1000) {
            return "VARCHAR(" + size + " CHAR)";
        }
        return clobType();
    }
}
