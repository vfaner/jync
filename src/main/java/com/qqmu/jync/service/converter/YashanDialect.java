package com.qqmu.jync.service.converter;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.TargetIdentifierCase;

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
    public SqlDialect isolatedCopy() {
        YashanDialect copy = new YashanDialect(majorVersion(), emptyStringAsLob(),
                preservesIdentifierCase());
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    @Override
    public SqlDialect withServerMajorVersion(Integer majorVersion) {
        YashanDialect copy = new YashanDialect(majorVersion, emptyStringAsLob(), preservesIdentifierCase());
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    @Override
    public SqlDialect withEmptyStringAsLob(boolean enabled) {
        YashanDialect copy = new YashanDialect(majorVersion(), enabled, preservesIdentifierCase());
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    @Override
    public SqlDialect withPreserveIdentifierCase(boolean preserve) {
        YashanDialect copy = new YashanDialect(majorVersion(), emptyStringAsLob(), preserve);
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    @Override
    public SqlDialect withTargetIdentifierCase(TargetIdentifierCase identifierCase) {
        TargetIdentifierCase mode = identifierCase == null
                ? TargetIdentifierCase.AUTO : identifierCase;
        boolean preserve = preservesIdentifierCase() || mode != TargetIdentifierCase.AUTO;
        YashanDialect copy = new YashanDialect(majorVersion(), emptyStringAsLob(), preserve);
        copy.targetIdentifierCase = mode;
        return copy;
    }

    @Override
    public SqlDialect forProduct(DatabaseType type) {
        return type == DatabaseType.YASHANDB ? this : super.forProduct(type);
    }

    /**
     * Oracle→Yashan 的同源保真只覆盖真库验证过绑定的类型：NUMBER/NUMERIC/DECIMAL、DATE
     * （崖山 DATE 保留时分秒）、FLOAT、TIMESTAMP 三种形态、BINARY_FLOAT/DOUBLE。
     *
     * <p>NCHAR / NVARCHAR2 能建表但绑定值失败（YAS-00218），XMLTYPE 拒绝字符串绑定且无法
     * 查询（YAS-04401 / 00004）——这三类走可移植落地（按字符计长的 CHAR/VARCHAR 等），
     * 不保留 Oracle 声明，避免同步时在写入阶段失败。
     *
     * <p>FLOAT(p) 的二进制精度语义未探测，按裸 FLOAT 建（与达梦一致），避免把更窄的精度
     * 误当成可保留的声明。
     */
    @Override
    protected String preservedProductType(ColumnMeta column, DatabaseType sourceType) {
        String key = column.getTypeName().trim().toUpperCase(java.util.Locale.ROOT)
                .replaceAll("\\(\\d+\\)", "").replaceAll("\\s+", " ").trim();
        if ("NCHAR".equals(key) || "NVARCHAR2".equals(key) || "XMLTYPE".equals(key)) {
            return null;
        }
        if ("VARCHAR".equals(key)) {
            return preservedNativeVarchar(column);
        }
        return preservedOracleType(column, false);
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
