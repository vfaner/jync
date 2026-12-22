package com.qqmu.jync.service.converter;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.TargetIdentifierCase;

/**
 * 达梦 DM 原生 DDL 风格。
 *
 * <p>DM 同时接受 Oracle 兼容写法（{@code NUMBER(n)}、{@code VARCHAR2}）与自己的原生类型，
 * 但达梦的 DBA、数据字典与下游 DDL 对比工具习惯的是原生名字：{@code INT}/{@code BIGINT}
 * 而不是 {@code NUMBER(10)}/{@code NUMBER(19)}，{@code VARCHAR} 而不是 {@code VARCHAR2}。
 * 值域与 Oracle 写法完全一致，切换只影响新建 / 新增列的 DDL，不改写入与同步逻辑。
 *
 * <p>其余语义沿用 Oracle 家族实现，它们本就是 DM 支持的：超过 1000 字符的变长文本转
 * {@code CLOB}、整数主键列使用 DM 的 {@code AUTO_INCREMENT}、标识符大小写规则。
 * 但 DM 的 {@code CHAR}/{@code NCHAR} 按字节计长并忽略 {@code CHAR} 修饰（实测 DM8 的
 * {@code CHAR(10 CHAR)} 仍只能放 10 字节），所以跨族字符列落到按字符计长的
 * {@code VARCHAR(n CHAR)} / {@code NVARCHAR(n)}。{@code DECIMAL(p,s)}、{@code DATE}、
 * {@code TIMESTAMP}、{@code CLOB}/{@code BLOB} 已是达梦原生写法，无需覆盖。
 *
 * <p>浮点仍保留 {@code BINARY_FLOAT}/{@code BINARY_DOUBLE}（DM 支持该 Oracle 兼容类型），
 * 避免改变既有同步的数值精度与绑定路径；二进制仍走 {@code RAW}/{@code BLOB}。
 */
final class DmDialect extends OracleDialect {

    DmDialect(Integer majorVersion, boolean emptyStringAsLob, boolean preserveIdentifierCase) {
        super(majorVersion, emptyStringAsLob, false, preserveIdentifierCase, true);
    }

    @Override
    public SqlDialect isolatedCopy() {
        DmDialect copy = new DmDialect(majorVersion(), emptyStringAsLob(),
                preservesIdentifierCase());
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    @Override
    public SqlDialect withServerMajorVersion(Integer majorVersion) {
        DmDialect copy = new DmDialect(majorVersion, emptyStringAsLob(), preservesIdentifierCase());
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    @Override
    public SqlDialect withEmptyStringAsLob(boolean enabled) {
        DmDialect copy = new DmDialect(majorVersion(), enabled, preservesIdentifierCase());
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    @Override
    public SqlDialect withPreserveIdentifierCase(boolean preserve) {
        DmDialect copy = new DmDialect(majorVersion(), emptyStringAsLob(), preserve);
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    @Override
    public SqlDialect withTargetIdentifierCase(TargetIdentifierCase identifierCase) {
        TargetIdentifierCase mode = identifierCase == null
                ? TargetIdentifierCase.AUTO : identifierCase;
        boolean preserve = preservesIdentifierCase() || mode != TargetIdentifierCase.AUTO;
        DmDialect copy = new DmDialect(majorVersion(), emptyStringAsLob(), preserve);
        copy.targetIdentifierCase = mode;
        return copy;
    }

    @Override
    public SqlDialect forProduct(DatabaseType type) {
        // Chained through the factory: keep the DM rendering when the product is still DM.
        return type == DatabaseType.DM ? this : super.forProduct(type);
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
    protected String charType(int size) {
        // DM's CHAR/NCHAR count BYTES and ignore the CHAR qualifier (probed on DM8:
        // CHAR(10 CHAR) still rejects ten CJK characters). A cross-family CHAR(n) source
        // therefore lands as character-semantics VARCHAR(n CHAR); otherwise values that
        // fit the source column fail on the target with "String truncated".
        return varcharType(size);
    }

    @Override
    protected String varcharType(int size) {
        // Same width policy as the Oracle family: CHAR semantics keep CJK values inside the
        // declared width, and anything past 1000 characters (or unknown) becomes CLOB so the
        // column can hold its own data.
        if (size > 0 && size <= 1000) {
            return "VARCHAR(" + size + " CHAR)";
        }
        return clobType();
    }
}
