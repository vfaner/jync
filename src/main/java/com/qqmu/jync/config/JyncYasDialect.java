package com.qqmu.jync.config;

import org.hibernate.boot.model.TypeContributions;
import org.hibernate.dialect.DatabaseVersion;
import org.hibernate.dialect.OracleDialect;
import org.hibernate.service.ServiceRegistry;
import org.hibernate.type.SqlTypes;

/**
 * Hibernate dialect for YashanDB (崖山) as Jync's metadata store.
 *
 * <p>Yashan speaks Oracle SQL closely enough that plain {@link OracleDialect} fragments are
 * accepted unchanged — verified against YashanDB 23.4.7.100: {@code number(19,0) generated
 * by default as identity}, {@code timestamp(9)} (with and without time zone),
 * {@code varchar2(n char)}, {@code clob}, {@code number(1,0)}, sequences,
 * {@code drop table ... cascade constraints} and CHECK-constraint create/drop through
 * {@code user_constraints} all work. Unlike DM, no fragment overrides are needed — the
 * catalog only differs in the enum-migration query, which {@code MetadataEnumColumnMigration}
 * handles by reading {@code SEARCH_CONDITION} (no {@code _VC} column, same as DM).
 *
 * <p>The version is pinned to Oracle 19 semantics rather than the reported "23": keeps
 * version-gated Oracle 21/23 behavior away from a database that is Oracle-<em>compatible</em>.
 * Identity backfill goes through Hibernate's generated-keys delegate with explicit column
 * names, the one form the Yashan driver answers correctly — the bare
 * {@code RETURN_GENERATED_KEYS} form returns a ROWID and fails conversion.
 *
 * <p>The one fragment that does need replacing is timestamp binding: the Yashan driver
 * ignores the UTC calendar/offset on writes and stores JVM-zone wall clock, which breaks
 * every SQL calendar-extraction query (the dashboard's hourly buckets). {@link
 * JyncYasUtcTimestampJdbcType} restores the "stored wall clock is UTC" contract via
 * literal {@code LocalDateTime} binding — see its javadoc for the probe evidence.
 *
 * <p>Hibernate cannot infer any of this from the "YashanDB" product name, which is why
 * {@code MetadataStoreBootstrap} pins this class for {@code jdbc:yasdb:} URLs.
 */
public class JyncYasDialect extends OracleDialect {

    public JyncYasDialect() {
        super(DatabaseVersion.make(19));
    }

    @Override
    public void contributeTypes(TypeContributions typeContributions, ServiceRegistry serviceRegistry) {
        super.contributeTypes(typeContributions, serviceRegistry);
        var registry = typeContributions.getTypeConfiguration().getJdbcTypeRegistry();
        // 崖山驱动的写入换算不认 UTC 日历/偏移，把时间戳描述符换成 LocalDateTime 字面量
        // 绑定。两个槽位都替换：应用把 preferred_instant_jdbc_type 钉成 TIMESTAMP
        // （application.yml，保持 2.7 的列类型与查询语义），Instant 属性实际解析到 93 号
        // 槽位；TIMESTAMP_UTC（3003）是 Hibernate 默认偏好，super 在上面注册了
        // OffsetDateTime 版本。addDescriptor 后注册覆盖先注册，配置变化也不会漂移。
        registry.addDescriptor(JyncYasUtcTimestampJdbcType.INSTANCE);
        registry.addDescriptor(SqlTypes.TIMESTAMP, JyncYasUtcTimestampJdbcType.INSTANCE);
    }

    /**
     * {@code TIMESTAMP_UTC} 列钉成普通 {@code timestamp(6)}，不用 Oracle 方言默认的
     * {@code timestamp with time zone}。
     *
     * <p>崖山 TSTZ 列的行为偏离 Oracle（探针实证）：{@code extract(hour from tstz)} 返回
     * UTC 分量而 {@code to_char} 按会话时区换算，且驱动把 LocalDateTime 绑定按会话时区
     * 解释成绝对时刻——三者叠加后，普通 TSTZ 路线上「SQL 日历提取 = UTC 分量」与
     * 「墙钟字面存取」不可兼得。普通 timestamp 列则完全按字面存取（extract 返回字面
     * 分量），配合 {@link JyncYasUtcTimestampJdbcType} 的 UTC 墙钟绑定，恢复全应用
     * 「库里墙钟即 UTC」的契约，且不再依赖服务器/会话时区。
     */
    @Override
    protected String columnType(int sqlTypeCode) {
        if (sqlTypeCode == SqlTypes.TIMESTAMP_UTC) {
            return "timestamp(6)";
        }
        return super.columnType(sqlTypeCode);
    }
}
