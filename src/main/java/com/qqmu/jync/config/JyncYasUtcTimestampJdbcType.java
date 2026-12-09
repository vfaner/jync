package com.qqmu.jync.config;

import java.sql.CallableStatement;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

import org.hibernate.type.SqlTypes;
import org.hibernate.type.descriptor.ValueBinder;
import org.hibernate.type.descriptor.ValueExtractor;
import org.hibernate.type.descriptor.WrapperOptions;
import org.hibernate.type.descriptor.java.JavaType;
import org.hibernate.type.descriptor.jdbc.BasicBinder;
import org.hibernate.type.descriptor.jdbc.BasicExtractor;
import org.hibernate.type.descriptor.jdbc.JdbcLiteralFormatter;
import org.hibernate.type.descriptor.jdbc.internal.JdbcLiteralFormatterTemporal;
import org.hibernate.type.spi.TypeConfiguration;

import jakarta.persistence.TemporalType;

/**
 * 崖山元数据库专用的 {@code TIMESTAMP_UTC} 描述符：以 {@link LocalDateTime} 字面量存取 UTC 墙钟。
 *
 * <p>崖山 JDBC 驱动（1.9.27，实测）对 {@code timestamp} 列的时间绑定有两个怪癖：
 * <ul>
 *   <li><b>写入忽略日历/时区参数</b>：{@code setTimestamp(i, ts, utcCalendar)} 与
 *       {@code setObject(i, OffsetDateTime-UTC, TIMESTAMP_WITH_TIMEZONE)} 都按 <b>JVM 默认时区</b>
 *       换算成墙钟入库（东八区机器上 02:30Z 存成 10:30）；</li>
 *   <li><b>读取却遵循日历</b>：{@code getTimestamp(i, utcCalendar)} 把库里墙钟按日历时区解释，
 *       写读两侧规则不对称。</li>
 * </ul>
 *
 * <p>后果：Hibernate 默认的 {@code TimestampUtcAsOffsetDateTimeJdbcType} 往返自洽（读写同为
 * JVM 时区），但库里墙钟不是 UTC——所有在 SQL 里做日历提取的查询（看板按小时分桶的
 * {@code year()/month()/day()/hour()} 分组）会把东八区墙钟当成 UTC，整条趋势曲线归零。
 * 唯一按字面入库、不做任何时区换算的绑定是 {@code setObject(i, LocalDateTime)}（探针实证），
 * 因此这里把 Instant 显式换算成 UTC 墙钟后按 LocalDateTime 绑定，读取按 UTC 墙钟还原，
 * 恢复「库里墙钟即 UTC」这一全应用契约（application.yml 的 {@code hibernate.jdbc.time_zone: UTC}
 * 与 {@code DashboardService.hourOf} 都以此为前提）。
 *
 * <p>由 {@link JyncYasDialect#contributeTypes} 同时注册到 {@code TIMESTAMP}（应用把
 * {@code preferred_instant_jdbc_type} 钉成 TIMESTAMP，Instant 属性与查询参数实际解析到
 * 这个槽位）与 {@code TIMESTAMP_UTC}（Hibernate 默认偏好）两个槽位，只作用于以崖山为
 * 元数据库的 SessionFactory。原生查询返回的 {@code java.sql.Timestamp} 标量也经本描述符
 * 提取（按 UTC 墙钟还原），与写入侧对称。
 */
public class JyncYasUtcTimestampJdbcType implements org.hibernate.type.descriptor.jdbc.JdbcType {

    public static final JyncYasUtcTimestampJdbcType INSTANCE = new JyncYasUtcTimestampJdbcType();

    @Override
    public int getJdbcTypeCode() {
        return Types.TIMESTAMP;
    }

    /** 注册键：替换 {@code SqlTypes.TIMESTAMP_UTC} 上的默认描述符。 */
    @Override
    public int getDefaultSqlTypeCode() {
        return SqlTypes.TIMESTAMP_UTC;
    }

    @Override
    public String getFriendlyName() {
        return "TIMESTAMP_UTC (Yashan UTC wall clock)";
    }

    @Override
    public String toString() {
        return JyncYasUtcTimestampJdbcType.class.getSimpleName();
    }

    @Override
    public JavaType<?> getRecommendedJavaType(Integer length, Integer scale,
                                              TypeConfiguration typeConfiguration) {
        return typeConfiguration.getJavaTypeRegistry().resolveDescriptor(Instant.class);
    }

    @Override
    public Class<?> getPreferredJavaTypeClass(WrapperOptions options) {
        return Instant.class;
    }

    @Override
    public <T> JdbcLiteralFormatter<T> getJdbcLiteralFormatter(JavaType<T> javaType) {
        return new JdbcLiteralFormatterTemporal<>(javaType, TemporalType.TIMESTAMP);
    }

    @Override
    public <X> ValueBinder<X> getBinder(final JavaType<X> javaType) {
        return new BasicBinder<>(javaType, this) {
            @Override
            protected void doBind(PreparedStatement st, X value, int index,
                                  WrapperOptions wrapperOptions) throws SQLException {
                st.setObject(index, utcWallClock(javaType.unwrap(value, Instant.class, wrapperOptions)));
            }

            @Override
            protected void doBind(CallableStatement st, X value, String name,
                                  WrapperOptions wrapperOptions) throws SQLException {
                st.setObject(name, utcWallClock(javaType.unwrap(value, Instant.class, wrapperOptions)));
            }
        };
    }

    @Override
    public <X> ValueExtractor<X> getExtractor(final JavaType<X> javaType) {
        return new BasicExtractor<>(javaType, this) {
            @Override
            protected X doExtract(ResultSet rs, int position, WrapperOptions wrapperOptions)
                    throws SQLException {
                return fromUtcWallClock(rs.getObject(position, LocalDateTime.class),
                        javaType, wrapperOptions);
            }

            @Override
            protected X doExtract(CallableStatement statement, int position, WrapperOptions wrapperOptions)
                    throws SQLException {
                return fromUtcWallClock(statement.getObject(position, LocalDateTime.class),
                        javaType, wrapperOptions);
            }

            @Override
            protected X doExtract(CallableStatement statement, String name, WrapperOptions wrapperOptions)
                    throws SQLException {
                return fromUtcWallClock(statement.getObject(name, LocalDateTime.class),
                        javaType, wrapperOptions);
            }

            private X fromUtcWallClock(LocalDateTime stored, JavaType<X> javaType,
                                       WrapperOptions wrapperOptions) {
                return javaType.wrap(stored == null ? null : stored.toInstant(ZoneOffset.UTC),
                        wrapperOptions);
            }
        };
    }

    static LocalDateTime utcWallClock(Instant instant) {
        return instant == null ? null : LocalDateTime.ofInstant(instant, ZoneOffset.UTC);
    }
}
