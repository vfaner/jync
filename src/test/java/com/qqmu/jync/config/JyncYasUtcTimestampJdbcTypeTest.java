package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;

import org.hibernate.type.SqlTypes;
import org.hibernate.type.descriptor.ValueBinder;
import org.hibernate.type.descriptor.ValueExtractor;
import org.hibernate.type.descriptor.WrapperOptions;
import org.hibernate.type.descriptor.java.InstantJavaType;
import org.junit.jupiter.api.Test;

/**
 * 崖山 TIMESTAMP_UTC 描述符的绑定/提取契约。
 *
 * <p>崖山驱动写入时忽略 UTC 日历、按 JVM 时区换算墙钟（探针实证），唯一按字面入库的
 * 绑定是 {@code setObject(LocalDateTime)}；这里钉住「绑定传出 UTC 墙钟、提取按 UTC 还原」，
 * 与 JVM 默认时区无关。真库端到端由 MetadataStoreYashanIT 覆盖。
 */
class JyncYasUtcTimestampJdbcTypeTest {

    private static final Instant SAMPLE = Instant.parse("2026-12-09T02:30:00Z");
    /** SAMPLE 的 UTC 墙钟。东八区 JVM 上错误实现会传 10:30。 */
    private static final LocalDateTime UTC_WALL = LocalDateTime.of(2026, 12, 9, 2, 30);

    @Test
    void binderWritesTheUtcWallClockAsLocalDateTime() throws Exception {
        PreparedStatement statement = mock(PreparedStatement.class);
        ValueBinder<Instant> binder =
                JyncYasUtcTimestampJdbcType.INSTANCE.getBinder(InstantJavaType.INSTANCE);

        binder.bind(statement, SAMPLE, 1, mock(WrapperOptions.class));

        verify(statement).setObject(1, UTC_WALL);
    }

    @Test
    void binderWritesNullsWithThePlainTimestampCode() throws Exception {
        PreparedStatement statement = mock(PreparedStatement.class);
        ValueBinder<Instant> binder =
                JyncYasUtcTimestampJdbcType.INSTANCE.getBinder(InstantJavaType.INSTANCE);

        binder.bind(statement, null, 3, mock(WrapperOptions.class));

        verify(statement).setNull(3, Types.TIMESTAMP);
    }

    @Test
    void extractorRestoresTheInstantFromTheUtcWallClock() throws Exception {
        ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getObject(1, LocalDateTime.class)).thenReturn(UTC_WALL);
        ValueExtractor<Instant> extractor =
                JyncYasUtcTimestampJdbcType.INSTANCE.getExtractor(InstantJavaType.INSTANCE);

        assertThat(extractor.extract(resultSet, 1, mock(WrapperOptions.class))).isEqualTo(SAMPLE);
    }

    @Test
    void extractorMapsNullColumnsToNull() throws Exception {
        ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getObject(1, LocalDateTime.class)).thenReturn(null);
        ValueExtractor<Instant> extractor =
                JyncYasUtcTimestampJdbcType.INSTANCE.getExtractor(InstantJavaType.INSTANCE);

        assertThat(extractor.extract(resultSet, 1, mock(WrapperOptions.class))).isNull();
    }

    @Test
    void theDescriptorOccupiesTheTimestampUtcSlot() {
        // addDescriptor 以 getDefaultSqlTypeCode() 为键：必须正好落在 TIMESTAMP_UTC 槽位上，
        // 才能替换掉 Dialect.contributeTypes 先注册的 OffsetDateTime 版本。方言还会把它
        // 显式注册到 TIMESTAMP 槽位（应用把 preferred_instant_jdbc_type 钉成 TIMESTAMP）。
        assertThat(JyncYasUtcTimestampJdbcType.INSTANCE.getDefaultSqlTypeCode())
                .isEqualTo(SqlTypes.TIMESTAMP_UTC);
        assertThat(JyncYasUtcTimestampJdbcType.INSTANCE.getJdbcTypeCode())
                .isEqualTo(Types.TIMESTAMP);
        assertThat(JyncYasUtcTimestampJdbcType.utcWallClock(SAMPLE)).isEqualTo(UTC_WALL);
        assertThat(JyncYasUtcTimestampJdbcType.utcWallClock(null)).isNull();
    }
}
