package com.qqmu.jync.service.etl;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;

/**
 * The ETL resume key is stored as the source driver's text rendering of the last copied
 * key. For a zone-less temporal column that text is a wall clock, and binding it through
 * {@code Timestamp.valueOf} re-reads it in the JVM's default zone — a pre-1949 Shanghai
 * DST-gap time (1948-05-01 00:00, say) moves forward an hour, so the continuation query
 * skips every row in that hour.
 */
class JdbcEtlSourceResumeKeyTest {

    @Test
    void anIotdbBooleanResumeKeyIsInlinedAsABooleanLiteral() {
        assertThat(JdbcEtlSource.resumeKeyLiteral(
                new EtlCheckpointValue(Types.BOOLEAN, "true"), DatabaseType.IOTDB))
                .isEqualTo("true");
        assertThat(JdbcEtlSource.resumeKeyLiteral(
                new EtlCheckpointValue(Types.BOOLEAN, "FALSE"), DatabaseType.IOTDB))
                .isEqualTo("false");
        assertThat(JdbcEtlSource.resumeKeyLiteral(
                new EtlCheckpointValue(Types.BOOLEAN, "1"), DatabaseType.IOTDB))
                .isEqualTo("true");
        assertThat(JdbcEtlSource.resumeKeyLiteral(
                new EtlCheckpointValue(Types.BOOLEAN, "0"), DatabaseType.IOTDB))
                .isEqualTo("false");
    }

    @Test
    void booleansAndPostgresTimesWithZoneBindWithTheirTypedValues() throws Exception {
        PreparedStatement booleanPs = mock(PreparedStatement.class);
        JdbcEtlSource.bindResumeKey(booleanPs, new EtlCheckpointValue(
                Types.BOOLEAN, "t"), DatabaseType.POSTGRESQL);
        verify(booleanPs).setBoolean(1, true);

        PreparedStatement timePs = mock(PreparedStatement.class);
        JdbcEtlSource.bindResumeKey(timePs, new EtlCheckpointValue(
                Types.TIME_WITH_TIMEZONE, "10:00:00+08"), DatabaseType.POSTGRESQL);
        verify(timePs).setObject(1, java.time.OffsetTime.parse("10:00:00+08:00"));
    }

    @Test
    void aWallClockResumeKeyBindsWithoutTheGapShift() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        LocalDateTime wall = LocalDateTime.of(1948, 5, 1, 0, 0);

        JdbcEtlSource.bindResumeKey(ps, new EtlCheckpointValue(
                Types.TIMESTAMP, "1948-05-01 00:00:00"), DatabaseType.ORACLE);

        verify(ps).setTimestamp(eq(1), eq(Timestamp.from(wall.toInstant(ZoneOffset.UTC))),
                argThat(calendar -> calendar != null
                        && "UTC".equals(calendar.getTimeZone().getID())));
        verify(ps, never()).setObject(eq(1), any());
    }

    @Test
    void aWallClockResumeKeyKeepsItsFractionalSeconds() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        LocalDateTime wall = LocalDateTime.of(1947, 4, 15, 0, 0, 0, 123_456_000);

        JdbcEtlSource.bindResumeKey(ps, new EtlCheckpointValue(
                Types.TIMESTAMP, "1947-04-15 00:00:00.123456"), DatabaseType.ORACLE);

        verify(ps).setTimestamp(eq(1), eq(Timestamp.from(wall.toInstant(ZoneOffset.UTC))),
                any(java.util.Calendar.class));
    }

    @Test
    void anOrdinaryWallClockResumeKeyAlsoAvoidsTheShift() throws Exception {
        // Same binding for every wall-clock literal; only the parser differs from before.
        PreparedStatement ps = mock(PreparedStatement.class);
        LocalDateTime wall = LocalDateTime.of(2026, 11, 5, 10, 0);

        JdbcEtlSource.bindResumeKey(ps, new EtlCheckpointValue(
                Types.TIMESTAMP, "2026-11-05 10:00:00"), DatabaseType.ORACLE);

        verify(ps).setTimestamp(eq(1), eq(Timestamp.from(wall.toInstant(ZoneOffset.UTC))),
                any(java.util.Calendar.class));
    }

    @Test
    void aPostgresResumeKeyBindsWithoutTheGapShift() throws Exception {
        // PgJDBC converts a LocalDateTime through Timestamp.valueOf, so the resume key
        // needs the same fixed-offset calendar the Oracle source gets.
        PreparedStatement ps = mock(PreparedStatement.class);
        LocalDateTime wall = LocalDateTime.of(1948, 5, 1, 0, 0);

        JdbcEtlSource.bindResumeKey(ps, new EtlCheckpointValue(
                Types.TIMESTAMP, "1948-05-01 00:00:00"), DatabaseType.POSTGRESQL);

        verify(ps).setTimestamp(eq(1), eq(Timestamp.from(wall.toInstant(ZoneOffset.UTC))),
                argThat(calendar -> calendar != null
                        && "UTC".equals(calendar.getTimeZone().getID())));
    }

    @Test
    void aMySqlSourceStillBindsTheWallClockThroughSetObject() throws Exception {
        // Connector/J sends the LocalDateTime as the wall clock; no calendar is needed.
        PreparedStatement ps = mock(PreparedStatement.class);

        JdbcEtlSource.bindResumeKey(ps, new EtlCheckpointValue(
                Types.TIMESTAMP, "1948-05-01 00:00:00"), DatabaseType.MYSQL);

        verify(ps).setObject(1, LocalDateTime.of(1948, 5, 1, 0, 0));
    }

    /**
     * A zone-aware resume key cannot be bound as text on PostgreSQL: bound as
     * {@code varchar}, the continuation fails outright with "operator does not exist:
     * timestamp with time zone &gt; character varying" (docker 实测, pgjdbc 42.7). The
     * checkpoint text the driver rendered ("2026-11-18 10:00:00+08") carries the instant;
     * bind that.
     */
    @Test
    void aPostgresZoneAwareResumeKeyBindsTheInstantItCarries() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);

        JdbcEtlSource.bindResumeKey(ps, new EtlCheckpointValue(
                Types.TIMESTAMP_WITH_TIMEZONE, "2026-11-18 10:00:00+08"),
                DatabaseType.POSTGRESQL);

        verify(ps).setTimestamp(1, Timestamp.from(
                java.time.OffsetDateTime.parse("2026-11-18T10:00:00+08:00").toInstant()));
        verify(ps, never()).setString(eq(1), any());
    }

    @Test
    void aSqlRenderedFractionalZoneAwareKeyAlsoBinds() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);

        JdbcEtlSource.bindResumeKey(ps, new EtlCheckpointValue(
                Types.TIMESTAMP_WITH_TIMEZONE, "2026-11-18 10:00:00.123456+08:00"),
                DatabaseType.POSTGRESQL);

        verify(ps).setTimestamp(1, Timestamp.from(
                java.time.OffsetDateTime.parse("2026-11-18T10:00:00.123456+08:00").toInstant()));
    }

    /**
     * Oracle renders TIMESTAMP WITH TIME ZONE through the session's NLS format, and its
     * implicit VARCHAR2 conversion parses that same text back — so the driver text stays
     * the correct bind there, exactly as before this rule existed.
     */
    @Test
    void aNonPostgresZoneAwareResumeKeyKeepsItsDriverText() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        String driverText = "18-11月-26 10.00.00.000000 上午 +08:00";

        JdbcEtlSource.bindResumeKey(ps, new EtlCheckpointValue(
                Types.TIMESTAMP_WITH_TIMEZONE, driverText), DatabaseType.ORACLE);

        verify(ps).setString(1, driverText);
        verify(ps, never()).setTimestamp(eq(1), any(Timestamp.class));
    }

    @Test
    void anUnparseableZoneAwareKeyStillBindsAsText() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);

        JdbcEtlSource.bindResumeKey(ps, new EtlCheckpointValue(
                Types.TIMESTAMP_WITH_TIMEZONE, "14-NOV-26 10.00.00 AM +08:00"),
                DatabaseType.POSTGRESQL);

        verify(ps).setString(1, "14-NOV-26 10.00.00 AM +08:00");
    }

    @Test
    void aFractionalTimeResumeKeyKeepsAndBindsItsFraction() throws Exception {
        String driverText = "10:00:00.123456";
        assertThat(JdbcEtlSource.resumeKeyText(Types.TIME,
                java.time.LocalTime.of(10, 0, 0, 123_456_000), driverText))
                .isEqualTo(driverText);
        assertThat(JdbcEtlSource.parsesBack(Types.TIME, driverText)).isTrue();
        PreparedStatement ps = mock(PreparedStatement.class);
        JdbcEtlSource.bindResumeKey(ps, new EtlCheckpointValue(Types.TIME, driverText),
                DatabaseType.MYSQL);
        verify(ps).setObject(1, java.time.LocalTime.of(10, 0, 0, 123_456_000));
    }

    @Test
    void aNonTemporalResumeKeyIsUnaffected() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);

        JdbcEtlSource.bindResumeKey(ps, new EtlCheckpointValue(Types.BIGINT, "42"),
                DatabaseType.ORACLE);

        verify(ps).setLong(1, 42L);
    }

    /**
     * Oracle renders DATE/TIMESTAMP through the session's NLS formats, not as ISO text, and
     * {@link JdbcEtlSource#bindResumeKey} can only read an ISO wall clock back. Storing the
     * NLS text made every resume of an interrupted Oracle extraction fail as "stored resume
     * value ... cannot be read back".
     */
    @Test
    void anOracleNlsTimestampTextIsRewrittenAsAWallClock() {
        String driverText = "14-NOV-26 10.00.00.123456 AM";

        String stored = JdbcEtlSource.resumeKeyText(Types.TIMESTAMP,
                LocalDateTime.of(2026, 11, 14, 10, 0, 0, 123_456_000), driverText);

        assertThat(stored).isEqualTo("2026-11-14 10:00:00.123456");
    }

    @Test
    void aDateOnlyNlsTextKeepsTheTypedTimeOfDay() {
        // Oracle's default NLS_DATE_FORMAT carries no time of day at all; the wall clock
        // must come from the value, not from the truncated driver text.
        String stored = JdbcEtlSource.resumeKeyText(Types.TIMESTAMP,
                LocalDateTime.of(2026, 11, 14, 10, 30), "14-NOV-26");

        assertThat(stored).isEqualTo("2026-11-14 10:30:00");
    }

    @Test
    void anOracleNlsDateKeyIsRewrittenAsAnIsoDate() {
        String stored = JdbcEtlSource.resumeKeyText(Types.DATE,
                LocalDate.of(2026, 11, 14), "14-NOV-26");

        assertThat(stored).isEqualTo("2026-11-14");
    }

    @Test
    void aDriverTextThatAlreadyParsesIsStoredVerbatim() {
        // MySQL renders TIMESTAMP in the session zone; that text must survive untouched or
        // a server zone that differs from the JVM zone would shift the resume boundary.
        String driverText = "2026-11-14 10:00:00";

        String stored = JdbcEtlSource.resumeKeyText(Types.TIMESTAMP,
                Timestamp.valueOf(driverText), driverText);

        assertThat(stored).isSameAs(driverText);
    }

    @Test
    void aNonTemporalKeyKeepsItsText() {
        assertThat(JdbcEtlSource.resumeKeyText(Types.BIGINT, 42L, "42")).isEqualTo("42");
    }

    @Test
    void anUnparseableTextWithoutATypedTemporalValueIsKept() {
        // Nothing usable to rewrite from: keep the driver text rather than inventing one.
        assertThat(JdbcEtlSource.resumeKeyText(Types.TIMESTAMP, "14-NOV-26", "14-NOV-26"))
                .isEqualTo("14-NOV-26");
    }

    @Test
    void theRewrittenTextBindsBackThroughTheResumeKey() throws Exception {
        LocalDateTime wall = LocalDateTime.of(2026, 11, 14, 10, 0);
        String stored = JdbcEtlSource.resumeKeyText(Types.TIMESTAMP, wall,
                "14-NOV-26 10.00.00.000000 AM");
        PreparedStatement ps = mock(PreparedStatement.class);

        JdbcEtlSource.bindResumeKey(ps, new EtlCheckpointValue(Types.TIMESTAMP, stored),
                DatabaseType.ORACLE);

        verify(ps).setTimestamp(eq(1), eq(Timestamp.from(wall.toInstant(ZoneOffset.UTC))),
                any(java.util.Calendar.class));
    }

    @Test
    void aClickHouseResumeKeyIsBoundAsATimestampObject() throws Exception {
        // clickhouse-jdbc 0.11 applies the JVM zone to LocalDateTime; the continuation
        // boundary moved by the offset and the window matched the wrong rows.
        PreparedStatement ps = mock(PreparedStatement.class);

        JdbcEtlSource.bindResumeKey(ps, new EtlCheckpointValue(
                Types.TIMESTAMP, "2026-01-01 00:41:39"), DatabaseType.CLICKHOUSE);

        verify(ps).setObject(1, Timestamp.valueOf("2026-01-01 00:41:39"));
        verify(ps, never()).setTimestamp(anyInt(), any(), any());
    }
}
