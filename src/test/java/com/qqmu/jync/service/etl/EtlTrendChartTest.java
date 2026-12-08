package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

class EtlTrendChartTest {

    @Test
    void valuesBecomeAChronologicalPolyline() {
        assertThat(EtlTrendChart.points(List.of(10L, 20L)))
                .isEqualTo("0,60 600,0");
        assertThat(EtlTrendChart.max(List.of(10L, 20L))).isEqualTo(20L);
    }

    @Test
    void aMissingPointIsSkippedNotDrawnAsZero() {
        assertThat(EtlTrendChart.points(Arrays.asList(10L, null, 20L)))
                .isEqualTo("0,60 600,0");
    }

    @Test
    void theAreaClosesThePolylineAlongTheBaseline() {
        assertThat(EtlTrendChart.area(List.of(10L, 20L)))
                .isEqualTo("0,60 600,0 600,120 0,120");
        assertThat(EtlTrendChart.area(List.of())).isEmpty();
    }

    @Test
    void emptyOrAllZeroInputHasNoLine() {
        assertThat(EtlTrendChart.points(List.of())).isEmpty();
        assertThat(EtlTrendChart.points(List.of(0L, 0L))).isEmpty();
        assertThat(EtlTrendChart.max(null)).isZero();
    }

    @Test
    void aFixedScaleKeepsASmallFailureRateSmall() {
        // 3% must sit near the baseline, not be stretched to the top like its own max would.
        assertThat(EtlTrendChart.points(List.of(3L, 50L), 100))
                .isEqualTo("0,116 600,60");
        assertThat(EtlTrendChart.area(List.of(100L), 100))
                .isEqualTo("300,0 600,120 0,120");
        assertThat(EtlTrendChart.points(List.of(3L), 0)).isEmpty();
    }

    @Test
    void summaryIgnoresUnfinishedRunsAndUnknownDurations() {
        EtlTrendChart.Summary summary = EtlTrendChart.summary(
                Arrays.asList(true, false, null, true),
                Arrays.asList(1_000L, 3_000L, null, null));
        assertThat(summary.total()).isEqualTo(3);
        assertThat(summary.success()).isEqualTo(2);
        assertThat(summary.failed()).isEqualTo(1);
        assertThat(summary.successRate()).isEqualTo(67);
        assertThat(summary.averageDurationMs()).isEqualTo(2_000L);

        EtlTrendChart.Summary empty = EtlTrendChart.summary(List.of(), List.of());
        assertThat(empty.total()).isZero();
        assertThat(empty.successRate()).isZero();
        assertThat(empty.averageDurationMs()).isZero();
    }
}
