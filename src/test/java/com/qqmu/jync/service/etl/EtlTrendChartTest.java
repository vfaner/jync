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
}
