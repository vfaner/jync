package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class FullLoadPathStatsTest {

    @BeforeEach
    @AfterEach
    void clear() {
        FullLoadPathStats.clear();
    }

    @Test
    void recordsLatestPathAndReasonPerProjectTable() {
        FullLoadPathStats.record(1L, "orders", FullLoadPathStats.Path.COPY_PASSTHROUGH,
                FullLoadPathStats.Reason.CROSS_INSTANCE);
        FullLoadPathStats.record(2L, "orders", FullLoadPathStats.Path.JDBC_COPY,
                FullLoadPathStats.Reason.NO_PRIMARY_KEY);

        FullLoadPathStats.Decision first = FullLoadPathStats.snapshot(1L).get("ORDERS");
        assertThat(first.path()).isEqualTo(FullLoadPathStats.Path.COPY_PASSTHROUGH);
        assertThat(first.reason()).isEqualTo(FullLoadPathStats.Reason.CROSS_INSTANCE);
        assertThat(FullLoadPathStats.pathCounts())
                .containsEntry(FullLoadPathStats.Path.COPY_PASSTHROUGH.code(), 1L)
                .containsEntry(FullLoadPathStats.Path.JDBC_COPY.code(), 1L);
        assertThat(FullLoadPathStats.reasonCounts())
                .containsEntry(FullLoadPathStats.Reason.CROSS_INSTANCE.code(), 1L)
                .containsEntry(FullLoadPathStats.Reason.NO_PRIMARY_KEY.code(), 1L);

        FullLoadPathStats.record(1L, "orders", FullLoadPathStats.Path.SAME_INSTANCE_SERVER, null);
        FullLoadPathStats.Decision updated = FullLoadPathStats.snapshot(1L).get("ORDERS");
        assertThat(updated.path()).isEqualTo(FullLoadPathStats.Path.SAME_INSTANCE_SERVER);
        assertThat(updated.reason()).isNull();
        assertThat(FullLoadPathStats.pathCounts())
                .containsEntry(FullLoadPathStats.Path.SAME_INSTANCE_SERVER.code(), 1L)
                .containsEntry(FullLoadPathStats.Path.JDBC_COPY.code(), 1L)
                .doesNotContainKey(FullLoadPathStats.Path.COPY_PASSTHROUGH.code());
        assertThat(FullLoadPathStats.reasonCounts())
                .containsEntry(FullLoadPathStats.Reason.NO_PRIMARY_KEY.code(), 1L)
                .doesNotContainKey(FullLoadPathStats.Reason.CROSS_INSTANCE.code());
    }

    @Test
    void everyFallbackReasonHasChineseAndEnglishMessages() {
        org.springframework.context.support.ResourceBundleMessageSource bundle =
                new org.springframework.context.support.ResourceBundleMessageSource();
        bundle.setBasename("i18n/messages");
        bundle.setDefaultEncoding("UTF-8");
        bundle.setFallbackToSystemLocale(false);
        for (FullLoadPathStats.Reason reason : FullLoadPathStats.Reason.values()) {
            String key = reason.messageKey();
            assertThat(key).isEqualTo("fullload.path.reason." + reason.name());
            String zh = bundle.getMessage(key, null, java.util.Locale.SIMPLIFIED_CHINESE);
            String en = bundle.getMessage(key, null, java.util.Locale.ENGLISH);
            assertThat(zh).as("Chinese translation for %s", reason)
                    .isNotBlank().isNotEqualTo(key).doesNotContain("fullload.path.reason.");
            assertThat(en).as("English translation for %s", reason)
                    .isNotBlank().isNotEqualTo(key).doesNotContain("fullload.path.reason.");
        }
    }

    @Test
    void repeatedPagesDoNotInflateCountsAndEvictionRemovesProject() {
        for (int i = 0; i < 10; i++) {
            FullLoadPathStats.record(7L, "docs", FullLoadPathStats.Path.SAME_INSTANCE_SERVER, null);
        }
        assertThat(FullLoadPathStats.pathCounts()
                .get(FullLoadPathStats.Path.SAME_INSTANCE_SERVER.code())).isEqualTo(1L);

        FullLoadPathStats.evictProject(7L);

        assertThat(FullLoadPathStats.snapshot(7L)).isEmpty();
        assertThat(FullLoadPathStats.pathCounts()).isEmpty();
    }
}
