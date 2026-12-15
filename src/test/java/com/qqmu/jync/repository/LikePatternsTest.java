package com.qqmu.jync.repository;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class LikePatternsTest {

    @Test
    void nullBuildsMatchAllAndValuesAreLowerCasedAndWrapped() {
        assertThat(LikePatterns.contains(null)).isEqualTo("%");
        assertThat(LikePatterns.contains("")).isEqualTo("%");
        assertThat(LikePatterns.contains("Order")).isEqualTo("%order%");
    }
}
