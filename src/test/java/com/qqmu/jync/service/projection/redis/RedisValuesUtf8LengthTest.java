package com.qqmu.jync.service.projection.redis;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

/** The allocation-free counter must agree with the JDK encoder it replaces. */
class RedisValuesUtf8LengthTest {

    @Test
    void matchesTheUtf8Encoder() {
        for (String text : new String[]{"", "ascii", "中文", "aé€",
                "emoji 😀", "mixed 中😀a"}) {
            assertThat(RedisValues.utf8Length(text))
                    .as("utf8 length of '%s'", text)
                    .isEqualTo(text.getBytes(StandardCharsets.UTF_8).length);
        }
    }

    @Test
    void anUnpairedSurrogateCountsAsTheReplacementByte() {
        String text = "a\ud83d" + "b";
        assertThat(RedisValues.utf8Length(text))
                .isEqualTo(text.getBytes(StandardCharsets.UTF_8).length);
    }
}
