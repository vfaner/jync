package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class KafkaTopicsTest {

    @Test
    void placeholdersAreResolvedAndSourceNamesAreSanitized() {
        assertThat(KafkaTopics.resolve("jync-{table}", 7L, "shop", "Order.Items"))
                .isEqualTo("jync-order.items");
        assertThat(KafkaTopics.resolve("jync-{schema}-{projectId}-{table}", 7L, "Shop DB",
                "orders"))
                .isEqualTo("jync-shop_db-7-orders");
    }

    @Test
    void aTemplateWithoutPlaceholdersKeepsOneTopic() {
        assertThat(KafkaTopics.resolve("jync-changes", 1L, "db", "orders"))
                .isEqualTo("jync-changes");
    }

    @Test
    void sampleUsesTheLongestProjectIdAndIdentifiers() {
        // 235 + 19 digits overflows the 249-character ceiling only for a large project id.
        // Validating with 0 would accept this template and fail on the first event.
        String template = "x".repeat(235) + "{projectId}";
        assertThatThrownBy(() -> KafkaTopics.sample(template))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.kafka.topic.tooLong");
        assertThat(KafkaTopics.sample("jync-{table}")).isEqualTo(
                "jync-" + "t".repeat(128));
    }

    @Test
    void illegalTopicCharactersAndLengthAreRejected() {
        assertThatThrownBy(() -> KafkaTopics.check("bad topic"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.kafka.topic.invalid");
        assertThatThrownBy(() -> KafkaTopics.check("x".repeat(KafkaTopics.MAX_LENGTH + 1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.kafka.topic.tooLong");
    }
}
