package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class RocketMqTopicsTest {

    @Test
    void placeholderValuesAreSanitizedToTheRocketMqAlphabet() {
        assertThat(RocketMqTopics.resolve("jync-{table}", 7L, "app", "order.items"))
                .isEqualTo("jync-order_items");
        assertThat(RocketMqTopics.resolve("{schema}-{table}", 7L, "App", "Orders"))
                .isEqualTo("app-orders");
    }

    @Test
    void percentAndPipeStayLegal() {
        assertThat(RocketMqTopics.validate("jync%changes|v1"))
                .isEqualTo("jync%changes|v1");
    }

    @Test
    void dotsAndOtherCharactersAreRejectedInALiteralTopic() {
        assertThatThrownBy(() -> RocketMqTopics.validate("jync.changes"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.mq.rocketmq.topic.invalid");
    }

    @Test
    void topicLengthIsCappedAt127() {
        assertThat(RocketMqTopics.resolve("t".repeat(127), 0L, null, null))
                .hasSize(127);
        assertThatThrownBy(() -> RocketMqTopics.resolve("t".repeat(128), 0L, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.mq.rocketmq.topic.tooLong");
    }

    @Test
    void aPerTableTemplateIsAccepted() {
        assertThat(RocketMqTopics.sample("jync-{table}")).isEqualTo("jync-orders");
        assertThat(RocketMqTopics.sample("{schema}-{table}")).isEqualTo("schema-orders");
    }

    @Test
    void sourceTagsAcceptStarAndPipeSeparatedTagsWithNormalization() {
        assertThat(RocketMqTopics.validateTags(null)).isNull();
        assertThat(RocketMqTopics.validateTags(" * ")).isEqualTo("*");
        assertThat(RocketMqTopics.validateTags(" tagA || tag_B-1 ")).isEqualTo("tagA||tag_B-1");
    }

    @Test
    void invalidSourceTagsAreRejected() {
        assertThatThrownBy(() -> RocketMqTopics.validateTags("tagA||"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.project.mqSource.tags.invalid");
        assertThatThrownBy(() -> RocketMqTopics.validateTags("bad tag"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.project.mqSource.tags.invalid");
    }

    @Test
    void aLiteralTemplateThatIsTooLongIsRejected() {
        assertThatThrownBy(() -> RocketMqTopics.sample("t".repeat(128)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.mq.rocketmq.topic.tooLong");
    }
}
