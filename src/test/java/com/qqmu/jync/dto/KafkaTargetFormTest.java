package com.qqmu.jync.dto;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.MqType;

class KafkaTargetFormTest {

    @Test
    void roundTripsRocketMqFields() {
        KafkaTarget target = new KafkaTarget();
        target.setName("rocket");
        target.setMqType(MqType.ROCKETMQ);
        target.setBootstrapServers("namesrv:9876");
        target.setProducerGroup("jync-pg");
        target.setAccessKey("ak");
        target.setNamespace("ns");
        target.setTags("orders");

        KafkaTargetForm form = KafkaTargetForm.from(target);
        KafkaTarget copy = form.toEntity();

        assertThat(form.getMqType()).isEqualTo(MqType.ROCKETMQ);
        assertThat(form.getProducerGroup()).isEqualTo("jync-pg");
        assertThat(form.getAccessKey()).isEqualTo("ak");
        assertThat(form.getNamespace()).isEqualTo("ns");
        assertThat(form.getTags()).isEqualTo("orders");
        assertThat(copy.getMqTypeOrDefault()).isEqualTo(MqType.ROCKETMQ);
        assertThat(copy.getSecretKeyEnc()).isNull();
    }
}
