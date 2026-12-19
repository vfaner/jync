package com.qqmu.jync.dto;

import com.qqmu.jync.model.KafkaKeyMode;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.MqType;

import lombok.Getter;
import lombok.Setter;

/** Editable fields of a Kafka target; the password is submitted separately and never echoed. */
@Getter
@Setter
public class KafkaTargetForm {

    private Long id;
    private String name;
    private MqType mqType = MqType.KAFKA;
    private String producerGroup;
    private String accessKey;
    /** Raw value from the form only; the entity stores the encrypted form. */
    private String secretKey;
    private String namespace;
    private String tags;
    private String bootstrapServers;
    private String topicTemplate = "jync-changes";
    private String clientId;
    private String securityProtocol = "PLAINTEXT";
    private String saslMechanism;
    private String saslUsername;
    private boolean skipFullLoad;
    private boolean tombstoneDeletes;
    /** Add the complete pre-update row as {@code before} on MQ UPDATE events. */
    private boolean includeBefore;
    /** Max UTF-8 bytes of the before JSON object; 0 disables this before-only cap. */
    private Integer beforeMaxBytes = 262_144;
    private KafkaKeyMode keyMode = KafkaKeyMode.TABLE_AND_PK;
    private String compressionType = "lz4";
    private Integer lingerMs = 5;
    private Integer maxRequestBytes = 1_048_576;
    private String sslStoreType = "JKS";
    private String sslTruststoreLocation;
    /** Raw value from the form only; the entity stores the encrypted form. */
    private String sslTruststorePassword;
    private String sslKeystoreLocation;
    private String sslKeystorePassword;
    private String sslKeyPassword;
    private String description;

    public static KafkaTargetForm from(KafkaTarget target) {
        KafkaTargetForm form = new KafkaTargetForm();
        form.setId(target.getId());
        form.setName(target.getName());
        form.setMqType(target.getMqTypeOrDefault());
        form.setProducerGroup(target.getProducerGroup());
        form.setAccessKey(target.getAccessKey());
        form.setNamespace(target.getNamespace());
        form.setTags(target.getTags());
        form.setBootstrapServers(target.getBootstrapServers());
        form.setTopicTemplate(target.getTopicTemplate());
        form.setClientId(target.getClientId());
        form.setSecurityProtocol(target.getSecurityProtocol());
        form.setSaslMechanism(target.getSaslMechanism());
        form.setSaslUsername(target.getSaslUsername());
        form.setSkipFullLoad(target.isSkipFullLoad());
        form.setTombstoneDeletes(target.isTombstoneDeletes());
        form.setIncludeBefore(target.isIncludeBefore());
        form.setBeforeMaxBytes(target.effectiveBeforeMaxBytes());
        form.setKeyMode(target.getKeyMode() == null
                ? KafkaKeyMode.TABLE_AND_PK : target.getKeyMode());
        form.setSslStoreType(target.getSslStoreType() == null
                || target.getSslStoreType().isBlank() ? "JKS" : target.getSslStoreType());
        form.setSslTruststoreLocation(target.getSslTruststoreLocation());
        form.setSslKeystoreLocation(target.getSslKeystoreLocation());
        form.setCompressionType(target.getCompressionType() == null
                ? "lz4" : target.getCompressionType());
        form.setLingerMs(target.getLingerMs() == null ? 5 : target.getLingerMs());
        form.setMaxRequestBytes(target.getMaxRequestBytes() == null
                ? 1_048_576 : target.getMaxRequestBytes());
        form.setDescription(target.getDescription());
        return form;
    }

    public KafkaTarget toEntity() {
        KafkaTarget target = new KafkaTarget();
        target.setId(id);
        target.setName(name);
        target.setMqType(mqType == null ? MqType.KAFKA : mqType);
        target.setProducerGroup(producerGroup);
        target.setAccessKey(accessKey);
        target.setNamespace(namespace);
        target.setTags(tags);
        target.setBootstrapServers(bootstrapServers);
        target.setTopicTemplate(topicTemplate);
        target.setClientId(clientId);
        target.setSecurityProtocol(securityProtocol);
        target.setSaslMechanism(saslMechanism);
        target.setSaslUsername(saslUsername);
        target.setSkipFullLoad(skipFullLoad);
        target.setTombstoneDeletes(tombstoneDeletes);
        target.setIncludeBefore(includeBefore);
        target.setBeforeMaxBytes(beforeMaxBytes == null ? 262_144 : beforeMaxBytes);
        target.setKeyMode(keyMode == null ? KafkaKeyMode.TABLE_AND_PK : keyMode);
        target.setSslStoreType(sslStoreType);
        target.setSslTruststoreLocation(sslTruststoreLocation);
        target.setSslKeystoreLocation(sslKeystoreLocation);
        target.setCompressionType(compressionType);
        target.setLingerMs(lingerMs);
        target.setMaxRequestBytes(maxRequestBytes);
        target.setDescription(description);
        return target;
    }
}
