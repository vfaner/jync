package com.qqmu.jync.service.kafka;

/** A source-topic record does not follow the Jync event contract. */
public class KafkaSourceFormatException extends RuntimeException {

    private final String messageKey;

    public KafkaSourceFormatException(String messageKey, String detail) {
        super(detail);
        this.messageKey = messageKey;
    }

    public String messageKey() {
        return messageKey;
    }
}
