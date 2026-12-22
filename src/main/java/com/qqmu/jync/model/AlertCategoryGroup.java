package com.qqmu.jync.model;

/**
 * The section an {@link AlertCategory} is shown under on the alert settings page.
 *
 * <p>Grouping is presentation only: evaluation, storage and notification still work on the
 * flat category enum, so an older stored CSV remains valid.
 */
public enum AlertCategoryGroup {

    SYNC("alert.group.sync"),
    CDC("alert.group.cdc"),
    ETL("alert.group.etl"),
    MIGRATION("alert.group.migration"),
    INFRA("alert.group.infra");

    private final String messageKey;

    AlertCategoryGroup(String messageKey) {
        this.messageKey = messageKey;
    }

    public String messageKey() {
        return messageKey;
    }
}
