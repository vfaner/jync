package com.qqmu.jync.service.projection.redis;

/** How source column names become Redis / JavaBean field names. */
public enum RedisFieldNamingStrategy {

    /** Keep the source column name unchanged (default, legacy behaviour). */
    NONE,

    /**
     * Convert snake_case or UPPER_CASE names to lower camel case JavaBean property names:
     * {@code USER_NAME -> userName}, {@code order_item_id -> orderItemId}. A name that
     * already contains no underscore is kept unless it is entirely upper-case, in which case
     * it is lower-cased ({@code ID -> id}).
     */
    SNAKE_TO_CAMEL;

    public boolean isNoOp() {
        return this == NONE;
    }
}
