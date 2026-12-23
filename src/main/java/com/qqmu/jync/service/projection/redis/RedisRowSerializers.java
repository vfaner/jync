package com.qqmu.jync.service.projection.redis;

import com.qqmu.jync.dto.RedisProjectionConfig;

/** Builds the right value-layout serializer for one source table. */
final class RedisRowSerializers {

    private RedisRowSerializers() {
    }

    static RedisRowSerializer forTable(RedisProjectionConfig projection, String sourceTable) {
        RedisFieldNameResolver names = RedisFieldNameResolver.forTable(projection, sourceTable);
        return projection.getValueFormat() == RedisValueFormat.HASH
                ? new RedisRowSerializerHash(projection.getExcludedColumns(),
                        projection.getMaxValueBytes(), projection.getTtlSeconds(), names)
                : new RedisRowSerializerJson(projection.getExcludedColumns(),
                        projection.getMaxValueBytes(), projection.getTtlSeconds(), names);
    }
}
