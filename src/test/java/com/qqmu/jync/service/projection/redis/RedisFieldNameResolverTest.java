package com.qqmu.jync.service.projection.redis;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.RedisProjectionConfig;

class RedisFieldNameResolverTest {

    @Test
    void snakeToCamelHandlesDatabaseAndAlreadyCamelCaseNames() {
        assertThat(RedisFieldNameResolver.snakeToCamel("USER_NAME")).isEqualTo("userName");
        assertThat(RedisFieldNameResolver.snakeToCamel("user_name"))
                .isEqualTo("userName");
        assertThat(RedisFieldNameResolver.snakeToCamel("ORDER_ITEM_ID"))
                .isEqualTo("orderItemId");
        assertThat(RedisFieldNameResolver.snakeToCamel("ID")).isEqualTo("id");
        assertThat(RedisFieldNameResolver.snakeToCamel("userName")).isEqualTo("userName");
        assertThat(RedisFieldNameResolver.snakeToCamel("_LEADING__NAME_"))
                .isEqualTo("leadingName");
        assertThat(RedisFieldNameResolver.snakeToCamel("CODE2")).isEqualTo("code2");
        assertThat(RedisFieldNameResolver.snakeToCamel(null)).isNull();
    }

    @Test
    void explicitMappingWinsOverTheNamingStrategyAndIsCaseInsensitive() {
        RedisProjectionConfig projection = RedisProjectionConfig.defaultFor(1L);
        projection.setFieldNamingStrategy(RedisFieldNamingStrategy.SNAKE_TO_CAMEL);
        Map<String, String> orders = new LinkedHashMap<>();
        orders.put("status_code", "state");
        projection.setFieldMappings(Map.of("ORDERS", orders));

        RedisFieldNameResolver resolver =
                RedisFieldNameResolver.forTable(projection, "orders");

        assertThat(resolver.fieldName("STATUS_CODE")).isEqualTo("state");
        assertThat(resolver.fieldName("user_name")).isEqualTo("userName");
        assertThat(resolver.fieldName("alreadyCamel")).isEqualTo("alreadyCamel");
    }

    @Test
    void aTableWithoutMappingsStillUsesTheNamingStrategy() {
        RedisProjectionConfig projection = RedisProjectionConfig.defaultFor(1L);
        projection.setFieldNamingStrategy(RedisFieldNamingStrategy.SNAKE_TO_CAMEL);

        RedisFieldNameResolver resolver =
                RedisFieldNameResolver.forTable(projection, "customers");

        assertThat(resolver.fieldName("dept_id")).isEqualTo("deptId");
    }

    @Test
    void targetNamesMustBeJavaIdentifiers() {
        assertThat(RedisFieldNameResolver.isValidTargetName("userName")).isTrue();
        assertThat(RedisFieldNameResolver.isValidTargetName("_id")).isTrue();
        assertThat(RedisFieldNameResolver.isValidTargetName("user-name")).isFalse();
        assertThat(RedisFieldNameResolver.isValidTargetName("1user")).isFalse();
        assertThat(RedisFieldNameResolver.isValidTargetName("user name")).isFalse();
        assertThat(RedisFieldNameResolver.isValidTargetName("")).isFalse();
        assertThat(RedisFieldNameResolver.isValidTargetName("a".repeat(129))).isFalse();
    }
}
