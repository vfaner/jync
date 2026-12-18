package com.qqmu.jync.service.metadata;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class SystemObjectFilterTest {

    private final GenericMetadataReader generic = new GenericMetadataReader();
    private final KeylessEngineMetadataReader keyless = new KeylessEngineMetadataReader();

    @Test
    void systemSchemasAndCatalogsAreFiltered() {
        assertThat(generic.isSystemObject("oceanbase", null, "t")).isTrue();
        assertThat(generic.isSystemObject(null, "sys_catalog", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "_SYS_BIC", "v")).isTrue();
        assertThat(generic.isSystemObject(null, "SYSIBMADM", "v")).isTrue();
        assertThat(generic.isSystemObject(null, "OJVMSYS", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "DBE_PERF", "v")).isTrue();
        assertThat(generic.isSystemObject("system", null, "t")).isFalse();
    }

    @Test
    void keylessEnginesFilterTheirBuiltInDatabases() {
        assertThat(keyless.isSystemObject("system", null, "t")).isTrue();
        assertThat(keyless.isSystemObject("_impala_builtins", null, "f")).isTrue();
        assertThat(keyless.isSystemObject("__internal_schema", null, "audit")).isTrue();
        assertThat(keyless.isSystemObject("default", null, "orders")).isFalse();
    }

    @Test
    void ordinaryBusinessNamesAreNotFiltered() {
        assertThat(generic.isSystemObject(null, "public", "sys_user")).isFalse();
        assertThat(generic.isSystemObject(null, "public", "system_config")).isFalse();
        assertThat(generic.isSystemObject("app", null, "orders")).isFalse();
    }
}
