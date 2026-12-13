package com.qqmu.jync.dto;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.MutablePropertyValues;
import org.springframework.web.bind.WebDataBinder;

/**
 * The bulk-merge switch is tri-state: the empty option means "follow the deployment
 * default", so the form binder must turn an empty submitted value into null rather than
 * false (which would silently override a globally enabled default).
 */
class SyncConfigFormBindingTest {

    @Test
    void anEmptyChoiceBindsToNull() {
        SyncConfigForm form = bind("");

        assertThat(form.getBulkMergeBaseline()).isNull();
    }

    @Test
    void explicitChoicesBindToBooleans() {
        assertThat(bind("true").getBulkMergeBaseline()).isTrue();
        assertThat(bind("false").getBulkMergeBaseline()).isFalse();
    }

    private static SyncConfigForm bind(String value) {
        SyncConfigForm form = new SyncConfigForm();
        WebDataBinder binder = new WebDataBinder(form);
        MutablePropertyValues values = new MutablePropertyValues();
        values.add("bulkMergeBaseline", value);
        binder.bind(values);
        return form;
    }
}
