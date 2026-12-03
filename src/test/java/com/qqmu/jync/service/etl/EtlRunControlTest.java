package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class EtlRunControlTest {

    @Test
    void cancellingATaskMarksItsHandle() {
        EtlRunControl control = new EtlRunControl(0);
        EtlRunControl.Handle handle = control.registerTask(7L, 5L);

        assertThat(control.cancelTask(7L)).isTrue();
        assertThat(handle.isCancelled()).isTrue();
        assertThat(handle.cancelReason()).isEqualTo("error.etl.cancelled");
        assertThat(control.cancelTask(99L)).isFalse();
    }

    @Test
    void cancellingABatchAlsoStopsItsMemberHandles() {
        EtlRunControl control = new EtlRunControl(0);
        EtlRunControl.Handle batch = control.registerBatch(5L);
        EtlRunControl.Handle member = control.registerTask(7L, 5L);
        EtlRunControl.Handle standalone = control.registerTask(9L, null);

        assertThat(control.cancelBatch(5L)).isTrue();
        assertThat(batch.isCancelled()).isTrue();
        assertThat(member.isCancelled()).isTrue();
        assertThat(standalone.isCancelled()).isFalse();
    }
}
