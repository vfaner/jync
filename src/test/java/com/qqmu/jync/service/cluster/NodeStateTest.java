package com.qqmu.jync.service.cluster;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class NodeStateTest {

    @Test
    void aNodeStartsActive() {
        NodeState state = new NodeState();

        assertThat(state.state()).isEqualTo(NodeState.State.ACTIVE);
        assertThat(state.draining()).isFalse();
    }

    @Test
    void drainIsVisibleToTheLeaseGuards() {
        NodeState state = new NodeState();
        state.drain();

        assertThat(state.state()).isEqualTo(NodeState.State.DRAINING);
        assertThat(state.draining()).isTrue();
    }

    @Test
    void stopIsTerminal() {
        NodeState state = new NodeState();
        state.stop();
        state.drain();

        assertThat(state.state()).isEqualTo(NodeState.State.STOPPED);
        assertThat(state.draining()).isTrue();
    }
}
