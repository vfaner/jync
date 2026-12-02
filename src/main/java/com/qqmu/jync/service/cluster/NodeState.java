package com.qqmu.jync.service.cluster;

import java.util.concurrent.atomic.AtomicReference;

import org.springframework.stereotype.Component;

/**
 * This node's lifecycle state, shared by the lease guards and the health endpoint.
 *
 * <p>{@link State#DRAINING} is entered before a node leaves the cluster: new leases are refused
 * so no cycle starts, while cycles already running finish and release their own leases. The
 * state is process-local — each node drains itself.
 */
@Component
public class NodeState {

    public enum State {
        ACTIVE, DRAINING, STOPPED
    }

    private final AtomicReference<State> state = new AtomicReference<>(State.ACTIVE);

    public State state() {
        return state.get();
    }

    /** True when the node must not accept new work (draining or already stopped). */
    public boolean draining() {
        return state.get() != State.ACTIVE;
    }

    public void drain() {
        // STOPPED is terminal; draining a stopped node must not move it backwards.
        state.compareAndSet(State.ACTIVE, State.DRAINING);
    }

    public void stop() {
        state.set(State.STOPPED);
    }

    /** A fresh ACTIVE state for hand-built services and tests. */
    public static NodeState active() {
        return new NodeState();
    }
}
