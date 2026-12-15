package com.qqmu.jync.service.ai.support;

/** Marker for support tools that never mutate state and may be offered in read-only chat. */
public interface ReadOnlyTool extends SupportTool {

    @Override
    default boolean readOnly() {
        return true;
    }
}
