package com.qqmu.jync.service.ai.support;

import java.util.Map;
import java.util.Set;

import tools.jackson.databind.JsonNode;

/** One read-only capability the support assistant may invoke. */
public interface SupportTool {

    /**
     * Tools that only ADMIN may even see: their schema is filtered out of the model's tool
     * list for other roles (the execute-time check stays as the authoritative gate). A
     * viewer otherwise pays the description's prompt tokens and can burn a turn on a call
     * that can only answer "access denied".
     */
    default boolean adminOnly() {
        return false;
    }

    /**
     * True only for tools explicitly declared read-only. Chat-bot bridges use this capability
     * instead of guessing from names, so a future mutating tool is denied by default.
     */
    default boolean readOnly() {
        return false;
    }

    String name();

    /** English description shown to the model; not a user-facing string. */
    String description();

    /** JSON Schema object for the arguments. */
    Map<String, Object> parameters();

    /** Rejects unknown keys so a hallucinated field fails loudly. */
    Set<String> allowedKeys();

    /** Returns a JSON-serializable result; throwing is converted to an error object. */
    Object execute(JsonNode args, ToolContext ctx);
}
