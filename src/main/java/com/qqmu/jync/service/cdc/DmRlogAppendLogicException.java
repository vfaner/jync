package com.qqmu.jync.service.cdc;

/**
 * The DM source's {@code RLOG_APPEND_LOGIC} is not 2. With 1, UPDATE redo carries only
 * the changed columns and the primary key, so full-row CDC cannot be applied safely.
 * The browser renders a dedicated dialog with the DBA fix command.
 */
public class DmRlogAppendLogicException extends IllegalStateException {

    public static final String CODE = "DM_RLOG_APPEND_LOGIC";
    public static final String MESSAGE_KEY = "error.cdc.dm.rlogAppendLogic";

    private final String currentValue;

    public DmRlogAppendLogicException(String currentValue) {
        super(MESSAGE_KEY);
        this.currentValue = currentValue == null || currentValue.isBlank() ? "?" : currentValue;
    }

    public String currentValue() {
        return currentValue;
    }
}
