package com.qqmu.jync.service.bulk;

import java.util.List;

/** Per-row result of a CSV import; errors are shown next to the import button. */
public record BulkImportResult(int created, List<RowError> errors) {

    public BulkImportResult {
        errors = List.copyOf(errors);
    }

    public record RowError(int line, String name, String message, String detail) {
    }
}
