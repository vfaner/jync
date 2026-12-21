package com.qqmu.jync.service.etl;

/**
 * One column of an existing target table, read from {@code ResultSetMetaData}.
 *
 * <p>The precheck compares it with the extraction result type, and the runner uses it for
 * narrow, lossless value conversions and for locating a failed target write.
 */
record EtlTargetColumn(String label, int jdbcType, String typeName, int precision, int scale) {
}
