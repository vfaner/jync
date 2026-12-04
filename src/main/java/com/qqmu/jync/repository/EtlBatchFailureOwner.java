package com.qqmu.jync.repository;

import java.time.Instant;

/** The batch fields the AI failure view needs; the batch entity also carries LOB text. */
public record EtlBatchFailureOwner(Long id, String name, Instant lastRunTime,
                                   String lastRunResult) {
}
