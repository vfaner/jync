package com.qqmu.jync.repository;

import java.time.Instant;

/** The task fields the AI failure view needs; avoids loading extraction SQL for each row. */
public record EtlTaskFailureOwner(Long id, String name, Long batchId, Instant lastRunTime,
                                  String lastRunResult) {
}
