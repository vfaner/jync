package com.qqmu.jync.service.etl;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.kafka.JyncEventHeaders;
import com.qqmu.jync.service.kafka.KafkaClients;
import com.qqmu.jync.service.kafka.KafkaEventCodec;
import com.qqmu.jync.service.kafka.KafkaTopics;
import com.qqmu.jync.service.kafka.KafkaTargetService;
import com.qqmu.jync.service.kafka.RocketMqClients;
import com.qqmu.jync.service.kafka.RocketMqKeyQueueSelector;
import com.qqmu.jync.service.kafka.RocketMqTopics;

import lombok.extern.slf4j.Slf4j;

/**
 * Publishes one ETL extraction's result rows to a Kafka business sink.
 *
 * <p>The ETL query is the source of truth; there is no target table, DDL, pre/post SQL or
 * resume checkpoint. Only UPSERT/APPEND are meaningful: both publish keyed UPSERT events, and
 * the operator supplies key columns from the query result. Target DB write modes are rejected
 * before the source is opened.
 */
@Slf4j
@Service
public class KafkaEtlRunner {

    private final EtlSourceFactory sourceFactory;
    private final KafkaTargetService kafkaTargets;
    private final KafkaClients kafkaClients;
    private final SyncProperties properties;
    @Autowired(required = false)
    private RocketMqClients rocketMqClients;
    private final KafkaEventCodec codec = new KafkaEventCodec();

    @Autowired
    public KafkaEtlRunner(EtlSourceFactory sourceFactory, KafkaTargetService kafkaTargets,
                          KafkaClients kafkaClients, SyncProperties properties) {
        this.sourceFactory = sourceFactory;
        this.kafkaTargets = kafkaTargets;
        this.kafkaClients = kafkaClients;
        this.properties = properties;
    }

    public EtlRunResult run(EtlTask task, DatabaseConfig sourceConfig, Long kafkaTargetId,
                            EtlConnectionProvider connections,
                            EtlRunner.ProgressListener progress,
                            EtlRunControl.Handle control) {
        return run(task, sourceConfig, kafkaTargetId, connections, progress, control, null);
    }

    /**
     * As the 6-arg form, with a lease check before every row so a node that lost the task
     * lease stops publishing instead of duplicating a batch with the new owner.
     */
    public EtlRunResult run(EtlTask task, DatabaseConfig sourceConfig, Long kafkaTargetId,
                            EtlConnectionProvider connections,
                            EtlRunner.ProgressListener progress,
                            EtlRunControl.Handle control,
                            java.util.function.BooleanSupplier leaseAlive) {
        long rowsRead = 0;
        long rowsWritten = 0;
        // Async send callbacks that failed mean the row never reached the broker; a failed
        // run must not report those rows as written.
        java.util.concurrent.atomic.AtomicLong sendFailures =
                new java.util.concurrent.atomic.AtomicLong();
        EtlRunResult.Side stage = EtlRunResult.Side.PROGRAM;
        KafkaTarget target = kafkaTargetId == null ? null
                : kafkaTargets.find(kafkaTargetId).orElse(null);
        try {
            if (target == null) {
                throw new EtlProgramException("error.etl.kafka.target.missing");
            }
            validate(task, target, sourceConfig.getSchemaName());
            if (target.getMqTypeOrDefault() == com.qqmu.jync.model.MqType.ROCKETMQ) {
                return runRocketMq(task, sourceConfig, target, connections, progress, control,
                        leaseAlive);
            }
            // Variables are resolved before opening the source, exactly like the JDBC runner.
            EtlTask resolved = EtlSqlVariables.resolve(task,
                    !EtlTaskValidation.isNativeMongo(sourceConfig), java.time.Clock.systemDefaultZone(),
                    null);
            List<String> keys = EtlUpsertSql.parse(resolved.getUpsertKeyColumns());
            String topic = KafkaTopics.resolve(target.getTopicTemplate(),
                    resolved.getBatchId() != null ? resolved.getBatchId() : resolved.getId(),
                    sourceConfig.getSchemaName(), resolved.getTargetTable());
            stage = EtlRunResult.Side.SOURCE;
            try (EtlSource source = sourceFactory.open(sourceConfig, connections);
                 EtlSourceCursor cursor = source.query(resolved, null)) {
                if (control != null) {
                    control.attach(cursor);
                }
                List<EtlSourceColumn> columns = cursor.columns();
                List<String> names = columns.stream().map(EtlSourceColumn::name).toList();
                List<String> resolvedKeys;
                try {
                    resolvedKeys = EtlUpsertSql.resolve(names, keys);
                } catch (IllegalArgumentException e) {
                    throw new EtlProgramException(e.getMessage());
                }
                if (resolvedKeys.isEmpty()) {
                    throw new EtlProgramException("error.etl.upsertKey.required");
                }
                CdcTableBinding binding = binding(sourceConfig, resolved, columns, resolvedKeys);
                stage = EtlRunResult.Side.TARGET;
                Producer<String, String> producer = kafkaClients.producer(target);
                // Header payloads are per-task constants; encoding them once keeps the
                // per-row path allocation-free on the Kafka extract loop.
                byte[] opHeader = KafkaEventCodec.OP_UPSERT.getBytes(StandardCharsets.UTF_8);
                byte[] tableHeader = nullSafe(resolved.getTargetTable())
                        .getBytes(StandardCharsets.UTF_8);
                byte[] schemaHeader = nullSafe(sourceConfig.getSchemaName())
                        .getBytes(StandardCharsets.UTF_8);
                byte[] taskHeader = String.valueOf(taskId(resolved))
                        .getBytes(StandardCharsets.UTF_8);
                AtomicReference<Exception> failure = new AtomicReference<>();
                boolean canceledRun = false;
                String cancelReason = null;
                Map<String, Object> row = new LinkedHashMap<>();
                try {
                while (true) {
                    // Check ownership/cancel before reading the next row too: an empty
                    // result or a cancel arriving before the first row must not be reported
                    // as a successful run, and the row we would have fetched is not needed.
                    stage = EtlRunResult.Side.TARGET;
                    if (leaseAlive != null && !leaseAlive.getAsBoolean()) {
                        throw new EtlProgramException("error.etl.leaseLost");
                    }
                    if (control != null && control.isCancelled()) {
                        canceledRun = true;
                        cancelReason = control.cancelReason();
                        break;
                    }
                    stage = EtlRunResult.Side.SOURCE;
                    if (!cursor.next()) {
                        break;
                    }
                    stage = EtlRunResult.Side.TARGET;
                    rowsRead++;
                    row.clear();
                    for (int i = 0; i < columns.size(); i++) {
                        row.put(columns.get(i).name(), cursor.getObject(i + 1));
                    }
                    KafkaEventCodec.Encoded encoded = codec.encodeUpsert(binding, row,
                            target.getKeyMode(), taskId(resolved), null);
                    if (encoded == null || encoded.key() == null) {
                        // A row without a complete key cannot be published at all. A longer
                        // composite key is fine: the broker's max.request.size is the real
                        // bound, and CDC's Kafka sink has no extra key-length cap either.
                        throw new EtlProgramException("error.etl.kafka.keyInvalid");
                    }
                    String key = encoded.key();
                    String value = encoded.value();
                    if (value == null) {
                        throw new EtlProgramException("error.etl.kafka.encode.failed");
                    }
                    ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
                    record.headers().add(JyncEventHeaders.OP, opHeader);
                    record.headers().add(JyncEventHeaders.TABLE, tableHeader);
                    record.headers().add(JyncEventHeaders.SCHEMA, schemaHeader);
                    record.headers().add(JyncEventHeaders.ETL_TASK, taskHeader);
                    producer.send(record, (metadata, exception) -> {
                        if (exception != null) {
                            sendFailures.incrementAndGet();
                            failure.compareAndSet(null, exception);
                        }
                    });
                    rowsWritten++;
                    if (progress != null && rowsRead % properties.getBatchSize() == 0) {
                        progress.onProgress(rowsRead, rowsWritten);
                    }
                }
                } finally {
                    // The cursor may have ended (break) while stage was still SOURCE; delivery
                    // flush failures belong to the target, not the extraction.
                    stage = EtlRunResult.Side.TARGET;
                    // Cancel/failure paths must not leave buffered records to arrive later on
                    // the shared producer without their result being accounted for. A flush
                    // error must not replace the in-flight exception/return.
                    try {
                        producer.flush();
                    } catch (RuntimeException flushFailure) {
                        failure.compareAndSet(null, flushFailure);
                    }
                }
                if (canceledRun) {
                    return EtlRunResult.canceled(rowsRead, landed(rowsWritten, sendFailures),
                            cancelReason);
                }
                Exception error = failure.get();
                if (error != null) {
                    throw error;
                }
                if (progress != null) {
                    progress.onProgress(rowsRead, rowsWritten);
                }
                return EtlRunResult.success(rowsRead, rowsWritten);
            }
        } catch (EtlProgramException e) {
            // Key/encode failures happen after earlier rows were already published; blame
            // the target contract then, not the extraction SQL. A lost task lease is a
            // coordination abort, not a target write failure (same side as EtlRunner).
            boolean leaseLost = "error.etl.leaseLost".equals(e.getMessage());
            EtlRunResult.Side side = leaseLost
                    ? EtlRunResult.Side.PROGRAM
                    : rowsWritten > 0 ? EtlRunResult.Side.TARGET : EtlRunResult.Side.PROGRAM;
            return EtlRunResult.failure(rowsRead, landed(rowsWritten, sendFailures), side,
                    e.getMessage());
        } catch (EtlSourceException e) {
            return EtlRunResult.failure(rowsRead, landed(rowsWritten, sendFailures),
                    EtlRunResult.Side.SOURCE, sourceError(e));
        } catch (SQLException e) {
            return EtlRunResult.failure(rowsRead, landed(rowsWritten, sendFailures), stage,
                    e.getMessage() == null ? e.toString() : e.getMessage());
        } catch (Exception e) {
            return EtlRunResult.failure(rowsRead, landed(rowsWritten, sendFailures), stage,
                    e.getMessage() == null ? e.toString() : e.getMessage());
        }
    }

    private static String sourceError(EtlSourceException e) {
        String key = e.messageKey();
        if (key == null || key.isBlank()) {
            return String.valueOf(e.getMessage());
        }
        String detail = e.detail();
        return detail == null || detail.isBlank() ? key : key + ":" + detail;
    }

    /** Rows the broker accepted: rows whose async send callback failed never landed. */
    private static long landed(long rowsWritten,
                               java.util.concurrent.atomic.AtomicLong sendFailures) {
        return Math.max(0L, rowsWritten - sendFailures.get());
    }

    private EtlRunResult runRocketMq(EtlTask task, DatabaseConfig sourceConfig, KafkaTarget target,
                                     EtlConnectionProvider connections,
                                     EtlRunner.ProgressListener progress,
                                     EtlRunControl.Handle control,
                                     java.util.function.BooleanSupplier leaseAlive) {
        long rowsRead = 0;
        long rowsWritten = 0;
        // Async deliveries with an in-flight barrier, mirroring the CDC and fan-out RocketMQ
        // paths: a synchronous send per row would serialize every broker round trip and cost
        // an order of magnitude of throughput on big extracts.
        java.util.concurrent.atomic.AtomicInteger inFlight =
                new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicLong sendFailures =
                new java.util.concurrent.atomic.AtomicLong();
        java.util.concurrent.atomic.AtomicReference<Exception> failure =
                new java.util.concurrent.atomic.AtomicReference<>();
        boolean barrierDone = false;
        EtlRunResult.Side stage = EtlRunResult.Side.PROGRAM;
        if (rocketMqClients == null) {
            return EtlRunResult.failure(0, 0, EtlRunResult.Side.PROGRAM,
                    "error.etl.kafka.rocketmqUnavailable");
        }
        try {
            EtlTask resolved = EtlSqlVariables.resolve(task,
                    !EtlTaskValidation.isNativeMongo(sourceConfig),
                    java.time.Clock.systemDefaultZone(), null);
            List<String> keys = EtlUpsertSql.parse(resolved.getUpsertKeyColumns());
            String topic = RocketMqTopics.resolve(
                    target.getTopicTemplate(),
                    resolved.getBatchId() != null ? resolved.getBatchId() : resolved.getId(),
                    sourceConfig.getSchemaName(), resolved.getTargetTable());
            stage = EtlRunResult.Side.TARGET;
            DefaultMQProducer producer = rocketMqClients.producer(target);
            stage = EtlRunResult.Side.SOURCE;
            try (EtlSource source = sourceFactory.open(sourceConfig, connections);
                 EtlSourceCursor cursor = source.query(resolved, null)) {
                if (control != null) {
                    control.attach(cursor);
                }
                List<EtlSourceColumn> columns = cursor.columns();
                List<String> names = columns.stream().map(EtlSourceColumn::name).toList();
                List<String> resolvedKeys;
                try {
                    resolvedKeys = EtlUpsertSql.resolve(names, keys);
                } catch (IllegalArgumentException e) {
                    throw new EtlProgramException(e.getMessage());
                }
                if (resolvedKeys.isEmpty()) {
                    throw new EtlProgramException("error.etl.upsertKey.required");
                }
                CdcTableBinding binding = binding(sourceConfig, resolved, columns, resolvedKeys);
                String tags = target.getTags() == null || target.getTags().isBlank()
                        ? null : target.getTags();
                String tableProperty = nullSafe(resolved.getTargetTable());
                String schemaProperty = nullSafe(sourceConfig.getSchemaName());
                String taskProperty = String.valueOf(taskId(resolved));
                Map<String, Object> row = new LinkedHashMap<>();
                while (true) {
                    stage = EtlRunResult.Side.TARGET;
                    if (leaseAlive != null && !leaseAlive.getAsBoolean()) {
                        barrierDone = true;
                        awaitInFlight(inFlight);
                        return EtlRunResult.failure(rowsRead,
                                landed(rowsWritten, sendFailures), EtlRunResult.Side.PROGRAM,
                                "error.etl.leaseLost");
                    }
                    if (control != null && control.isCancelled()) {
                        // Settle in-flight deliveries before reporting: callbacks firing
                        // after the result would mutate counters the caller already read.
                        barrierDone = true;
                        awaitInFlight(inFlight);
                        return EtlRunResult.canceled(rowsRead,
                                landed(rowsWritten, sendFailures), control.cancelReason());
                    }
                    stage = EtlRunResult.Side.SOURCE;
                    if (!cursor.next()) {
                        break;
                    }
                    stage = EtlRunResult.Side.TARGET;
                    rowsRead++;
                    row.clear();
                    for (int i = 0; i < columns.size(); i++) {
                        row.put(columns.get(i).name(), cursor.getObject(i + 1));
                    }
                    KafkaEventCodec.Encoded encoded = codec.encodeUpsert(binding, row,
                            target.getKeyMode(), taskId(resolved), null);
                    if (encoded == null || encoded.key() == null) {
                        throw new EtlProgramException("error.etl.kafka.keyInvalid");
                    }
                    String key = encoded.key();
                    String value = encoded.value();
                    if (value == null) {
                        throw new EtlProgramException("error.etl.kafka.encode.failed");
                    }
                    Message message = new Message(topic, tags, key,
                            value.getBytes(StandardCharsets.UTF_8));
                    message.putUserProperty(JyncEventHeaders.OP, KafkaEventCodec.OP_UPSERT);
                    message.putUserProperty(JyncEventHeaders.TABLE, tableProperty);
                    message.putUserProperty(JyncEventHeaders.SCHEMA, schemaProperty);
                    message.putUserProperty(JyncEventHeaders.ETL_TASK, taskProperty);
                    inFlight.incrementAndGet();
                    try {
                        producer.send(message, RocketMqKeyQueueSelector.BY_KEY,
                                message.getKeys(), new SendCallback() {
                                    @Override
                                    public void onSuccess(SendResult result) {
                                        settle(inFlight);
                                    }

                                    @Override
                                    public void onException(Throwable e) {
                                        sendFailures.incrementAndGet();
                                        failure.compareAndSet(null, e instanceof Exception ex
                                                ? ex : new RuntimeException(e));
                                        settle(inFlight);
                                    }
                                });
                    } catch (Exception sendError) {
                        // A synchronous send rejection never invokes the callback: release the
                        // slot here or every later barrier waits out the full timeout.
                        settle(inFlight);
                        throw sendError;
                    }
                    rowsWritten++;
                    if (progress != null && rowsRead % properties.getBatchSize() == 0) {
                        progress.onProgress(rowsRead, rowsWritten);
                    }
                }
                // The barrier replaces the synchronous send's implicit wait: every callback
                // must have settled before the run reports success or a failure result.
                stage = EtlRunResult.Side.TARGET;
                barrierDone = true;
                awaitInFlight(inFlight);
                Exception error = failure.get();
                if (error != null) {
                    throw error;
                }
                if (progress != null) {
                    progress.onProgress(rowsRead, rowsWritten);
                }
                return EtlRunResult.success(rowsRead, rowsWritten);
            }
        } catch (EtlProgramException e) {
            if (!barrierDone) {
                waitForInFlight(inFlight);
            }
            return EtlRunResult.failure(rowsRead, landed(rowsWritten, sendFailures),
                    rowsWritten > 0 ? EtlRunResult.Side.TARGET : EtlRunResult.Side.PROGRAM,
                    e.getMessage());
        } catch (EtlSourceException e) {
            if (!barrierDone) {
                waitForInFlight(inFlight);
            }
            return EtlRunResult.failure(rowsRead, landed(rowsWritten, sendFailures),
                    EtlRunResult.Side.SOURCE, sourceError(e));
        } catch (Exception e) {
            if (!barrierDone) {
                waitForInFlight(inFlight);
            }
            return EtlRunResult.failure(rowsRead, landed(rowsWritten, sendFailures), stage,
                    e.getMessage() == null ? e.toString() : e.getMessage());
        }
    }

    /** Settles async deliveries on an error path without masking the original failure. */
    private static void waitForInFlight(java.util.concurrent.atomic.AtomicInteger inFlight) {
        try {
            awaitInFlight(inFlight);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException ignored) {
            // The timeout is reported by awaitInFlight on the healthy path already.
        }
    }

    /**
     * Waits for every async RocketMQ delivery to settle, so no callback mutates the run's
     * counters after the result went out (success, failure or cancel alike).
     */
    private static void awaitInFlight(java.util.concurrent.atomic.AtomicInteger inFlight)
            throws InterruptedException {
        synchronized (inFlight) {
            long deadline = System.nanoTime()
                    + java.util.concurrent.TimeUnit.MINUTES.toNanos(30);
            while (inFlight.get() > 0) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException(
                            "error.etl.kafka.rocketmqTimeout");
                }
                inFlight.wait(1000);
            }
        }
    }

    /** Releases one slot of the RocketMQ in-flight barrier. */
    private static void settle(java.util.concurrent.atomic.AtomicInteger inFlight) {
        synchronized (inFlight) {
            if (inFlight.get() > 0) {
                inFlight.decrementAndGet();
            }
            inFlight.notifyAll();
        }
    }

    private void validate(EtlTask task, KafkaTarget target, String schema) {
        EtlWriteMode mode = task.getWriteMode() == null
                ? EtlWriteMode.OVERWRITE : task.getWriteMode();
        if (mode != EtlWriteMode.UPSERT && mode != EtlWriteMode.APPEND) {
            throw new EtlProgramException("error.etl.kafka.writeMode");
        }
        if (!notBlank(task.getUpsertKeyColumns())) {
            throw new EtlProgramException("error.etl.upsertKey.required");
        }
        if (notBlank(task.getPreSql()) || notBlank(task.getPostSql())) {
            throw new EtlProgramException("error.etl.kafka.customSql");
        }
        if (notBlank(task.getResumeKeyColumn()) || notBlank(task.getRangeCondition())) {
            throw new EtlProgramException("error.etl.kafka.resumeUnsupported");
        }
        if (!notBlank(task.getTargetTable())) {
            throw new EtlProgramException("error.etl.kafka.tableRequired");
        }
        // One bad template must fail before the query reads a single row.
        if (target.getMqTypeOrDefault() == com.qqmu.jync.model.MqType.ROCKETMQ) {
            RocketMqTopics.resolve(
                    target.getTopicTemplate(),
                    task.getBatchId() != null ? task.getBatchId() : task.getId(),
                    schema, task.getTargetTable());
        } else {
            KafkaTopics.resolve(target.getTopicTemplate(),
                    task.getBatchId() != null ? task.getBatchId() : task.getId(),
                    schema, task.getTargetTable());
        }
    }

    private static CdcTableBinding binding(DatabaseConfig source, EtlTask task,
                                           List<EtlSourceColumn> columns, List<String> keys) {
        TableMeta meta = new TableMeta();
        meta.setName(task.getTargetTable());
        List<ColumnMeta> cols = new ArrayList<>(columns.size());
        for (EtlSourceColumn column : columns) {
            ColumnMeta cm = new ColumnMeta();
            cm.setName(column.name());
            cm.setJdbcType(column.jdbcType());
            cm.setTypeName(column.typeName());
            cols.add(cm);
        }
        meta.setColumns(cols);
        meta.setPrimaryKeys(keys);
        return CdcTableBinding.of(source.getSchemaName(), task.getTargetTable(), meta,
                task.getTargetTable(), null);
    }

    private static long taskId(EtlTask task) {
        return task.getId() == null ? 0L : task.getId();
    }

    private static boolean notBlank(String value) {
        return value != null && !value.isBlank();
    }

    private static String nullSafe(String value) {
        return value == null ? "" : value;
    }
}
