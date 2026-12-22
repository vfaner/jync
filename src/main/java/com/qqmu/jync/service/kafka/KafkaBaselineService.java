package com.qqmu.jync.service.kafka;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Service;

import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.MqType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.CdcBaselineAnchor;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.sync.ColumnCleanser;
import com.qqmu.jync.service.sync.JdbcRowMapper;
import com.qqmu.jync.service.sync.KeysetChunker;
import com.qqmu.jync.service.sync.LockLostException;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncTaskStore;

import lombok.extern.slf4j.Slf4j;

/**
 * The first full load into a Kafka target.
 *
 * <p>Records the capture anchor before the first read, pages every selected table by primary key
 * and publishes each row as a SNAPSHOT event, then marks the baseline done. The anchor precedes
 * the copy, so changes made while the snapshot runs are replayed afterwards; the consumer sees
 * SNAPSHOT followed by UPSERT/DELETE and can converge by primary key.
 *
 * <p>A target with {@code skipFullLoad} records the anchor and marks the baseline done without
 * reading any table, so only changes after the start are published.
 *
 * <p>A table without a primary key cannot be keyed; it is skipped with a warning instead of
 * inventing keys that cannot be deduplicated downstream.
 */
@Slf4j
@Service
public class KafkaBaselineService {

    private static final int DEFAULT_PAGE_SIZE = 1_000;

    private final DataSourceManager dataSourceManager;
    private final KafkaTargetService targets;
    private final KafkaClients clients;
    private final RocketMqClients rocketMqClients;
    private final KafkaEventCodec codec;
    private final CdcPositionStore positionStore;
    private final SyncStateWriter stateWriter;
    private final SyncTaskStore taskStore;

    public KafkaBaselineService(DataSourceManager dataSourceManager, KafkaTargetService targets,
                                KafkaClients clients, RocketMqClients rocketMqClients,
                                KafkaEventCodec codec, CdcPositionStore positionStore,
                                SyncStateWriter stateWriter, SyncTaskStore taskStore) {
        this.dataSourceManager = dataSourceManager;
        this.targets = targets;
        this.clients = clients;
        this.rocketMqClients = rocketMqClients;
        this.codec = codec;
        this.positionStore = positionStore;
        this.stateWriter = stateWriter;
        this.taskStore = taskStore;
    }

    public BaselineResult run(SyncContext ctx, BooleanSupplier lockRenewer,
                              CdcBaselineAnchor anchor) {
        return run(ctx, lockRenewer, anchor, null, null);
    }

    /**
     * @param beforeMark runs after the snapshot (or after the skip decision) but before
     *                   {@code baseline_done} is flipped; the caller uses it to reject a
     *                   LogMiner anchor that fell behind the source's archive floor while the
     *                   snapshot was being published
     */
    public BaselineResult run(SyncContext ctx, BooleanSupplier lockRenewer,
                              CdcBaselineAnchor anchor, LongConsumer beforeMark) {
        return run(ctx, lockRenewer, anchor, null, beforeMark);
    }

    public BaselineResult run(SyncContext ctx, BooleanSupplier lockRenewer,
                              CdcBaselineAnchor anchor, CdcRuntimeStats stats,
                              LongConsumer beforeMark) {
        Project project = ctx.getProject();
        long projectId = project.getId();
        KafkaTarget target = requireTarget(project);
        long startedAt = System.currentTimeMillis();
        // A not-done position keeps the anchor of the failed attempt: re-recording it would
        // move the start forward, and a skip-full-load retry has no snapshot to cover the gap.
        Long anchorScn = anchor.record(ctx);

        if (target.isSkipFullLoad()) {
            beforeMark(anchorScn, beforeMark);
            positionStore.markBaselineDone(projectId);
            stateWriter.recordLog(projectId, ObjectType.PROJECT, null, ChangeType.INFO,
                    "Kafka baseline skipped by target setting; streaming from the current"
                            + " capture position", true, System.currentTimeMillis() - startedAt, 0);
            markApplied(projectId);
            log.info("Kafka baseline for project {} skipped; target {} starts from the current"
                    + " capture position", projectId, target.getName());
            return new BaselineResult(0, 0);
        }

        int pageSize = ctx.getBatchSize() > 0 ? ctx.getBatchSize() : DEFAULT_PAGE_SIZE;
        Publisher publisher = publisher(target);
        long written = 0;
        int published = 0;

        try (Connection conn = dataSourceManager.getConnection(ctx.getSourceConfig())) {
            DatabaseMeta meta = ctx.getSourceReader().readAllForData(conn, ctx.getSourceSchema(),
                    null, null, null, false, false);
            for (TableMeta table : tables(meta)) {
                if (!ctx.getConfig().includesTable(table.getName())) {
                    continue;
                }
                if (table.getPrimaryKeys() == null || table.getPrimaryKeys().isEmpty()) {
                    log.warn("Kafka baseline skips table {} of project {}: it has no primary key",
                            table.getName(), projectId);
                    continue;
                }
                written += publishTable(ctx, conn, target, publisher, table, pageSize,
                        lockRenewer);
                published++;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Kafka baseline read failed: " + e.getMessage(), e);
        }

        if (stats != null) {
            stats.addUpserts(written);
        }
        beforeMark(anchorScn, beforeMark);
        positionStore.markBaselineDone(projectId);
        stateWriter.recordLog(projectId, ObjectType.PROJECT, null, ChangeType.INFO,
                "Kafka baseline published " + written + " snapshot row(s)", true,
                System.currentTimeMillis() - startedAt, (int) written);
        markApplied(projectId);
        log.info("Kafka baseline for project {} completed: {} table(s), {} row(s) published",
                projectId, published, written);
        return new BaselineResult(published, written);
    }

    private long publishTable(SyncContext ctx, Connection conn, KafkaTarget target,
                              Publisher publisher, TableMeta table, int pageSize,
                              BooleanSupplier lockRenewer) throws SQLException {
        String sourceName = table.getName();
        String topic = target.getMqTypeOrDefault() == MqType.ROCKETMQ
                ? RocketMqTopics.resolve(target.getTopicTemplate(),
                        ctx.getProject().getId(), ctx.getSourceSchema(), sourceName)
                : KafkaTopics.resolve(target.getTopicTemplate(), ctx.getProject().getId(),
                        ctx.getSourceSchema(), sourceName);
        List<String> pkColumns = table.getPrimaryKeys();
        List<String> pkTypeNames = new ArrayList<>(pkColumns.size());
        for (String pk : pkColumns) {
            pkTypeNames.add(table.column(pk).map(c -> c.getTypeName()).orElse(null));
        }
        // IoTDB TAGs are nullable but form the composite key; the keyset walk can skip a
        // NULL-TAG row, so prove none exists before publishing the snapshot.
        ctx.getSourceDialect().validateSourceTableData(conn, ctx.getSourceSchema(), table);
        ColumnCleanser cleanser = ColumnCleanser.forTable(ctx.getConfig(), sourceName);
        com.qqmu.jync.service.cdc.CdcTableBinding binding = binding(table, ctx, sourceName);
        List<Object> lastPk = null;
        String projectIdText = String.valueOf(ctx.getProject().getId());
        String sourceSchema = ctx.getSourceSchema();
        long written = 0;
        long skipped = 0;

        while (true) {
            List<Object> params = new ArrayList<>();
            String sql = KeysetChunker.pageSql(ctx.getSourceDialect(), ctx.getSourceSchema(),
                    sourceName, pkColumns, lastPk, null, null, null, pageSize, params,
                    pkTypeNames);
            List<Object> lastRawKey = null;
            int rowsRead = 0;

            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                for (int i = 0; i < params.size(); i++) {
                    JdbcRowMapper.bindParameter(ps, i + 1, params.get(i), ctx.getSourceDialect());
                }
                try (ResultSet rs = ps.executeQuery()) {
                    ResultSetMetaData md = rs.getMetaData();
                    List<String> columns = JdbcRowMapper.columnNames(md);
                    List<Integer> types = JdbcRowMapper.columnTypes(md);
                    List<String> typeNames = JdbcRowMapper.columnTypeNames(md);
                    JdbcRowMapper.RowReader reader = JdbcRowMapper.reader(
                            columns, types, typeNames, ctx.effectiveSourceType());
                    while (rs.next()) {
                        Map<String, Object> row = reader.read(rs);
                        rowsRead++;
                        lastRawKey = keyValues(pkColumns, row);
                        Map<String, Object> cleansed = cleanser.apply(row);
                        KafkaEventCodec.Encoded encoded = codec.encodeSnapshot(binding,
                                cleansed, target.getKeyMode(), ctx.getProject().getId());
                        if (encoded == null || encoded.key() == null
                                || encoded.value() == null) {
                            skipped++;
                            continue;
                        }
                        publisher.send(topic, encoded.key(), encoded.value(),
                                KafkaEventCodec.OP_SNAPSHOT, sourceName,
                                sourceSchema, projectIdText);
                        written++;
                    }
                }
            }
            publisher.flush();
            if (rowsRead < pageSize) {
                if (skipped > 0) {
                    log.warn("Kafka baseline of project {} table {} skipped {} row(s) with"
                                    + " no publishable key/value (check key mode and column"
                                    + " rules); the snapshot for this table is incomplete",
                            ctx.getProject().getId(), sourceName, skipped);
                }
                return written;
            }
            lastPk = lastRawKey;
            if (!lockRenewer.getAsBoolean()) {
                throw new LockLostException("Kafka baseline of project "
                        + ctx.getProject().getId() + " lost its lease mid-copy; it stays"
                        + " not-done and the instance that took over reruns it");
            }
        }
    }

    /**
     * The codec only needs the binding's source schema, table and primary keys. Building it per
     * page is cheap (the heavy column plans are for row decoding, already done by the mapper).
     */
    private static com.qqmu.jync.service.cdc.CdcTableBinding binding(
            TableMeta table, SyncContext ctx, String sourceName) {
        return com.qqmu.jync.service.cdc.CdcTableBinding.of(ctx.getSourceSchema(), sourceName,
                table, ctx.getConfig().explicitTargetTableName(sourceName), null);
    }

    private KafkaTarget requireTarget(Project project) {
        Long targetId = project == null ? null : project.getTargetKafkaId();
        if (targetId == null) {
            throw new IllegalStateException("Kafka target is not configured for project "
                    + (project == null ? "?" : project.getId()));
        }
        Optional<KafkaTarget> found = targets.find(targetId);
        if (found.isEmpty()) {
            throw new IllegalStateException("Kafka target " + targetId + " no longer exists");
        }
        return found.get();
    }

    private void markApplied(long projectId) {
        try {
            taskStore.markCdcDataApplied(projectId);
        } catch (RuntimeException e) {
            log.warn("Could not advance last-sync after the Kafka baseline of project {}: {}",
                    projectId, e.getMessage());
        }
    }

    private static void beforeMark(Long anchorScn, LongConsumer callback) {
        if (callback != null) {
            callback.accept(anchorScn == null ? 0L : anchorScn);
        }
    }

    private static String nullSafe(String value) {
        return value == null ? "" : value;
    }

    private static List<TableMeta> tables(DatabaseMeta meta) {
        return meta == null || meta.getTables() == null ? List.of() : meta.getTables();
    }

    private static List<Object> keyValues(List<String> pkColumns, Map<String, Object> row) {
        List<Object> values = new ArrayList<>(pkColumns.size());
        for (String column : pkColumns) {
            values.add(valueIgnoreCase(row, column));
        }
        return values;
    }

    private static Object valueIgnoreCase(Map<String, Object> row, String column) {
        if (row == null) {
            return null;
        }
        Object direct = row.get(column);
        if (direct != null) {
            return direct;
        }
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(column)) {
                return entry.getValue();
            }
        }
        return null;
    }

    private Publisher publisher(KafkaTarget target) {
        if (target.getMqTypeOrDefault() == MqType.ROCKETMQ) {
            if (rocketMqClients == null) {
                throw new IllegalStateException("RocketMQ client is not wired");
            }
            return new RocketMqPublisher(target, rocketMqClients.producer(target));
        }
        return new KafkaPublisher(clients.producer(target));
    }

    /** One row of the snapshot, independent of the message-queue client under it. */
    private interface Publisher {
        void send(String topic, String key, String value, String op, String table,
                  String schema, String projectId);

        /** Waits for the page to reach the broker and throws if any send failed. */
        void flush();
    }

    private static final class KafkaPublisher implements Publisher {
        private final Producer<String, String> producer;
        private final AtomicReference<Exception> failure = new AtomicReference<>();
        private String cachedOp;
        private String cachedTable;
        private String cachedSchema;
        private String cachedProjectId;
        private byte[] opHeader;
        private byte[] tableHeader;
        private byte[] schemaHeader;
        private byte[] projectHeader;

        private KafkaPublisher(Producer<String, String> producer) {
            this.producer = producer;
        }

        @Override
        public void send(String topic, String key, String value, String op, String table,
                         String schema, String projectId) {
            // Snapshot pages keep table/schema/project/op constant; encode those headers once
            // instead of allocating four byte[] per published row.
            if (!op.equals(cachedOp)) {
                cachedOp = op;
                opHeader = op.getBytes(StandardCharsets.UTF_8);
            }
            if (!nullSafe(table).equals(cachedTable)) {
                cachedTable = nullSafe(table);
                tableHeader = cachedTable.getBytes(StandardCharsets.UTF_8);
            }
            if (!nullSafe(schema).equals(cachedSchema)) {
                cachedSchema = nullSafe(schema);
                schemaHeader = cachedSchema.getBytes(StandardCharsets.UTF_8);
            }
            if (!nullSafe(projectId).equals(cachedProjectId)) {
                cachedProjectId = nullSafe(projectId);
                projectHeader = cachedProjectId.getBytes(StandardCharsets.UTF_8);
            }
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
            record.headers().add(JyncEventHeaders.OP, opHeader);
            record.headers().add(JyncEventHeaders.TABLE, tableHeader);
            record.headers().add(JyncEventHeaders.SCHEMA, schemaHeader);
            record.headers().add(JyncEventHeaders.PROJECT, projectHeader);
            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    failure.compareAndSet(null, exception);
                }
            });
        }

        @Override
        public void flush() {
            producer.flush();
            Exception error = failure.get();
            if (error != null) {
                throw new IllegalStateException("Kafka baseline delivery failed: "
                        + error.getMessage(), error);
            }
        }
    }

    // Package-private so the key-affine selector use stays test-pinned.
    static final class RocketMqPublisher implements Publisher {
        private static final long FLUSH_TIMEOUT_MS =
                java.util.concurrent.TimeUnit.MINUTES.toMillis(30);
        private final KafkaTarget target;
        private final org.apache.rocketmq.client.producer.DefaultMQProducer producer;
        private final Object completion = new Object();
        private final AtomicReference<Exception> failure = new AtomicReference<>();
        private int inFlight;

        RocketMqPublisher(KafkaTarget target,
                                  org.apache.rocketmq.client.producer.DefaultMQProducer producer) {
            this.target = target;
            this.producer = producer;
        }

        @Override
        public void send(String topic, String key, String value, String op, String table,
                         String schema, String projectId) {
            Exception prior = failure.get();
            if (prior != null) {
                throw new IllegalStateException("RocketMQ baseline delivery failed: "
                        + prior.getMessage(), prior);
            }
            org.apache.rocketmq.common.message.Message message =
                    new org.apache.rocketmq.common.message.Message(topic,
                            target.getTags() == null || target.getTags().isBlank()
                                    ? null : target.getTags(),
                            key, value.getBytes(StandardCharsets.UTF_8));
            message.putUserProperty(JyncEventHeaders.OP, op);
            message.putUserProperty(JyncEventHeaders.TABLE, nullSafe(table));
            message.putUserProperty(JyncEventHeaders.SCHEMA, nullSafe(schema));
            message.putUserProperty(JyncEventHeaders.PROJECT, nullSafe(projectId));
            synchronized (completion) {
                inFlight++;
            }
            try {
                // Key-affine like the CDC and fan-out paths: without the selector an
                // UPDATE and the DELETE that follows it could land in different queues
                // and reach the next hop out of causal order.
                producer.send(message, RocketMqKeyQueueSelector.BY_KEY, message.getKeys(),
                        new org.apache.rocketmq.client.producer.SendCallback() {
                            @Override
                            public void onSuccess(
                                    org.apache.rocketmq.client.producer.SendResult result) {
                                done();
                            }

                            @Override
                            public void onException(Throwable e) {
                                failure.compareAndSet(null, e instanceof Exception ex
                                        ? ex : new RuntimeException(e));
                                done();
                            }
                        });
            } catch (Exception e) {
                failure.compareAndSet(null, e);
                done();
                throw new IllegalStateException("RocketMQ baseline delivery failed: "
                        + e.getMessage(), e);
            }
        }

        private void done() {
            synchronized (completion) {
                if (inFlight > 0) {
                    inFlight--;
                }
                completion.notifyAll();
            }
        }

        @Override
        public void flush() {
            long deadline = System.nanoTime()
                    + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(FLUSH_TIMEOUT_MS);
            synchronized (completion) {
                while (inFlight > 0) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        throw new IllegalStateException("RocketMQ baseline delivery did not"
                                + " settle within " + FLUSH_TIMEOUT_MS + " ms; the baseline"
                                + " stays not-done and will be retried");
                    }
                    try {
                        completion.wait(Math.max(1L,
                                remaining / 1_000_000L));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(
                                "Interrupted while waiting for RocketMQ baseline sends", e);
                    }
                }
            }
            Exception error = failure.get();
            if (error != null) {
                throw new IllegalStateException("RocketMQ baseline delivery failed: "
                        + error.getMessage(), error);
            }
        }
    }

    public record BaselineResult(int tables, long rows) {
    }
}
