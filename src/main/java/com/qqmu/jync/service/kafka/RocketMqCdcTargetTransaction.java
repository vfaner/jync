package com.qqmu.jync.service.kafka;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.message.Message;

import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.cdc.CdcTargetTransaction;
import com.qqmu.jync.service.sync.ColumnCleanser;
import com.qqmu.jync.service.sync.SyncContext;

import lombok.extern.slf4j.Slf4j;

/** RocketMQ flavour of the CDC target transaction. Sends are synchronous; commit is a no-op. */
@Slf4j
public final class RocketMqCdcTargetTransaction implements CdcTargetTransaction {

    private final SyncContext ctx;
    private final KafkaTarget target;
    private final DefaultMQProducer producer;
    private final CdcRuntimeStats stats;
    private final KafkaEventCodec codec = new KafkaEventCodec();
    private final Map<String, ColumnCleanser> cleansers = new LinkedHashMap<>();
    private final Map<String, Long> upsertsByTable = new LinkedHashMap<>();
    private final Map<String, Long> deletesByTable = new LinkedHashMap<>();
    private long skipped;

    public RocketMqCdcTargetTransaction(SyncContext ctx, KafkaTarget target,
                                       DefaultMQProducer producer, CdcRuntimeStats stats) {
        this.ctx = ctx;
        this.target = target;
        this.producer = producer;
        this.stats = stats;
    }

    @Override
    public void applyUpserts(CdcTableBinding binding, List<Map<String, Object>> rows)
            throws SQLException {
        publish(binding, rows, KafkaEventCodec.OP_UPSERT);
    }

    @Override
    public void applyDeletes(CdcTableBinding binding, List<Map<String, Object>> rows)
            throws SQLException {
        publish(binding, rows, KafkaEventCodec.OP_DELETE);
    }

    @Override
    public void commit() {
        upsertsByTable.forEach(stats::addTableUpserts);
        deletesByTable.forEach(stats::addTableDeletes);
        if (skipped > 0) {
            stats.addUnmappable(skipped);
            log.warn("RocketMQ target {} skipped {} row(s) without a complete primary key",
                    target.getName(), skipped);
        }
    }

    @Override
    public void close() {
        // Synchronous sends: a completed send is already acknowledged by the broker.
    }

    private void publish(CdcTableBinding binding, List<Map<String, Object>> rows, String op)
            throws SQLException {
        if (rows == null || rows.isEmpty()) {
            return;
        }
        String topic = RocketMqTopics.resolve(target.getTopicTemplate(),
                ctx.getProject() == null ? null : ctx.getProject().getId(),
                binding.getDatabase(), binding.getTable());
        ColumnCleanser cleanser = cleansers.computeIfAbsent(binding.getTable(),
                table -> ColumnCleanser.forTable(ctx.getConfig(), table));
        long accepted = 0;
        for (Map<String, Object> source : rows) {
            if (source == null) {
                continue;
            }
            Map<String, Object> row = cleanser.apply(source);
            String key = codec.key(binding, row, target.getKeyMode());
            if (key == null) {
                skipped++;
                continue;
            }
            boolean delete = KafkaEventCodec.OP_DELETE.equals(op);
            String value = delete ? codec.delete(binding, row, projectId(), null)
                    : codec.upsert(binding, row, projectId(), null);
            if (value == null) {
                skipped++;
                continue;
            }
            Message message = new Message(topic,
                    target.getTags() == null || target.getTags().isBlank()
                            ? null : target.getTags(),
                    key, value.getBytes(StandardCharsets.UTF_8));
            message.putUserProperty("jync-op", op);
            message.putUserProperty("jync-table", nullSafe(binding.getTable()));
            message.putUserProperty("jync-schema", nullSafe(binding.getDatabase()));
            message.putUserProperty("jync-project", String.valueOf(projectId()));
            try {
                producer.send(message);
            } catch (Exception e) {
                throw new SQLException("RocketMQ send failed for table "
                        + binding.getTable() + ": " + e.getMessage(), e);
            }
            accepted++;
        }
        if (accepted > 0) {
            Map<String, Long> tally = KafkaEventCodec.OP_DELETE.equals(op)
                    ? deletesByTable : upsertsByTable;
            tally.merge(binding.getTable(), accepted, Long::sum);
        }
    }

    private long projectId() {
        return ctx.getProject() == null || ctx.getProject().getId() == null
                ? 0L : ctx.getProject().getId();
    }

    private static String nullSafe(String value) {
        return value == null ? "" : value;
    }
}
