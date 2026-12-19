package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.io.Reader;
import java.io.StringReader;
import java.lang.reflect.Field;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.service.fanout.ChangeEvent;
import com.qqmu.jync.service.fanout.EventTransport;
import com.qqmu.jync.service.lob.LobValue;

/**
 * The fan-out transport serializes the row map, so a spilled LOB handle must be materialized
 * before the event is published; Java serialization cannot write the file reference and the
 * transaction would never leave the capture.
 */
class CdcFanoutSinkTest {

    private static final class TextLob implements LobValue {
        private final String value;

        private TextLob(String value) {
            this.value = value;
        }

        @Override
        public Kind kind() {
            return Kind.TEXT;
        }

        @Override
        public long length() {
            return value.length();
        }

        @Override
        public boolean replayable() {
            return true;
        }

        @Override
        public Reader openReader() {
            return new StringReader(value);
        }

        @Override
        public java.io.InputStream openStream() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void release() {
        }
    }

    @Test
    void aSpilledLobIsMaterializedIntoSerializableText() throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1L);
        row.put("payload", new TextLob("a large value"));

        Map<String, Object> wire = CdcFanoutSink.wireRow(row);

        assertThat(wire).containsEntry("id", 1L).containsEntry("payload", "a large value");
        // The original map is left untouched: the spiller still owns cleanup of its handle.
        assertThat(row.get("payload")).isInstanceOf(TextLob.class);
    }

    @Test
    void aCompactRowIsCopiedToASerializableMapBeforePublishing() throws Exception {
        CompactRow row = new CompactRow.RowSchema(List.of("id", "name")).newRow();
        row.put("id", 1L);
        row.put("name", "x");

        Map<String, Object> wire = CdcFanoutSink.wireRow(row);

        assertThat(wire).isNotSameAs(row)
                .isInstanceOf(LinkedHashMap.class)
                .containsEntry("id", 1L)
                .containsEntry("name", "x");
        try (ObjectOutputStream out = new ObjectOutputStream(new ByteArrayOutputStream())) {
            out.writeObject(wire);
        }
    }

    @Test
    void aRowWithoutLobsIsPassedThroughUnchanged() throws Exception {
        Map<String, Object> row = Map.of("id", 1L, "name", "x");

        assertThat(CdcFanoutSink.wireRow(row)).isSameAs(row);
    }

    private static CdcTableBinding binding() {
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        ColumnMeta id = new ColumnMeta();
        id.setName("id");
        id.setJdbcType(Types.BIGINT);
        id.setPrimaryKey(true);
        ColumnMeta name = new ColumnMeta();
        name.setName("name");
        name.setJdbcType(Types.VARCHAR);
        meta.getColumns().add(id);
        meta.getColumns().add(name);
        meta.getPrimaryKeys().add("id");
        return CdcTableBinding.of("app", "orders", meta, "orders", null);
    }

    @SuppressWarnings("unchecked")
    private static CdcEventStreamHandler.TableChange change(CdcTableBinding binding,
                                                            boolean partial, long id)
            throws Exception {
        CdcEventStreamHandler.TableChange change =
                new CdcEventStreamHandler.TableChange(binding);
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        if (!partial) {
            row.put("name", "n" + id);
        }
        Field upserts = CdcEventStreamHandler.TableChange.class.getDeclaredField("upserts");
        upserts.setAccessible(true);
        ((Map<List<Object>, Map<String, Object>>) upserts.get(change)).put(List.of(id), row);
        if (partial) {
            Field partialKeys = CdcEventStreamHandler.TableChange.class
                    .getDeclaredField("partialKeys");
            partialKeys.setAccessible(true);
            ((Set<List<Object>>) partialKeys.get(change)).add(List.of(id));
        }
        return change;
    }

    @Test
    void partialRowsAreSkippedAndCountedInsteadOfPublishedAsFullUpserts() throws Exception {
        EventTransport transport = mock(EventTransport.class);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        CdcFanoutSink sink = new CdcFanoutSink(transport, stats, 300_000L);
        CdcTableBinding binding = binding();

        sink.apply(List.of(change(binding, false, 1L), change(binding, true, 2L)),
                new CdcPositionMark("mysql-bin.000001", 100L, null));

        ArgumentCaptor<ChangeEvent> events = ArgumentCaptor.forClass(ChangeEvent.class);
        verify(transport, times(2)).publish(events.capture());
        assertThat(events.getAllValues())
                .extracting(ChangeEvent::kind)
                .containsExactly(ChangeEvent.EventKind.ROW, ChangeEvent.EventKind.COMMIT);
        assertThat(events.getAllValues().get(0).operation())
                .isEqualTo(ChangeEvent.ChangeOperation.UPSERT);
        assertThat(events.getAllValues().get(0).row()).containsEntry("id", 1L);
        assertThat(stats.getSkippedMissingLob()).isEqualTo(1);
        assertThat(stats.snapshot().get("skippedUnsupported")).isEqualTo(1L);
    }
}
