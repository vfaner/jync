package com.qqmu.jync.service.bulk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.etl.EtlTaskService;
import com.qqmu.jync.service.kafka.KafkaTargetService;

class BulkCsvImportTest {

    @Test
    void aPortOutsideTheValidRangeIsARowError() throws Exception {
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        BulkConnectionCsvService service = new BulkConnectionCsvService(connections);

        String csv = BulkConnectionCsvService.HEADER + "\n"
                + "bad-port,MYSQL,SOURCE,db.example.com,99999,jync,,,,\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isZero();
        assertThat(result.errors()).singleElement()
                .satisfies(error -> assertThat(error.message())
                        .isEqualTo("error.csv.port.invalid"));
    }

    @Test
    void importsConnectionsFromTheTemplate() throws Exception {
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        when(connections.save(any(), eq("pw"), isNull(), any()))
                .thenAnswer(invocation -> invocation.getArgument(0));
        BulkConnectionCsvService service = new BulkConnectionCsvService(connections);

        String csv = BulkConnectionCsvService.HEADER + "\n"
                + "new-db,MYSQL,SOURCE,db.local,3307,,,root,pw,,,,,,\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isEqualTo(1);
        assertThat(result.errors()).isEmpty();
        ArgumentCaptor<DatabaseConfig> saved = ArgumentCaptor.forClass(DatabaseConfig.class);
        verify(connections).save(saved.capture(), eq("pw"), isNull(), any());
        assertThat(saved.getValue().getName()).isEqualTo("new-db");
        assertThat(saved.getValue().getType()).isEqualTo(DatabaseType.MYSQL);
        assertThat(saved.getValue().getRole()).isEqualTo(ConnectionRole.SOURCE);
        assertThat(saved.getValue().getPort()).isEqualTo(3307);
    }

    @Test
    void importsStandaloneEtlTasksByConnectionName() throws Exception {
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        EtlTaskService tasks = mock(EtlTaskService.class);
        KafkaTargetService kafka = mock(KafkaTargetService.class);
        DatabaseConfig source = config(1L, "src");
        DatabaseConfig target = config(2L, "dst");
        when(connections.findByName("src")).thenReturn(Optional.of(source));
        when(connections.findByName("dst")).thenReturn(Optional.of(target));
        when(tasks.save(any(), any())).thenAnswer(invocation -> {
            EtlTask task = invocation.getArgument(0);
            task.setId(9L);
            return task;
        });
        BulkEtlCsvService service = new BulkEtlCsvService(tasks, connections, kafka);

        String csv = BulkEtlCsvService.HEADER + "\n"
                + "orders,,src,JDBC,dst,orders_archive,select * from orders,,,UPSERT,id,"
                + "0 0 2 * * *,false,0,,,,\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isEqualTo(1);
        assertThat(result.errors()).isEmpty();
        ArgumentCaptor<EtlTask> saved = ArgumentCaptor.forClass(EtlTask.class);
        verify(tasks).save(saved.capture(), any());
        assertThat(saved.getValue().getSourceDbId()).isEqualTo(1L);
        assertThat(saved.getValue().getTargetDbId()).isEqualTo(2L);
        assertThat(saved.getValue().getWriteMode()).isEqualTo(EtlWriteMode.UPSERT);
        assertThat(saved.getValue().getUpsertKeyColumns()).isEqualTo("id");
        assertThat(saved.getValue().getCronExpression()).isEqualTo("0 0 2 * * *");
    }

    @Test
    void aChineseTemplateImportsThroughTheSameColumnNames() throws Exception {
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        when(connections.save(any(), isNull(), isNull(), any()))
                .thenAnswer(invocation -> invocation.getArgument(0));
        BulkConnectionCsvService service = new BulkConnectionCsvService(connections);

        String csv = BulkConnectionCsvService.header(java.util.Locale.CHINA) + "\n"
                + "# " + BulkConnectionCsvService.EXAMPLE_ROW + "\n"
                + "新库,MYSQL,TARGET,db.local,,,,root,,,,,,,,\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isEqualTo(1);
        assertThat(result.errors()).isEmpty();
        ArgumentCaptor<DatabaseConfig> saved = ArgumentCaptor.forClass(DatabaseConfig.class);
        verify(connections).save(saved.capture(), isNull(), isNull(), any());
        assertThat(saved.getValue().getName()).isEqualTo("新库");
        assertThat(saved.getValue().getRole()).isEqualTo(ConnectionRole.TARGET);
    }

    @Test
    void aChineseEtlTemplateImportsToo() throws Exception {
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        EtlTaskService tasks = mock(EtlTaskService.class);
        KafkaTargetService kafka = mock(KafkaTargetService.class);
        when(connections.findByName("src")).thenReturn(Optional.of(config(1L, "src")));
        when(connections.findByName("dst")).thenReturn(Optional.of(config(2L, "dst")));
        when(tasks.save(any(), any())).thenAnswer(invocation -> invocation.getArgument(0));
        BulkEtlCsvService service = new BulkEtlCsvService(tasks, connections, kafka);

        String csv = BulkEtlCsvService.header(java.util.Locale.CHINA) + "\n"
                + "zh-etl,,src,JDBC,dst,t1,select 1,,,OVERWRITE,id,0 0 3 * * ?,false,,,,,,\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isEqualTo(1);
        assertThat(result.errors()).isEmpty();
        ArgumentCaptor<EtlTask> saved = ArgumentCaptor.forClass(EtlTask.class);
        verify(tasks).save(saved.capture(), any());
        assertThat(saved.getValue().getTargetTable()).isEqualTo("t1");
        // The Cron header carries Latin letters; it only maps case-insensitively.
        assertThat(saved.getValue().getCronExpression()).isEqualTo("0 0 3 * * ?");
    }

    @Test
    void importingTheUnmodifiedTemplateCreatesNothing() throws Exception {
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        BulkConnectionCsvService service = new BulkConnectionCsvService(connections);

        String csv = BulkConnectionCsvService.header(java.util.Locale.CHINA) + "\n"
                + "# " + BulkConnectionCsvService.EXAMPLE_ROW + "\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isZero();
        assertThat(result.errors()).isEmpty();
        verify(connections, org.mockito.Mockito.never()).save(any(), any(), any(), any());
    }

    private static ByteArrayInputStream input(String csv) {
        return new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8));
    }

    private static DatabaseConfig config(Long id, String name) {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(id);
        config.setName(name);
        return config;
    }
}
