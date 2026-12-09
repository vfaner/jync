package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.connection.DataSourceManager;

/**
 * The watcher turns "the source no longer satisfies what the engine needs" into an alert
 * signal while the stream still runs — the whole point is hearing about a flipped
 * binlog_format before the next rotation parks the project.
 */
class CdcPrereqDriftWatcherTest {

    private static final long PROJECT = 7L;

    private final CdcConsumerManager manager = mock(CdcConsumerManager.class);
    private final DataSourceManager dataSourceManager = mock(DataSourceManager.class);
    private final BinlogCdcProbe binlogProbe = mock(BinlogCdcProbe.class);
    private final LogMinerCdcProbe logMinerProbe = mock(LogMinerCdcProbe.class);
    private final PgLogicalReplicationCdcProbe pgProbe = mock(PgLogicalReplicationCdcProbe.class);
    private final SqlServerCdcProbe sqlServerProbe = mock(SqlServerCdcProbe.class);
    private final YStreamCdcProbe yStreamProbe = mock(YStreamCdcProbe.class);

    private CdcPrereqDriftWatcher watcher(SyncProperties properties) throws Exception {
        Connection conn = mock(Connection.class);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        Map<Long, CdcConsumerManager.DriftSubject> subjects = new ConcurrentHashMap<>();
        DatabaseConfig source = new DatabaseConfig();
        source.setType(DatabaseType.MYSQL);
        subjects.put(PROJECT, new CdcConsumerManager.DriftSubject(
                PROJECT, "orders-src", CaptureStrategy.BINLOG_CDC, source));
        when(manager.driftSubjects()).thenReturn(subjects);
        return new CdcPrereqDriftWatcher(manager, dataSourceManager, binlogProbe,
                logMinerProbe, pgProbe, sqlServerProbe, yStreamProbe, properties);
    }

    private static SyncProperties fastProperties() {
        SyncProperties properties = new SyncProperties();
        properties.getCdc().setPrereqDriftMs(1L);
        return properties;
    }

    @Test
    void aFailedPrerequisiteBecomesDriftAndClearsWhenItPassesAgain() throws Exception {
        CdcPrereqDriftWatcher watcher = watcher(fastProperties());
        when(binlogProbe.probe(any(), any(), anyLong())).thenReturn(CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.BINLOG_FORMAT, false, "STATEMENT"))));

        watcher.scan();

        assertThat(watcher.currentDrift()).containsKey(PROJECT);
        assertThat(watcher.currentDrift().get(PROJECT).failedChecks())
                .containsExactly(CdcProbeResult.BINLOG_FORMAT);

        when(binlogProbe.probe(any(), any(), anyLong())).thenReturn(CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.BINLOG_FORMAT, true, "ROW"))));
        Thread.sleep(5);   // let the 1 ms cadence gate open again
        watcher.scan();

        assertThat(watcher.currentDrift()).isEmpty();
    }

    /** The live-stream proof is a startup capability check, not a drift signal. */
    @Test
    void theReplicationStreamProofIsExcludedFromDrift() throws Exception {
        CdcPrereqDriftWatcher watcher = watcher(fastProperties());
        when(binlogProbe.probe(any(), any(), anyLong())).thenReturn(CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.BINLOG_EVENT_READABLE, false, "x"))));

        watcher.scan();

        assertThat(watcher.currentDrift()).isEmpty();
    }

    @Test
    void aProbeThatThrowsIsNotADriftVerdict() throws Exception {
        CdcPrereqDriftWatcher watcher = watcher(fastProperties());
        when(binlogProbe.probe(any(), any(), anyLong()))
                .thenThrow(new RuntimeException("metadata hiccup"));

        watcher.scan();

        assertThat(watcher.currentDrift()).isEmpty();
    }

    @Test
    void disablingTheIntervalClearsAndStopsReporting() throws Exception {
        CdcPrereqDriftWatcher watcher = watcher(fastProperties());
        when(binlogProbe.probe(any(), any(), anyLong())).thenReturn(CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.LOG_BIN, false, "OFF"))));
        watcher.scan();
        assertThat(watcher.currentDrift()).containsKey(PROJECT);

        SyncProperties disabled = new SyncProperties();
        disabled.getCdc().setPrereqDriftMs(0L);
        CdcPrereqDriftWatcher off = new CdcPrereqDriftWatcher(manager, dataSourceManager,
                binlogProbe, logMinerProbe, pgProbe, sqlServerProbe, yStreamProbe, disabled);
        off.scan();
        assertThat(off.currentDrift()).isEmpty();
    }

    @Test
    void theCadenceGateSkipsASecondScanInsideTheInterval() throws Exception {
        SyncProperties slow = new SyncProperties();   // default 10 minutes
        CdcPrereqDriftWatcher watcher = watcher(slow);
        when(binlogProbe.probe(any(), any(), anyLong())).thenReturn(CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.LOG_BIN, false, "OFF"))));

        watcher.scan();
        assertThat(watcher.currentDrift()).containsKey(PROJECT);

        // The probe recovers, but the gate keeps the stale verdict until the interval passes:
        // a second scan must not even reach the probe.
        when(binlogProbe.probe(any(), any(), anyLong())).thenReturn(CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.LOG_BIN, true, "ON"))));
        watcher.scan();
        assertThat(watcher.currentDrift()).containsKey(PROJECT);
    }
}
