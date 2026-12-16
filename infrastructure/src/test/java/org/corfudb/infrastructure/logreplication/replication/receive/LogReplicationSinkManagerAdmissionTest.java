package org.corfudb.infrastructure.logreplication.replication.receive;

import org.corfudb.infrastructure.logreplication.LogReplicationConfig;
import org.corfudb.infrastructure.logreplication.infrastructure.plugins.ISnapshotSyncPlugin;
import org.corfudb.infrastructure.logreplication.replication.receive.LogReplicationSinkManager.RxState;
import org.corfudb.infrastructure.logreplication.replication.receive.SnapshotAdmissionGate.Record;
import org.corfudb.protocols.wireprotocol.Token;
import org.corfudb.runtime.CorfuRuntime;
import org.corfudb.runtime.LogReplication.LogReplicationEntryMetadataMsg;
import org.corfudb.runtime.LogReplication.LogReplicationEntryMsg;
import org.corfudb.runtime.LogReplication.LogReplicationEntryType;
import org.corfudb.runtime.view.AddressSpaceView;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.corfudb.protocols.CorfuProtocolCommon.getUuidMsg;
import static org.corfudb.protocols.service.CorfuProtocolLogReplication.getLrEntryAckMsg;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The sink admits a new snapshot sync only while the copies of the data left by earlier attempts are bounded, and
 * does not apply nor acknowledge data of an attempt it did not admit.
 *
 * The runtime, metadata store and plugin are mocks: what is verified is what the sink decides and tells them.
 */
public class LogReplicationSinkManagerAdmissionTest {

    private static final long TOPOLOGY_CONFIG_ID = 0;
    private static final long BASE_SNAPSHOT = 100;
    private static final long LOG_TAIL = 500;
    private static final long NEVER = TimeUnit.HOURS.toMillis(1);

    private static final UUID SYNC_A = UUID.randomUUID();
    private static final UUID SYNC_B = UUID.randomUUID();

    private CorfuRuntime runtime;
    private AddressSpaceView addressSpaceView;
    private LogReplicationMetadataManager metadataManager;
    private ISnapshotSyncPlugin plugin;
    private LogReplicationSinkManager sink;

    // What the (mock) metadata store persisted for the admission gate and for the snapshot sync progress
    private final AtomicReference<Record> admission = new AtomicReference<>(new Record(-1, -1, -1));
    private volatile long trimMark = 0;
    private volatile long started = -1;
    private volatile long transferred = -1;
    private volatile long applied = -1;

    @Before
    public void setup() {
        runtime = mock(CorfuRuntime.class);
        addressSpaceView = mock(AddressSpaceView.class);
        when(runtime.getAddressSpaceView()).thenReturn(addressSpaceView);
        when(addressSpaceView.getLogTail()).thenReturn(LOG_TAIL);
        when(addressSpaceView.getTrimMark()).thenAnswer(invocation -> new Token(0, trimMark));

        metadataManager = mock(LogReplicationMetadataManager.class);
        when(metadataManager.getLastSnapshotTransferredSequenceNumber()).thenReturn(-1L);
        when(metadataManager.getSnapshotAdmissionRecord()).thenAnswer(invocation -> admission.get());
        when(metadataManager.getLastStartedSnapshotTimestamp()).thenAnswer(invocation -> started);
        when(metadataManager.getLastTransferredSnapshotTimestamp()).thenAnswer(invocation -> transferred);
        when(metadataManager.getLastAppliedSnapshotTimestamp()).thenAnswer(invocation -> applied);
        when(metadataManager.setBaseSnapshotStart(anyLong(), anyLong(), any())).thenAnswer(invocation -> {
            Record record = invocation.getArgument(2);
            if (record != null) {
                admission.set(record);
            }
            started = invocation.getArgument(1);
            return true;
        });

        plugin = mock(ISnapshotSyncPlugin.class);
        sink = new LogReplicationSinkManager(runtime, mock(LogReplicationConfig.class, RETURNS_DEEP_STUBS),
                metadataManager, plugin);
    }

    @After
    public void tearDown() {
        sink.shutdown();
    }

    // ------------------------------------------------------------------------------------------------------
    // Admission
    // ------------------------------------------------------------------------------------------------------

    @Test
    public void firstSnapshotStartIsAdmittedRecordedAndStartsTheSync() {
        assertThat(sink.receive(start(SYNC_A, BASE_SNAPSHOT))).isNull();

        assertThat(sink.getRxState()).isEqualTo(RxState.SNAPSHOT_SYNC);
        assertThat(admission.get().getAttemptsSinceReclaim()).isEqualTo(1);
        assertThat(admission.get().getStartTail()).isEqualTo(LOG_TAIL);
        verify(plugin).onSnapshotSyncStart(runtime);
    }

    @Test
    public void startsUpToMaxCopiesAreAdmittedTheNextIsDenied() {
        useGate(3);

        for (int i = 0; i < 3; i++) {
            sink.receive(start(UUID.randomUUID(), BASE_SNAPSHOT + i));
        }
        assertThat(admission.get().getAttemptsSinceReclaim()).isEqualTo(3);
        verify(plugin, times(3)).onSnapshotSyncStart(runtime);

        UUID denied = UUID.randomUUID();
        assertThat(sink.receive(start(denied, BASE_SNAPSHOT + 3))).isNull();

        verify(plugin, times(3)).onSnapshotSyncStart(runtime);
        verify(metadataManager, times(3)).setBaseSnapshotStart(anyLong(), anyLong(), any());
        assertThat(admission.get().getAttemptsSinceReclaim()).isEqualTo(3);
    }

    @Test
    public void deniedStartIsAdmittedWhenItIsResentAfterTheLogWasTrimmed() {
        useGate(2);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        sink.receive(start(UUID.randomUUID(), BASE_SNAPSHOT + 1));
        long tailOfLatestAttempt = admission.get().getStartTail();
        verify(plugin, times(2)).onSnapshotSyncStart(runtime);

        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 2));
        verify(plugin, times(2)).onSnapshotSyncStart(runtime);

        trimMark = tailOfLatestAttempt;  // first untrimmed address: the tail is still there
        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 2));
        verify(plugin, times(2)).onSnapshotSyncStart(runtime);

        trimMark = tailOfLatestAttempt + 1;
        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 2));

        verify(plugin, times(3)).onSnapshotSyncStart(runtime);
        assertThat(sink.getRxState()).isEqualTo(RxState.SNAPSHOT_SYNC);
        assertThat(admission.get().getAttemptsSinceReclaim()).isEqualTo(2);
    }

    @Test
    public void deniedStartIsAdmittedAfterMaxHoldWhenTheLogIsNeverTrimmed() throws Exception {
        sink.setAdmissionGate(new SnapshotAdmissionGate(true, 1, 1000), NEVER);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));

        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));
        verify(plugin, times(1)).onSnapshotSyncStart(runtime);

        TimeUnit.MILLISECONDS.sleep(1100);
        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));

        verify(plugin, times(2)).onSnapshotSyncStart(runtime);
        assertThat(admission.get().getAttemptsSinceReclaim()).isEqualTo(2);
    }

    @Test
    public void duplicateOfTheAdmittedStartIsNotCountedAsAnotherAttempt() {
        useGate(3);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));

        assertThat(admission.get().getAttemptsSinceReclaim()).isEqualTo(1);
        verify(plugin, times(1)).onSnapshotSyncStart(runtime);
    }

    @Test
    public void gateDisabledAdmitsEveryStartWithoutAccounting() {
        sink.setAdmissionGate(new SnapshotAdmissionGate(false, 1, 1000), NEVER);

        for (int i = 0; i < 5; i++) {
            sink.receive(start(UUID.randomUUID(), BASE_SNAPSHOT + i));
        }

        verify(plugin, times(5)).onSnapshotSyncStart(runtime);
        verify(metadataManager, never()).getSnapshotAdmissionRecord();
        verify(metadataManager, times(5)).setBaseSnapshotStart(anyLong(), anyLong(), org.mockito.ArgumentMatchers.isNull());
    }

    @Test
    public void accountingCannotBeReadStartIsDroppedAndAdmittedOnceItCan() {
        doThrow(new IllegalStateException("store unavailable")).when(metadataManager).getSnapshotAdmissionRecord();

        assertThat(sink.receive(start(SYNC_A, BASE_SNAPSHOT))).isNull();
        verify(plugin, never()).onSnapshotSyncStart(runtime);
        verify(metadataManager, never()).setBaseSnapshotStart(anyLong(), anyLong(), any());

        doAnswer(invocation -> admission.get()).when(metadataManager).getSnapshotAdmissionRecord();
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        verify(plugin).onSnapshotSyncStart(runtime);
    }

    @Test
    public void logTailCannotBeReadStartIsDropped() {
        when(addressSpaceView.getLogTail()).thenThrow(new IllegalStateException("sequencer unavailable"));

        assertThat(sink.receive(start(SYNC_A, BASE_SNAPSHOT))).isNull();

        verify(plugin, never()).onSnapshotSyncStart(runtime);
        assertThat(admission.get().getAttemptsSinceReclaim()).isEqualTo(-1);
    }

    @Test
    public void trimMarkCannotBeReadIsNotTakenAsReclaimed() {
        useGate(1);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        when(addressSpaceView.getTrimMark()).thenThrow(new IllegalStateException("log unit unavailable"));

        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));

        verify(plugin, times(1)).onSnapshotSyncStart(runtime);
    }

    @Test
    public void startWhileApplyingIsDroppedBeforeTheGateIsConsulted() {
        sink.getOngoingApply().set(true);

        assertThat(sink.receive(start(SYNC_A, BASE_SNAPSHOT))).isNull();

        verify(metadataManager, never()).getSnapshotAdmissionRecord();
        verify(plugin, never()).onSnapshotSyncStart(runtime);
    }

    // ------------------------------------------------------------------------------------------------------
    // What happens to the attempt that was not admitted
    // ------------------------------------------------------------------------------------------------------

    @Test
    public void deniedStartLeavesTheTransferOfTheEarlierAttemptSoItsDataIsNotAcknowledgedAnymore() {
        useGate(1);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        assertThat(sink.getRxState()).isEqualTo(RxState.SNAPSHOT_SYNC);

        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));

        assertThat(sink.getRxState()).isEqualTo(RxState.LOG_ENTRY_SYNC);
        // Nothing of the denied attempt is persisted: the writer was not reset, the sync id is still A's
        verify(metadataManager, times(1)).setBaseSnapshotStart(anyLong(), anyLong(), any());
        assertThat(sink.receive(data(SYNC_A, BASE_SNAPSHOT, 0))).isNull();
    }

    @Test
    public void deniedStartNeverInterruptsAnApply() throws Exception {
        useGate(1);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        setWriterPhase("APPLY_PHASE");

        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));

        assertThat(sink.getRxState()).isEqualTo(RxState.SNAPSHOT_SYNC);
    }

    @Test
    public void dataOfADeniedAttemptIsNeitherAppliedNorAcknowledged() {
        useGate(1);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));

        assertThat(sink.receive(data(SYNC_B, BASE_SNAPSHOT + 1, 0))).isNull();
        assertThat(sink.receive(end(SYNC_B, BASE_SNAPSHOT + 1, 1))).isNull();

        verify(metadataManager, never()).setLastSnapshotTransferCompleteTimestamp(anyLong(), anyLong());
    }

    @Test
    public void dataOfAnotherSyncWhileTransferringIsDroppedNotAcknowledgedWithTheCurrentAttemptsProgress() {
        // The sync id is not checked by the buffer manager, which acknowledges with its own sequence number: without
        // the fence the sender would see its messages acknowledged and evict them without the sink having them.
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        assertThat(sink.getRxState()).isEqualTo(RxState.SNAPSHOT_SYNC);

        assertThat(sink.receive(data(SYNC_B, BASE_SNAPSHOT + 1, 0))).isNull();
        assertThat(sink.receive(end(SYNC_B, BASE_SNAPSHOT + 1, 1))).isNull();

        verify(metadataManager, never()).setLastSnapshotTransferCompleteTimestamp(anyLong(), anyLong());
    }

    @Test
    public void endMarkerOfTheCurrentSyncOutsideSnapshotSyncIsNotAcknowledgedWhenTheTransferDidNotFinish() {
        useGate(1);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));   // denied: the sink leaves SNAPSHOT_SYNC

        // The end of A arrives, but A's transfer never got to its end: not a TRANSFER_COMPLETE
        assertThat(sink.receive(end(SYNC_A, BASE_SNAPSHOT, 3))).isNull();
    }

    @Test
    public void endMarkerAfterARestartIsDroppedWithoutFailing() {
        // A restarted sink has no buffer manager and no current sync: this used to be a NullPointerException
        assertThat(sink.receive(end(SYNC_A, BASE_SNAPSHOT, 3))).isNull();
    }

    @Test
    public void endMarkerOfAnotherBaseSnapshotIsNotAcknowledged() throws Exception {
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        setRxState(RxState.LOG_ENTRY_SYNC);

        assertThat(sink.receive(end(SYNC_A, BASE_SNAPSHOT + 9, 1))).isNull();
    }

    @Test
    public void endMarkerOfAnAcknowledgedTransferIsAcknowledgedAgainButNotForANewerSync() throws Exception {
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        LogReplicationEntryMsg firstAck = sink.receive(end(SYNC_A, BASE_SNAPSHOT, 0));
        assertThat(firstAck).isNotNull();
        assertThat(firstAck.getMetadata().getEntryType()).isEqualTo(LogReplicationEntryType.SNAPSHOT_TRANSFER_COMPLETE);

        // The apply is not the subject here: let it end and go on as it does once the apply completed.
        verify(metadataManager, timeout(2000)).setDataConsistentOnStandby(false);
        TimeUnit.MILLISECONDS.sleep(100);
        sink.getOngoingApply().set(false);
        setRxState(RxState.LOG_ENTRY_SYNC);

        // The source did not get the ack and sends the end of the same snapshot sync again
        LogReplicationEntryMsg secondAck = sink.receive(end(SYNC_A, BASE_SNAPSHOT, 0));
        assertThat(secondAck).isNotNull();
        assertThat(secondAck.getMetadata().getEntryType()).isEqualTo(LogReplicationEntryType.SNAPSHOT_TRANSFER_COMPLETE);
        assertThat(secondAck.getMetadata().getSnapshotTimestamp()).isEqualTo(BASE_SNAPSHOT);

        // The end of a newer snapshot sync, whose start was not admitted, must not be taken as complete
        assertThat(sink.receive(end(SYNC_B, BASE_SNAPSHOT + 1, 0))).isNull();
        // Nor the end of this one for another base snapshot
        assertThat(sink.receive(end(SYNC_A, BASE_SNAPSHOT + 1, 0))).isNull();
    }

    // ------------------------------------------------------------------------------------------------------
    // Asking the plugin to let the log be reclaimed
    // ------------------------------------------------------------------------------------------------------

    @Test
    public void deniedStartRequestsReclaimOffTheReplicationThread() throws Exception {
        useGate(1);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        AtomicReference<String> thread = new AtomicReference<>();
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation -> {
            thread.set(Thread.currentThread().getName());
            release.await(10, TimeUnit.SECONDS);
            return null;
        }).when(plugin).onSnapshotSyncReclaimRequested(runtime);

        long begin = System.currentTimeMillis();
        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));

        // The replication thread is not held by the plugin
        assertThat(release.getCount()).isEqualTo(1);
        verify(plugin, timeout(2000)).onSnapshotSyncReclaimRequested(runtime);
        assertThat(System.currentTimeMillis() - begin).isLessThan(5000);
        assertThat(thread.get()).isEqualTo("snapshotSyncReclaimExecutor");
        release.countDown();
    }

    @Test
    public void reclaimRequestsAreRateLimited() {
        useGate(1);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));

        for (int i = 0; i < 10; i++) {
            sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));
        }

        verify(plugin, timeout(2000).times(1)).onSnapshotSyncReclaimRequested(runtime);
        verify(plugin, after(200).times(1)).onSnapshotSyncReclaimRequested(runtime);
    }

    @Test
    public void reclaimRequestsAreRepeatedOnceTheIntervalElapsed() throws Exception {
        sink.setAdmissionGate(new SnapshotAdmissionGate(true, 1, NEVER), 50);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));

        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));
        verify(plugin, timeout(2000).times(1)).onSnapshotSyncReclaimRequested(runtime);

        TimeUnit.MILLISECONDS.sleep(80);
        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));
        verify(plugin, timeout(2000).times(2)).onSnapshotSyncReclaimRequested(runtime);
    }

    @Test
    public void reclaimRequestIsNotStackedWhileOneIsStillRunning() throws Exception {
        sink.setAdmissionGate(new SnapshotAdmissionGate(true, 1, NEVER), 1);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation -> {
            release.await(10, TimeUnit.SECONDS);
            return null;
        }).when(plugin).onSnapshotSyncReclaimRequested(runtime);

        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));
        verify(plugin, timeout(2000).times(1)).onSnapshotSyncReclaimRequested(runtime);

        TimeUnit.MILLISECONDS.sleep(20);
        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));
        verify(plugin, after(100).times(1)).onSnapshotSyncReclaimRequested(runtime);

        release.countDown();
        TimeUnit.MILLISECONDS.sleep(50);
        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));
        verify(plugin, timeout(2000).times(2)).onSnapshotSyncReclaimRequested(runtime);
    }

    @Test
    public void reclaimRequestFailingDoesNotAffectTheSinkAndIsRetried() throws Exception {
        sink.setAdmissionGate(new SnapshotAdmissionGate(true, 1, NEVER), 1);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        doThrow(new IllegalStateException("plugin failure")).when(plugin).onSnapshotSyncReclaimRequested(runtime);

        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));
        verify(plugin, timeout(2000).times(1)).onSnapshotSyncReclaimRequested(runtime);

        TimeUnit.MILLISECONDS.sleep(50);
        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));
        verify(plugin, timeout(2000).times(2)).onSnapshotSyncReclaimRequested(runtime);
    }

    @Test
    public void noReclaimRequestWhileTheApplyOfAnEarlierTransferIsPending() {
        useGate(1);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        transferred = started;   // transferred but not applied: the end of the apply releases the checkpointer
        applied = BASE_SNAPSHOT - 50;

        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));

        verify(plugin, after(200).never()).onSnapshotSyncReclaimRequested(runtime);
    }

    @Test
    public void reclaimRequestedOnceTheEarlierTransferIsApplied() {
        useGate(1);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        transferred = started;
        applied = started;

        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));

        verify(plugin, timeout(2000)).onSnapshotSyncReclaimRequested(runtime);
    }

    @Test
    public void noReclaimRequestWhenTheSnapshotStateCannotBeRead() {
        useGate(1);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        when(metadataManager.getLastStartedSnapshotTimestamp()).thenThrow(new IllegalStateException("store unavailable"));

        sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1));

        verify(plugin, after(200).never()).onSnapshotSyncReclaimRequested(runtime);
    }

    @Test
    public void afterShutdownADeniedStartDoesNotFailAndDoesNotCallThePlugin() {
        useGate(1);
        sink.receive(start(SYNC_A, BASE_SNAPSHOT));
        sink.shutdown();

        assertThat(sink.receive(start(SYNC_B, BASE_SNAPSHOT + 1))).isNull();

        verify(plugin, never()).onSnapshotSyncReclaimRequested(runtime);
    }

    // ------------------------------------------------------------------------------------------------------
    // Configuration
    // ------------------------------------------------------------------------------------------------------

    @Test
    public void positiveLongPropertyIsParsedOrDefaulted() {
        Properties props = new Properties();
        props.setProperty("ok", " 42 ");
        props.setProperty("zero", "0");
        props.setProperty("negative", "-5");
        props.setProperty("text", "many");
        props.setProperty("empty", "");

        assertThat(LogReplicationSinkManager.readPositiveLong(props, "ok", 7)).isEqualTo(42);
        assertThat(LogReplicationSinkManager.readPositiveLong(props, "zero", 7)).isEqualTo(7);
        assertThat(LogReplicationSinkManager.readPositiveLong(props, "negative", 7)).isEqualTo(7);
        assertThat(LogReplicationSinkManager.readPositiveLong(props, "text", 7)).isEqualTo(7);
        assertThat(LogReplicationSinkManager.readPositiveLong(props, "empty", 7)).isEqualTo(7);
        assertThat(LogReplicationSinkManager.readPositiveLong(props, "absent", 7)).isEqualTo(7);
    }

    @Test
    public void admissionConfigurationMalformedValuesFallBackToTheDefaults() {
        Properties props = new Properties();
        props.setProperty("snapshot_admission_gate_enabled", "false");
        props.setProperty("snapshot_admission_max_copies", "lots");
        props.setProperty("snapshot_admission_max_hold_ms", "-1");
        props.setProperty("snapshot_admission_nudge_interval_ms", "1000");

        sink.readAdmissionConfig(props);

        // Not applied to the gate until it is rebuilt, the values are only read: the defaults are 3 copies, 4 h
        assertThat(readField("admissionGateEnabled")).isEqualTo(false);
        assertThat(readField("admissionMaxCopies")).isEqualTo(3);
        assertThat(readField("admissionMaxHoldMs")).isEqualTo(TimeUnit.HOURS.toMillis(4));
        assertThat(readField("reclaimNudgeIntervalMs")).isEqualTo(1000L);
    }

    @Test
    public void defaultsAreThreeCopiesFourHoursAndFiveMinutes() {
        assertThat(readField("admissionGateEnabled")).isEqualTo(true);
        assertThat(readField("admissionMaxCopies")).isEqualTo(3);
        assertThat(readField("admissionMaxHoldMs")).isEqualTo(TimeUnit.HOURS.toMillis(4));
        assertThat(readField("reclaimNudgeIntervalMs")).isEqualTo(TimeUnit.MINUTES.toMillis(5));
    }

    // ------------------------------------------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------------------------------------------

    private void useGate(int maxCopies) {
        sink.setAdmissionGate(new SnapshotAdmissionGate(true, maxCopies, NEVER), NEVER);
    }

    private static LogReplicationEntryMsg start(UUID syncId, long snapshot) {
        return message(LogReplicationEntryType.SNAPSHOT_START, syncId, snapshot, -1);
    }

    private static LogReplicationEntryMsg data(UUID syncId, long snapshot, long seq) {
        return message(LogReplicationEntryType.SNAPSHOT_MESSAGE, syncId, snapshot, seq);
    }

    private static LogReplicationEntryMsg end(UUID syncId, long snapshot, long seq) {
        return message(LogReplicationEntryType.SNAPSHOT_END, syncId, snapshot, seq);
    }

    private static LogReplicationEntryMsg message(LogReplicationEntryType type, UUID syncId, long snapshot, long seq) {
        return getLrEntryAckMsg(LogReplicationEntryMetadataMsg.newBuilder()
                .setEntryType(type)
                .setTopologyConfigID(TOPOLOGY_CONFIG_ID)
                .setSyncRequestId(getUuidMsg(syncId))
                .setTimestamp(-1)
                .setPreviousTimestamp(-1)
                .setSnapshotTimestamp(snapshot)
                .setSnapshotSyncSeqNum(seq)
                .build());
    }

    // The tests set and read private state of the class under test, without adding production accessors for it.
    @SuppressWarnings("PMD.AvoidAccessibilityAlteration")
    private Object readField(String name) {
        try {
            Field field = LogReplicationSinkManager.class.getDeclaredField(name);
            field.setAccessible(true);
            return field.get(sink);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    // The tests set and read private state of the class under test, without adding production accessors for it.
    @SuppressWarnings("PMD.AvoidAccessibilityAlteration")
    private void setRxState(RxState state) throws Exception {
        Field field = LogReplicationSinkManager.class.getDeclaredField("rxState");
        field.setAccessible(true);
        field.set(sink, state);
    }

    @SuppressWarnings({"unchecked", "rawtypes", "PMD.AvoidAccessibilityAlteration"})
    private void setWriterPhase(String phase) throws Exception {
        Field writerField = LogReplicationSinkManager.class.getDeclaredField("snapshotWriter");
        writerField.setAccessible(true);
        Object writer = writerField.get(sink);
        Field phaseField = StreamsSnapshotWriter.class.getDeclaredField("phase");
        phaseField.setAccessible(true);
        phaseField.set(writer, Enum.valueOf((Class<Enum>) phaseField.getType(), phase));
    }
}
