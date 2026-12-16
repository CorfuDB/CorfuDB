package org.corfudb.infrastructure.logreplication.replication.send;

import org.corfudb.infrastructure.logreplication.DataSender;
import org.corfudb.infrastructure.logreplication.replication.LogReplicationAckReader;
import org.corfudb.infrastructure.logreplication.replication.fsm.LogReplicationEvent;
import org.corfudb.infrastructure.logreplication.replication.fsm.LogReplicationEvent.LogReplicationEventType;
import org.corfudb.infrastructure.logreplication.replication.fsm.LogReplicationFSM;
import org.corfudb.infrastructure.logreplication.replication.send.logreader.ReadProcessor;
import org.corfudb.infrastructure.logreplication.replication.send.logreader.SnapshotReadMessage;
import org.corfudb.infrastructure.logreplication.replication.send.logreader.SnapshotReader;
import org.corfudb.runtime.CorfuRuntime;
import org.corfudb.runtime.LogReplication.LogReplicationEntryMetadataMsg;
import org.corfudb.runtime.LogReplication.LogReplicationEntryMsg;
import org.corfudb.runtime.LogReplication.LogReplicationEntryType;
import org.corfudb.runtime.LogReplication.LogReplicationMetadataResponseMsg;
import org.corfudb.runtime.view.AddressSpaceView;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.corfudb.protocols.CorfuProtocolCommon.getUuidMsg;
import static org.corfudb.protocols.service.CorfuProtocolLogReplication.getLrEntryAckMsg;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Wait for the acknowledgement of the end of a snapshot transfer (SnapshotSender#waitForSnapshotSyncAck).
 *
 * The sink is simulated by {@link FakeSink}: it answers after a short latency, and requests it does not answer in
 * time fail with a TimeoutException, as the router does when its request timeout elapses.
 */
public class SnapshotSenderAckWaitTest {

    private static final long BASE_SNAPSHOT = 100;
    private static final long TOPOLOGY_CONFIG_ID = 1;
    private static final long ATTEMPT_TIMEOUT_MS = 20;
    private static final long IDLE_BUDGET_MS = 700;
    private static final long DATA_IDLE_BUDGET_MS = 400;
    private static final UUID SYNC_ID = UUID.randomUUID();

    private final ScheduledExecutorService network = Executors.newScheduledThreadPool(2);
    private final List<LogReplicationEvent> fsmEvents = new CopyOnWriteArrayList<>();
    private final Queue<SnapshotReadMessage> reads = new ArrayDeque<>();

    private AddressSpaceView addressSpaceView;
    private FakeSink sink;
    private SnapshotSender sender;

    @Before
    public void setup() throws Exception {
        sink = new FakeSink();

        CorfuRuntime runtime = mock(CorfuRuntime.class);
        addressSpaceView = mock(AddressSpaceView.class);
        when(runtime.getAddressSpaceView()).thenReturn(addressSpaceView);
        when(addressSpaceView.getLogTail()).thenReturn(BASE_SNAPSHOT);

        LogReplicationFSM fsm = mock(LogReplicationFSM.class);
        when(fsm.getAckReader()).thenReturn(mock(LogReplicationAckReader.class));
        when(fsm.getTopologyConfigId()).thenReturn(TOPOLOGY_CONFIG_ID);
        doAnswer(invocation -> fsmEvents.add(invocation.getArgument(0))).when(fsm).input(any());

        SnapshotReader reader = mock(SnapshotReader.class);
        when(reader.read(any())).thenAnswer(invocation -> reads.remove());

        sender = new SnapshotSender(runtime, reader, sink, mock(ReadProcessor.class), 10, fsm);
        sender.snapshotEndAckAttemptTimeoutMs = ATTEMPT_TIMEOUT_MS;
        sender.snapshotEndAckIdleBudgetMs = IDLE_BUDGET_MS;
        sender.snapshotEndRetransmitPauseMs = 5;
        sender.snapshotDataAckIdleBudgetMs = DATA_IDLE_BUDGET_MS;

        // The buffer manager waits for ACKs up to this long, 5 seconds by default.
        setAckWaitTimeout(sender.getDataSenderBufferManager(), (int) ATTEMPT_TIMEOUT_MS);

        sender.reset();
    }

    // The timeout is private and has no setter: set it here rather than adding a production accessor for the test.
    @SuppressWarnings("PMD.AvoidAccessibilityAlteration")
    private static void setAckWaitTimeout(SenderBufferManager buffer, int timeoutMs) throws Exception {
        Field timeoutTimer = SenderBufferManager.class.getDeclaredField("timeoutTimer");
        timeoutTimer.setAccessible(true);
        timeoutTimer.setInt(buffer, timeoutMs);
    }

    @After
    public void tearDown() {
        network.shutdownNow();
    }

    // ---------------------------------------------------------------------------------------------------------
    // Snapshot transfer, driven like the FSM does: transmit() is re-entered until it completes or is cancelled.
    // ---------------------------------------------------------------------------------------------------------

    @Test
    public void endAckedInTimeTransferCompletesWithoutRetransmission() {
        queueReads(1);

        transmitUntilFinished();

        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SNAPSHOT_TRANSFER_COMPLETE);
        assertThat(sink.sent(LogReplicationEntryType.SNAPSHOT_END)).isEqualTo(1);
    }

    @Test
    public void endAckLostByRouterTimeoutEndIsRetransmittedAndTransferCompletes() {
        // The sink processes the end of the snapshot but its answer is lost: the router timed the request out. The
        // end marker used to be sent once, so this restarted the whole snapshot sync.
        sink.endResponsesLost = 1;
        queueReads(1);

        transmitUntilFinished();

        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SNAPSHOT_TRANSFER_COMPLETE);
        assertThat(sink.sent(LogReplicationEntryType.SNAPSHOT_END)).isEqualTo(2);
        assertThat(sink.errors).isEmpty();
    }

    @Test
    public void endAckLostSeveralTimesKeepsRetransmittingWithinTheBudget() {
        sink.endResponsesLost = 4;
        queueReads(1);

        transmitUntilFinished();

        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SNAPSHOT_TRANSFER_COMPLETE);
        assertThat(sink.sent(LogReplicationEntryType.SNAPSHOT_END)).isEqualTo(5);
    }

    @Test
    public void sinkNotAtTheEndYetNonFinalAckKeepsTheWaitGoing() {
        // The sink answers the end marker with how far it got instead of the transfer complete.
        sink.endResponsesNotFinal = 2;
        queueReads(1);

        transmitUntilFinished();

        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SNAPSHOT_TRANSFER_COMPLETE);
        assertThat(sink.sent(LogReplicationEntryType.SNAPSHOT_END)).isEqualTo(3);
    }

    @Test
    public void slowSinkThatKeepsAdvancingIsNotAbandonedEvenWhenTheWholeWaitExceedsTheBudget() {
        // Every message takes longer than a request timeout to process. The wait for the end of the snapshot is longer
        // than the budget, but the sink makes progress all along: no cancel, no new snapshot sync.
        sink.processingTimeMs = 350;
        queueReads(5);

        transmitUntilFinished();
        long waitedForTheEnd = System.currentTimeMillis() - sink.firstEndSentAt;

        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SNAPSHOT_TRANSFER_COMPLETE);
        assertThat(waitedForTheEnd).as("wait for the end of the transfer").isGreaterThan(IDLE_BUDGET_MS);
    }

    @Test
    public void sinkWithoutProgressIsAbandonedAfterTheIdleBudget() {
        sink.endUnresponsive = true;
        queueReads(1);

        long start = System.currentTimeMillis();
        transmitUntilFinished();
        long elapsed = System.currentTimeMillis() - start;

        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SYNC_CANCEL);
        assertThat(sink.errors).containsExactly(LogReplicationError.UNKNOWN);
        assertThat(elapsed).isGreaterThanOrEqualTo(IDLE_BUDGET_MS);
        assertThat(elapsed).isLessThan(IDLE_BUDGET_MS + 5_000);
    }

    @Test
    public void stalledSinkThatRecoversCompletesIfItAdvancesBeforeTheBudgetExpires() {
        // Nothing is processed for most of the budget, then the sink resumes.
        sink.stalledUntilMs = System.currentTimeMillis() + IDLE_BUDGET_MS / 2;
        queueReads(1);

        transmitUntilFinished();

        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SNAPSHOT_TRANSFER_COMPLETE);
    }

    @Test
    public void ackForADifferentSnapshotCancelsTheSync() {
        sink.wrongFinalAckSnapshot = BASE_SNAPSHOT + 7;
        queueReads(1);

        transmitUntilFinished();

        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SYNC_CANCEL);
    }

    @Test
    public void requestFailingForAnyOtherReasonCancelsTheSync() {
        sink.failEndWith = new IllegalStateException("channel closed");
        queueReads(1);

        transmitUntilFinished();

        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SYNC_CANCEL);
        assertThat(sink.sent(LogReplicationEntryType.SNAPSHOT_END)).isEqualTo(1);
    }

    @Test
    public void snapshotSyncStoppedWhileWaitingEndsWithoutCancelNorCompletion() throws Exception {
        sink.endUnresponsive = true;
        queueReads(1);
        network.schedule(() -> sender.stop(), 100, TimeUnit.MILLISECONDS);

        long start = System.currentTimeMillis();
        transmitUntilFinished();

        assertThat(System.currentTimeMillis() - start).isLessThan(IDLE_BUDGET_MS);
        assertThat(eventTypes()).isEmpty();

        // A step that still runs after the stop gives up what it was waiting for
        sender.transmit(SYNC_ID, false);
        assertThat(sender.snapshotSyncAck).isNull();
        assertThat(eventTypes()).isEmpty();
    }

    @Test
    public void noDataInTheLogEndIsAcknowledgedAndTransferCompletes() {
        when(addressSpaceView.getLogTail()).thenReturn(-1L);
        sender.reset();
        sink.snapshot = -1;
        sink.endResponsesLost = 1;

        transmitUntilFinished();

        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SNAPSHOT_TRANSFER_COMPLETE);
        assertThat(sink.sent(LogReplicationEntryType.SNAPSHOT_END)).isEqualTo(2);
    }

    @Test
    public void noDataInTheLogUnresponsiveSinkCancelsTheSync() {
        when(addressSpaceView.getLogTail()).thenReturn(-1L);
        sender.reset();
        sender.snapshotEndAckIdleBudgetMs = 100;
        sink.unresponsive = true;

        transmitUntilFinished();

        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SYNC_CANCEL);
    }

    @Test
    public void waitingForTheEndAckGivesTheThreadBackAfterEachStep() {
        // The thread belongs to a pool shared with other replication tasks: a wait of minutes must be many short ones
        sink.endUnresponsive = true;
        queueReads(1);
        sender.transmit(SYNC_ID, false);   // reads, sends START, data and END
        fsmEvents.clear();

        long start = System.currentTimeMillis();
        sender.transmit(SYNC_ID, false);
        long step = System.currentTimeMillis() - start;

        assertThat(step).isLessThan(IDLE_BUDGET_MS);
        assertThat(eventTypes()).isEmpty();
        assertThat(fsmEvents).extracting(LogReplicationEvent::getType)
                .containsExactly(LogReplicationEventType.SNAPSHOT_SYNC_CONTINUE);
    }

    @Test
    public void afterTheTransferCompletedFurtherTransmitCallsSendNothing() {
        queueReads(1);
        transmitUntilFinished();
        int sentBefore = sink.sent.size();

        sender.transmit(SYNC_ID, false);
        sender.transmit(SYNC_ID, false);

        assertThat(sink.sent.size()).isEqualTo(sentBefore);
        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SNAPSHOT_TRANSFER_COMPLETE);
    }

    @Test
    public void newSnapshotSyncForgetsTheWaitOfTheLastOne() {
        sink.endUnresponsive = true;
        queueReads(1);
        sender.transmit(SYNC_ID, false);
        sender.transmit(SYNC_ID, false);
        assertThat(sender.snapshotSyncAck).isNotNull();

        sender.reset();

        assertThat(sender.snapshotSyncAck).isNull();
    }

    // ---------------------------------------------------------------------------------------------------------
    // While the data is being sent: same rule as for the end, a sink whose ACKs do not advance is abandoned
    // ---------------------------------------------------------------------------------------------------------

    @Test
    public void dataPhaseSinkNeverAcknowledgesIsAbandonedAfterTheIdleBudget() {
        // A sink that does not answer (for instance, one that does not admit the snapshot sync) used to keep the
        // source retransmitting the same window forever.
        sink.unresponsive = true;
        queueReads(30);

        long start = System.currentTimeMillis();
        transmitUntilFinished();
        long elapsed = System.currentTimeMillis() - start;

        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SYNC_CANCEL);
        assertThat(sink.errors).containsExactly(LogReplicationError.UNKNOWN);
        assertThat(elapsed).isGreaterThanOrEqualTo(DATA_IDLE_BUDGET_MS);
        assertThat(elapsed).isLessThan(DATA_IDLE_BUDGET_MS + 5_000);
        assertThat(sink.sent(LogReplicationEntryType.SNAPSHOT_END)).isZero();
    }

    @Test
    public void dataPhaseSlowSinkThatKeepsAdvancingIsNotAbandoned() {
        // The whole transfer takes longer than the budget, but every message is acknowledged in less than it.
        sink.processingTimeMs = 100;
        queueReads(12);

        long start = System.currentTimeMillis();
        transmitUntilFinished();

        assertThat(System.currentTimeMillis() - start).as("transfer time").isGreaterThan(DATA_IDLE_BUDGET_MS);
        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SNAPSHOT_TRANSFER_COMPLETE);
        assertThat(sink.errors).isEmpty();
    }

    @Test
    public void dataPhaseStalledSinkThatRecoversCompletesIfItAdvancesBeforeTheBudgetExpires() {
        sink.stalledUntilMs = System.currentTimeMillis() + DATA_IDLE_BUDGET_MS / 2;
        queueReads(3);

        transmitUntilFinished();

        assertThat(eventTypes()).containsExactly(LogReplicationEventType.SNAPSHOT_TRANSFER_COMPLETE);
    }

    @Test
    public void dataPhaseStoppedSnapshotSyncIsNotCancelledAgain() throws Exception {
        sink.unresponsive = true;
        queueReads(30);
        sender.transmit(SYNC_ID, false);
        Thread.sleep(DATA_IDLE_BUDGET_MS + 100);
        sender.stop();
        fsmEvents.clear();

        sender.transmit(SYNC_ID, false);

        assertThat(fsmEvents).isEmpty();
        assertThat(sink.errors).isEmpty();
    }

    @Test
    public void dataPhaseNewSnapshotSyncStartsTheIdleClockAgain() throws Exception {
        sink.unresponsive = true;
        queueReads(30);
        sender.transmit(SYNC_ID, false);
        Thread.sleep(DATA_IDLE_BUDGET_MS + 100);
        assertThat(sender.isDataAckStalled(SYNC_ID)).isTrue();

        sender.reset();
        sender.getDataSenderBufferManager().sendWithBuffering(message(LogReplicationEntryType.SNAPSHOT_START));

        assertThat(sender.isDataAckStalled(SYNC_ID)).isFalse();
        Thread.sleep(DATA_IDLE_BUDGET_MS + 100);
        assertThat(sender.isDataAckStalled(SYNC_ID)).isTrue();
    }

    @Test
    public void dataPhaseTimeWithNothingToWaitForDoesNotCount() throws Exception {
        // The source can take long to read the next batch: nothing is waiting for the sink then
        sender.snapshotDataAckIdleBudgetMs = 100;
        sender.getDataSenderBufferManager().sendWithBuffering(message(LogReplicationEntryType.SNAPSHOT_START));
        assertThat(sender.isDataAckStalled(SYNC_ID)).isFalse();     // starts the clock
        Thread.sleep(150);
        assertThat(sender.isDataAckStalled(SYNC_ID)).isTrue();      // waiting for 150 ms

        sender.getDataSenderBufferManager().reset(-1);              // everything acknowledged
        assertThat(sender.isDataAckStalled(SYNC_ID)).isFalse();
        sender.getDataSenderBufferManager().sendWithBuffering(message(LogReplicationEntryType.SNAPSHOT_MESSAGE));
        assertThat(sender.isDataAckStalled(SYNC_ID)).isFalse();     // the clock restarted with the new message
    }

    // ---------------------------------------------------------------------------------------------------------
    // Configuration
    // ---------------------------------------------------------------------------------------------------------

    @Test
    public void idleBudgetsDefaultToFiveMinutes() {
        sender.readIdleBudgets(new Properties());

        assertThat(sender.snapshotEndAckIdleBudgetMs).isEqualTo(5 * 60 * 1000L);
        assertThat(sender.snapshotDataAckIdleBudgetMs).isEqualTo(5 * 60 * 1000L);
    }

    @Test
    public void idleBudgetsAreReadFromTheConfig() {
        Properties props = new Properties();
        props.setProperty("snapshot_end_ack_idle_budget_ms", " 1234 ");
        props.setProperty("snapshot_data_ack_idle_budget_ms", "5678");

        sender.readIdleBudgets(props);

        assertThat(sender.snapshotEndAckIdleBudgetMs).isEqualTo(1234);
        assertThat(sender.snapshotDataAckIdleBudgetMs).isEqualTo(5678);
    }

    @Test
    public void idleBudgetsInvalidValuesFallBackToTheDefault() {
        Properties props = new Properties();
        props.setProperty("snapshot_end_ack_idle_budget_ms", "soon");
        props.setProperty("snapshot_data_ack_idle_budget_ms", "0");

        sender.readIdleBudgets(props);

        assertThat(sender.snapshotEndAckIdleBudgetMs).isEqualTo(5 * 60 * 1000L);
        assertThat(sender.snapshotDataAckIdleBudgetMs).isEqualTo(5 * 60 * 1000L);

        props.setProperty("snapshot_end_ack_idle_budget_ms", "-5");
        sender.readIdleBudgets(props);
        assertThat(sender.snapshotEndAckIdleBudgetMs).isEqualTo(5 * 60 * 1000L);
    }

    // ---------------------------------------------------------------------------------------------------------
    // Direct use of the wait
    // ---------------------------------------------------------------------------------------------------------

    @Test
    public void waitStoppedBeforeStartingThrowsCancellation() {
        primeStartDataEnd();
        sender.stop();

        assertThatThrownBy(() -> awaitSnapshotSyncAck()).isInstanceOf(CancellationException.class);
    }

    @Test
    public void waitNoProgressThrowsTimeoutWithoutStackTraceNoise() {
        sink.unresponsive = true;
        sender.snapshotEndAckIdleBudgetMs = 100;
        primeStartDataEnd();

        assertThatThrownBy(() -> awaitSnapshotSyncAck())
                .isInstanceOf(TimeoutException.class)
                .hasMessageContaining("No progress");
    }

    @Test
    public void waitReturnsTheAckThatConfirmsTheTransfer() throws Exception {
        primeStartDataEnd();

        LogReplicationEntryMsg ack = awaitSnapshotSyncAck();

        assertThat(ack.getMetadata().getEntryType()).isEqualTo(LogReplicationEntryType.SNAPSHOT_TRANSFER_COMPLETE);
        assertThat(ack.getMetadata().getSnapshotTimestamp()).isEqualTo(BASE_SNAPSHOT);
    }

    // ---------------------------------------------------------------------------------------------------------
    // SenderBufferManager
    // ---------------------------------------------------------------------------------------------------------

    @Test
    public void bufferManagerLastSentSequenceNumberIsTheEndMarkers() {
        primeStartDataEnd();

        // START takes -1, the data message 0 and the end marker 1.
        assertThat(sender.getDataSenderBufferManager().getLastSentSequenceNumber()).isEqualTo(1);
    }

    // ---------------------------------------------------------------------------------------------------------
    // helpers
    // ---------------------------------------------------------------------------------------------------------

    /** Steps of the wait for the transfer complete ACK, as repeated by the FSM, until it ends. */
    private LogReplicationEntryMsg awaitSnapshotSyncAck() throws Exception {
        sender.startWaitingForSnapshotSyncAck();
        while (true) {
            LogReplicationEntryMsg ack = sender.pollSnapshotSyncAck(SYNC_ID);
            if (ack != null) {
                return ack;
            }
        }
    }

    private void queueReads(int dataMessages) {
        for (int i = 0; i < dataMessages; i++) {
            reads.add(new SnapshotReadMessage(Collections.singletonList(message(LogReplicationEntryType.SNAPSHOT_MESSAGE)),
                    false));
        }
        reads.add(new SnapshotReadMessage(Collections.emptyList(), true));
    }

    /** Re-enter transmit as the FSM does when the batch is over, until the sender completed or cancelled. */
    private void transmitUntilFinished() {
        long deadline = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < deadline) {
            sender.transmit(SYNC_ID, false);
            boolean finished = fsmEvents.stream().anyMatch(e ->
                    e.getType() == LogReplicationEventType.SNAPSHOT_TRANSFER_COMPLETE
                            || e.getType() == LogReplicationEventType.SYNC_CANCEL);
            if (finished || sender.getStopSnapshotSync().get()) {
                return;
            }
        }
        throw new AssertionError("Snapshot sync did not finish: " + eventTypes());
    }

    private List<LogReplicationEventType> eventTypes() {
        return fsmEvents.stream().map(LogReplicationEvent::getType)
                .filter(t -> t != LogReplicationEventType.SNAPSHOT_SYNC_CONTINUE)
                .collect(Collectors.toList());
    }

    /** START, one data message and END handed to the buffer manager, END's future being the one waited on. */
    private void primeStartDataEnd() {
        SenderBufferManager buffer = sender.getDataSenderBufferManager();
        buffer.sendWithBuffering(message(LogReplicationEntryType.SNAPSHOT_START));
        buffer.sendWithBuffering(message(LogReplicationEntryType.SNAPSHOT_MESSAGE));
        sender.snapshotSyncAck = buffer.sendWithBuffering(message(LogReplicationEntryType.SNAPSHOT_END));
    }

    private static LogReplicationEntryMsg message(LogReplicationEntryType type) {
        return getLrEntryAckMsg(LogReplicationEntryMetadataMsg.newBuilder()
                .setEntryType(type)
                .setTopologyConfigID(TOPOLOGY_CONFIG_ID)
                .setSyncRequestId(getUuidMsg(SYNC_ID))
                .setTimestamp(-1)
                .setPreviousTimestamp(-1)
                .setSnapshotTimestamp(BASE_SNAPSHOT)
                .setSnapshotSyncSeqNum(-1)
                .build());
    }

    /**
     * Receiver of the snapshot. Messages are processed in order, one every {@code processingTimeMs}. Whatever the
     * receiver does not answer within {@code ROUTER_TIMEOUT_MS} fails with a TimeoutException, like in the router.
     */
    private class FakeSink implements DataSender {
        private static final long LATENCY_MS = 2;
        private static final long ROUTER_TIMEOUT_MS = 40;

        final List<LogReplicationEntryMsg> sent = new CopyOnWriteArrayList<>();
        final List<LogReplicationError> errors = new CopyOnWriteArrayList<>();

        volatile boolean unresponsive;
        volatile boolean endUnresponsive;
        volatile long processingTimeMs;
        volatile long stalledUntilMs;
        volatile int endResponsesLost;
        volatile int endResponsesNotFinal;
        volatile long snapshot = BASE_SNAPSHOT;
        volatile Long wrongFinalAckSnapshot;
        volatile RuntimeException failEndWith;

        private final AtomicLong processed = new AtomicLong(-1);
        private final AtomicLong lastProcessedAt = new AtomicLong(0);
        private volatile long endSeq = Long.MAX_VALUE;
        volatile long firstEndSentAt;

        int sent(LogReplicationEntryType type) {
            return (int) sent.stream().filter(m -> m.getMetadata().getEntryType() == type).count();
        }

        @Override
        public CompletableFuture<LogReplicationEntryMsg> send(LogReplicationEntryMsg message) {
            sent.add(message);
            LogReplicationEntryMetadataMsg metadata = message.getMetadata();
            LogReplicationEntryType type = metadata.getEntryType();
            long seq = metadata.getSnapshotSyncSeqNum();

            if (type == LogReplicationEntryType.SNAPSHOT_START) {
                // Never answered
                return lost();
            }
            if (type == LogReplicationEntryType.SNAPSHOT_END) {
                if (firstEndSentAt == 0) {
                    firstEndSentAt = System.currentTimeMillis();
                }
                endSeq = seq;
                if (failEndWith != null) {
                    return failed(failEndWith, LATENCY_MS);
                }
            }
            if (unresponsive || (endUnresponsive && type == LogReplicationEntryType.SNAPSHOT_END)
                    || System.currentTimeMillis() < stalledUntilMs) {
                return lost();
            }

            // In-order, and not faster than the processing time
            long now = System.currentTimeMillis();
            if (seq == processed.get() + 1 && now - lastProcessedAt.get() >= processingTimeMs) {
                processed.set(seq);
                lastProcessedAt.set(now);
            }
            if (seq > processed.get()) {
                return lost();
            }

            if (type == LogReplicationEntryType.SNAPSHOT_END) {
                if (endResponsesLost > 0) {
                    endResponsesLost--;
                    return lost();
                }
                if (endResponsesNotFinal > 0) {
                    endResponsesNotFinal--;
                    return answer(ack(Math.max(seq - 1, -1), LogReplicationEntryType.SNAPSHOT_REPLICATED, snapshot));
                }
                return answer(ack(seq, LogReplicationEntryType.SNAPSHOT_TRANSFER_COMPLETE,
                        wrongFinalAckSnapshot != null ? wrongFinalAckSnapshot : snapshot));
            }
            return answer(ack(processed.get(), LogReplicationEntryType.SNAPSHOT_REPLICATED, snapshot));
        }

        private LogReplicationEntryMsg ack(long seq, LogReplicationEntryType type, long snapshot) {
            return getLrEntryAckMsg(LogReplicationEntryMetadataMsg.newBuilder()
                    .setEntryType(type)
                    .setTopologyConfigID(TOPOLOGY_CONFIG_ID)
                    .setSyncRequestId(getUuidMsg(SYNC_ID))
                    .setTimestamp(-1)
                    .setPreviousTimestamp(-1)
                    .setSnapshotTimestamp(snapshot)
                    .setSnapshotSyncSeqNum(seq)
                    .build());
        }

        private CompletableFuture<LogReplicationEntryMsg> answer(LogReplicationEntryMsg ack) {
            CompletableFuture<LogReplicationEntryMsg> future = new CompletableFuture<>();
            network.schedule(() -> future.complete(ack), LATENCY_MS, TimeUnit.MILLISECONDS);
            return future;
        }

        private CompletableFuture<LogReplicationEntryMsg> lost() {
            return failed(null, ROUTER_TIMEOUT_MS);
        }

        private CompletableFuture<LogReplicationEntryMsg> failed(Throwable cause, long afterMs) {
            CompletableFuture<LogReplicationEntryMsg> future = new CompletableFuture<>();
            network.schedule(() -> future.completeExceptionally(
                    cause == null ? new TimeoutException("request timed out") : cause), afterMs, TimeUnit.MILLISECONDS);
            return future;
        }

        @Override
        public CompletableFuture<LogReplicationEntryMsg> send(List<LogReplicationEntryMsg> messages) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<LogReplicationMetadataResponseMsg> sendMetadataRequest() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void onError(LogReplicationError error) {
            errors.add(error);
        }
    }
}
