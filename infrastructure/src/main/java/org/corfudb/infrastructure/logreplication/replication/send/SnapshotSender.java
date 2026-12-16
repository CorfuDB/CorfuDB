package org.corfudb.infrastructure.logreplication.replication.send;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.TextFormat;
import io.micrometer.core.instrument.Tag;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.corfudb.common.metrics.micrometer.MeterRegistryProvider;
import org.corfudb.common.util.ObservableValue;
import org.corfudb.infrastructure.logreplication.DataSender;
import org.corfudb.infrastructure.logreplication.replication.fsm.LogReplicationEvent;
import org.corfudb.infrastructure.logreplication.replication.fsm.LogReplicationEvent.LogReplicationEventType;
import org.corfudb.infrastructure.logreplication.replication.fsm.LogReplicationFSM;
import org.corfudb.infrastructure.logreplication.replication.send.logreader.ReadProcessor;
import org.corfudb.infrastructure.logreplication.replication.send.logreader.SnapshotReadMessage;
import org.corfudb.infrastructure.logreplication.replication.send.logreader.SnapshotReader;
import org.corfudb.runtime.CorfuRuntime;
import org.corfudb.runtime.LogReplication;
import org.corfudb.runtime.LogReplication.LogReplicationEntryMsg;
import org.corfudb.runtime.LogReplication.LogReplicationEntryType;
import org.corfudb.runtime.exceptions.TrimmedException;
import org.corfudb.runtime.view.Address;

import java.io.File;
import java.io.FileReader;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.corfudb.infrastructure.logreplication.LogReplicationConfig.DEFAULT_MAX_NUM_MSG_PER_BATCH;
import static org.corfudb.infrastructure.logreplication.LogReplicationConfig.DEFAULT_SNAPSHOT_DATA_ACK_IDLE_BUDGET_MS;
import static org.corfudb.infrastructure.logreplication.LogReplicationConfig.DEFAULT_SNAPSHOT_END_ACK_IDLE_BUDGET_MS;
import static org.corfudb.infrastructure.logreplication.LogReplicationConfig.DEFAULT_TIMEOUT_MS;
import static org.corfudb.infrastructure.logreplication.LogReplicationConfig.readPositiveLong;
import static org.corfudb.protocols.CorfuProtocolCommon.getUuidMsg;
import static org.corfudb.protocols.service.CorfuProtocolLogReplication.getLrEntryAckMsg;

/**
 * This class is responsible of transmitting a consistent view of the data at a given timestamp,
 * i.e, reading and sending a snapshot of the data for the requested streams.
 * <p>
 * It reads log entries from the data-store through the SnapshotReader, and hands it to the
 * DataSender (the application specific callback for sending data to the remote cluster).
 * <p>
 * The SnapshotReader has a default implementation based on reads at the stream layer
 * (no serialization/deserialization) required.
 * <p>
 * DataSender is implemented by the application, as communication channels between sites are out of the scope
 * of CorfuDB.
 */
@Slf4j
public class SnapshotSender {

    private CorfuRuntime runtime;
    private SnapshotReader snapshotReader;
    @Getter
    private SenderBufferManager dataSenderBufferManager;
    private LogReplicationFSM fsm;

    @Getter
    private long baseSnapshotTimestamp;

    // The max number of message can be sent over in burst for a snapshot cycle.
    private final int maxNumSnapshotMsgPerBatch;

    // This flag will indicate the start of a snapshot sync, so start snapshot marker is sent once.
    private boolean startSnapshotSync = true;

    @Getter
    @VisibleForTesting
    // For testing purposes, used to count the number of messages sent in order to interrupt snapshot sync
    private ObservableValue observedCounter = new ObservableValue(0);

    private final Optional<AtomicLong> messageCounter;

    @Getter
    @VisibleForTesting
    private volatile AtomicBoolean stopSnapshotSync = new AtomicBoolean(false);

    private boolean snapshotCompleted = false;  // Flag indicating the snapshot sync is completed

    // ACK future of the SNAPSHOT_END message currently being waited for. Package-private for tests.
    @VisibleForTesting
    CompletableFuture<LogReplicationEntryMsg> snapshotSyncAck;

    // Time without any progress of the sink's acknowledged sequence number after which the wait for the end of the
    // snapshot transfer is abandoned. Package-private (not final) so tests can shorten it.
    @VisibleForTesting
    long snapshotEndAckIdleBudgetMs = DEFAULT_SNAPSHOT_END_ACK_IDLE_BUDGET_MS;

    // Same, while the data of the snapshot is being sent. Package-private (not final) so tests can shorten it.
    @VisibleForTesting
    long snapshotDataAckIdleBudgetMs = DEFAULT_SNAPSHOT_DATA_ACK_IDLE_BUDGET_MS;

    // Progress of the sink's acknowledged sequence number while the data is being sent: the highest number seen
    // and when it last advanced (or when there was last nothing to wait for), -1 if not started.
    private volatile long dataAckProgressSeqNum = Address.NON_ADDRESS;
    private volatile long dataAckLastProgressMs = -1;

    // Time to wait for a single ACK before retransmitting. Package-private (not final) so tests can shorten it.
    @VisibleForTesting
    long snapshotEndAckAttemptTimeoutMs = DEFAULT_TIMEOUT_MS;

    // Pause between retransmissions while the sink reports that it has not reached the end marker yet.
    // Package-private (not final) so tests can shorten it.
    @VisibleForTesting
    long snapshotEndRetransmitPauseMs = 1000;

    // State of the wait for the ACK of the end of the snapshot transfer, null when not waiting.
    private volatile EndAckWait endAckWait;

    public SnapshotSender(CorfuRuntime runtime, SnapshotReader snapshotReader, DataSender dataSender,
                          ReadProcessor readProcessor, int snapshotSyncBatchSize, LogReplicationFSM fsm) {
        this.runtime = runtime;
        this.snapshotReader = snapshotReader;
        this.fsm = fsm;
        this.maxNumSnapshotMsgPerBatch = snapshotSyncBatchSize <= 0 ? DEFAULT_MAX_NUM_MSG_PER_BATCH : snapshotSyncBatchSize;
        this.dataSenderBufferManager = new SnapshotSenderBufferManager(dataSender, fsm.getAckReader());
        this.messageCounter = MeterRegistryProvider.getInstance().map(registry ->
                registry.gauge("logreplication.messages",
                        ImmutableList.of(Tag.of("replication.type", "snapshot")),
                        new AtomicLong(0)));
        readConfig();
    }

    /**
     * Read the idle budgets from the replication config file. A missing file or key gives the defaults, and so does
     * an invalid value (reported), it must never prevent the sender from starting.
     */
    private void readConfig() {
        File configFile = new File(SenderBufferManager.config_file);
        if (!configFile.exists()) {
            return;
        }
        try (FileReader reader = new FileReader(configFile)) {
            Properties props = new Properties();
            props.load(reader);
            readIdleBudgets(props);
        } catch (Exception e) {
            log.warn("Using the default snapshot sync ACK idle budgets, could not read {}, cause={}",
                    SenderBufferManager.config_file, e.getMessage());
        }
    }

    @VisibleForTesting
    void readIdleBudgets(Properties props) {
        snapshotEndAckIdleBudgetMs = readPositiveLong(props, "snapshot_end_ack_idle_budget_ms",
                DEFAULT_SNAPSHOT_END_ACK_IDLE_BUDGET_MS);
        snapshotDataAckIdleBudgetMs = readPositiveLong(props, "snapshot_data_ack_idle_budget_ms",
                DEFAULT_SNAPSHOT_DATA_ACK_IDLE_BUDGET_MS);
        log.info("Snapshot sync ACK idle budgets :: end={} ms, data={} ms", snapshotEndAckIdleBudgetMs,
                snapshotDataAckIdleBudgetMs);
    }

    /**
     * Initiate Snapshot Sync, this entails reading and sending data for a given snapshot.
     *
     * @param snapshotSyncEventId identifier of the event that initiated the snapshot sync
     */
    public void transmit(UUID snapshotSyncEventId, boolean forcedSnapshotSync) {
        if (snapshotCompleted && endAckWait == null) {
            // Since FSM is a perpetually running machine, InSnapshotSync.onEntry() is called even when an incoming
            // event is ignored for any reason.
            // This translates to transmit() being called even if the data has been successfully transferred. So we check
            // the flag and return immediately to avoid sending any un-required data
            log.info("The snapshot sync data for {} has already been sent to remote.", snapshotSyncEventId);
            return;
        }

        if (endAckWait != null) {
            // All the data was sent, waiting for the sink to acknowledge it
            waitForTransferComplete(snapshotSyncEventId, forcedSnapshotSync);
            return;
        }

        log.info("Running snapshot sync for {} on baseSnapshot {}", snapshotSyncEventId,
                baseSnapshotTimestamp);

        boolean cancel = false;     // Flag indicating snapshot sync needs to be canceled
        int messagesSent = 0;       // Limit the number of messages to maxNumSnapshotMsgPerBatch. The reason we need to limit
        // is because by design several state machines can share the same thread pool,
        // therefore, we need to hand the thread for other workers to execute.
        SnapshotReadMessage snapshotReadMessage;

        // Skip if no data is present in the log
        if (Address.isAddress(baseSnapshotTimestamp)) {
            // Read and Send Batch Size messages, unless snapshot is completed before (endRead)
            // or snapshot sync is stopped
            dataSenderBufferManager.resend();

            if (!stopSnapshotSync.get() && isDataAckStalled(snapshotSyncEventId)) {
                snapshotSyncCancel(snapshotSyncEventId, LogReplicationError.UNKNOWN, forcedSnapshotSync);
                return;
            }

            while (messagesSent < maxNumSnapshotMsgPerBatch && !dataSenderBufferManager.getPendingMessages().isFull() &&
                    !snapshotCompleted && !stopSnapshotSync.get()) {

                try {
                    snapshotReadMessage = snapshotReader.read(snapshotSyncEventId);
                    snapshotCompleted = snapshotReadMessage.isEndRead();
                    // Data Transformation / Processing
                    // readProcessor.process(snapshotReadMessage.getMessages())
                } catch (TrimmedException te) {
                    log.warn("Cancel snapshot sync due to trimmed exception.", te);
                    dataSenderBufferManager.reset(Address.NON_ADDRESS);
                    snapshotSyncCancel(snapshotSyncEventId, LogReplicationError.TRIM_SNAPSHOT_SYNC, forcedSnapshotSync);
                    cancel = true;
                    break;
                } catch (Exception e) {
                    log.error("Caught exception during snapshot sync", e);
                    snapshotSyncCancel(snapshotSyncEventId, LogReplicationError.UNKNOWN, forcedSnapshotSync);
                    cancel = true;
                    break;
                }

                messagesSent += processReads(snapshotReadMessage.getMessages(), snapshotSyncEventId, snapshotCompleted);
                final long messagesSentSnapshot = messagesSent;
                messageCounter.ifPresent(counter -> counter.addAndGet(messagesSentSnapshot));
                observedCounter.setValue(messagesSent);
            }

            if (snapshotCompleted) {
                // Wait for the ACK of the last sent message
                startWaitingForSnapshotSyncAck();
                waitForTransferComplete(snapshotSyncEventId, forcedSnapshotSync);
            } else if (!cancel && !stopSnapshotSync.get()) {
                // Maximum number of batch messages sent. This snapshot sync needs to continue.

                // Snapshot Sync is not performed in a single run, as for the case of multi-cluster replication
                // the shared thread pool could be lower than the number of sites, so we assign resources in
                // a round robin fashion.
                log.trace("Snapshot sync continue for {} on timestamp {}", snapshotSyncEventId, baseSnapshotTimestamp);
                fsm.input(new LogReplicationEvent(LogReplicationEventType.SNAPSHOT_SYNC_CONTINUE,
                        new LogReplicationEventMetadata(snapshotSyncEventId)));
            }
        } else {
            log.info("Snapshot sync completed for {} as there is no data in the log.", snapshotSyncEventId);

            try {
                dataSenderBufferManager.sendWithBuffering(getSnapshotSyncStartMarker(snapshotSyncEventId));
                snapshotSyncAck = dataSenderBufferManager.sendWithBuffering(getSnapshotSyncEndMarker(snapshotSyncEventId));
                snapshotCompleted = true;
                startWaitingForSnapshotSyncAck();
            } catch (Exception e) {
                log.warn("Caught exception while sending data to sink.", e);
                snapshotSyncCancel(snapshotSyncEventId, LogReplicationError.UNKNOWN, forcedSnapshotSync);
                return;
            }
            waitForTransferComplete(snapshotSyncEventId, forcedSnapshotSync);
        }
    }

    /**
     * While the data of the snapshot is sent, the sink is considered stalled when messages are waiting to be
     * acknowledged and its acknowledged sequence number has not advanced for {@link #snapshotDataAckIdleBudgetMs}.
     * Time during which nothing is waiting for an ACK does not count. A sink that is slow but advancing is never
     * considered stalled.
     *
     * @return true if the attempt should be abandoned
     */
    @VisibleForTesting
    boolean isDataAckStalled(UUID snapshotSyncEventId) {
        final long now = System.currentTimeMillis();
        final long highestAck = dataSenderBufferManager.maxAckTimestamp;

        if (dataAckLastProgressMs < 0 || highestAck > dataAckProgressSeqNum
                || dataSenderBufferManager.getPendingMessages().isEmpty()) {
            dataAckProgressSeqNum = Math.max(dataAckProgressSeqNum, highestAck);
            dataAckLastProgressMs = now;
            return false;
        }

        if (now - dataAckLastProgressMs < snapshotDataAckIdleBudgetMs) {
            return false;
        }

        log.warn("Snapshot sync {} on base snapshot {} abandoned. No progress acknowledged by the sink for {} ms " +
                        "while sending data, highest sequence number acknowledged={}, last sent={}",
                snapshotSyncEventId, baseSnapshotTimestamp, snapshotDataAckIdleBudgetMs, highestAck,
                dataSenderBufferManager.getLastSentSequenceNumber());
        return true;
    }

    /**
     * One step of the wait for the sink to acknowledge the transfer: completes the transfer, cancels the snapshot
     * sync, or gives the thread back and continues later.
     */
    private void waitForTransferComplete(UUID snapshotSyncEventId, boolean forcedSnapshotSync) {
        try {
            LogReplicationEntryMsg ack = pollSnapshotSyncAck(snapshotSyncEventId);
            if (ack != null) {
                endAckWait = null;
                // Snapshot Sync Transfer Completed
                log.info("Snapshot sync transfer completed for {} on timestamp={}, ack={}", snapshotSyncEventId,
                        baseSnapshotTimestamp, TextFormat.shortDebugString(ack.getMetadata()));
                snapshotSyncAck = null;
                snapshotSyncTransferComplete(snapshotSyncEventId, forcedSnapshotSync);
            } else {
                // Not acknowledged yet: let other tasks and events run in between, and come back.
                fsm.input(new LogReplicationEvent(LogReplicationEventType.SNAPSHOT_SYNC_CONTINUE,
                        new LogReplicationEventMetadata(snapshotSyncEventId)));
            }
        } catch (CancellationException ce) {
            // The snapshot sync was stopped (cancelled or replaced), whoever stopped it moves the FSM on.
            log.info("Snapshot sync {} stopped while waiting for its transfer to be acknowledged",
                    snapshotSyncEventId);
            endAckWait = null;
            snapshotSyncAck = null;
        } catch (Exception e) {
            logSnapshotAckFailure(snapshotSyncEventId, e);
            endAckWait = null;
            snapshotSyncCancel(snapshotSyncEventId, LogReplicationError.UNKNOWN, forcedSnapshotSync);
            snapshotSyncAck = null;
        }
    }

    @VisibleForTesting
    void startWaitingForSnapshotSyncAck() {
        endAckWait = new EndAckWait(dataSenderBufferManager.getLastSentSequenceNumber(),
                dataSenderBufferManager.maxAckTimestamp);
    }

    /**
     * Wait for the sink to acknowledge that it has received the whole snapshot (SNAPSHOT_END), for up to one request
     * timeout, retransmitting what is not acknowledged.
     *
     * A slow sink can take longer than a single request timeout to get through the last messages, and the router
     * drops a request, and with it a late ACK, once it times out. So instead of giving up at the first timeout, the
     * pending messages (including the end marker) are retransmitted until the sink either confirms the transfer or
     * stops making progress: the sink answers every message, even a duplicate, with the sequence number it has
     * processed so far, and the wait is abandoned only after {@link #snapshotEndAckIdleBudgetMs} without that
     * number advancing. A sink that is slow but advancing is never abandoned.
     *
     * @param snapshotSyncEventId identifier of the snapshot sync, used for logging
     * @return the ACK confirming the transfer, null if the sink has not confirmed it yet
     * @throws TimeoutException      the sink made no progress within the idle budget
     * @throws CancellationException the snapshot sync was stopped while waiting
     * @throws Exception             the sink acknowledged another snapshot, or sending failed
     */
    @VisibleForTesting
    LogReplicationEntryMsg pollSnapshotSyncAck(UUID snapshotSyncEventId) throws Exception {
        final EndAckWait wait = endAckWait;

        if (stopSnapshotSync.get()) {
            throw new CancellationException("Snapshot sync " + snapshotSyncEventId + " stopped");
        }
        if (System.currentTimeMillis() - wait.lastProgressMs >= snapshotEndAckIdleBudgetMs) {
            throw new TimeoutException(String.format("No progress acknowledged by the sink for %d ms, " +
                    "highest sequence number acknowledged=%d, end marker=%d", snapshotEndAckIdleBudgetMs,
                    wait.highestSeqNum, wait.endSeqNum));
        }

        boolean sinkBehind = false;
        try {
            LogReplicationEntryMsg ack = snapshotSyncAck.get(snapshotEndAckAttemptTimeoutMs, TimeUnit.MILLISECONDS);
            if (isEndOfTransferAck(ack)) {
                return validateEndOfTransferAck(ack);
            }
            // The sink has not processed the end marker yet. Its ACK tells how far it got.
            wait.highestSeqNum = Math.max(wait.highestSeqNum, ack.getMetadata().getSnapshotSyncSeqNum());
            sinkBehind = true;
        } catch (TimeoutException te) {
            log.debug("Timed out waiting for the ACK of the end of snapshot sync {}", snapshotSyncEventId);
        } catch (ExecutionException ee) {
            // The router fails a request that exceeded its own timeout. Retransmit as for any other timeout.
            if (!(ee.getCause() instanceof TimeoutException)) {
                throw ee;
            }
            log.debug("Request for the end of snapshot sync {} timed out", snapshotSyncEventId);
        }

        if (sinkBehind) {
            // Do not flood a sink that answers immediately but is still working through earlier messages.
            TimeUnit.MILLISECONDS.sleep(snapshotEndRetransmitPauseMs);
        }

        // Retransmit everything that is not acknowledged yet, the end marker included. This registers a new
        // request, and therefore a new future, for each retransmitted message.
        LogReplicationEntryMsg ack = dataSenderBufferManager.resend(true);
        if (ack != null && isEndOfTransferAck(ack)) {
            return validateEndOfTransferAck(ack);
        }
        wait.highestSeqNum = Math.max(wait.highestSeqNum, dataSenderBufferManager.maxAckTimestamp);
        if (wait.highestSeqNum > wait.progressSeqNum) {
            // The sink got through more messages, so it is slow but alive: restart the idle clock.
            wait.progressSeqNum = wait.highestSeqNum;
            wait.lastProgressMs = System.currentTimeMillis();
        }

        CompletableFuture<LogReplicationEntryMsg> resent =
                dataSenderBufferManager.getPendingCompletableFutureForAcks().get(wait.endSeqNum);
        if (resent != null) {
            snapshotSyncAck = resent;
        } else {
            // Only acknowledged messages are removed, and that would have been the end of transfer ACK above.
            log.warn("No pending request for the end of snapshot sync {} (sequence number {})",
                    snapshotSyncEventId, wait.endSeqNum);
            TimeUnit.MILLISECONDS.sleep(snapshotEndRetransmitPauseMs);
        }
        return null;
    }

    private static boolean isEndOfTransferAck(LogReplicationEntryMsg ack) {
        return ack.getMetadata().getEntryType().equals(LogReplicationEntryType.SNAPSHOT_TRANSFER_COMPLETE);
    }

    /**
     * An ACK confirming the end of a transfer is only valid for the snapshot that is being sent.
     */
    private LogReplicationEntryMsg validateEndOfTransferAck(LogReplicationEntryMsg ack) throws Exception {
        if (ack.getMetadata().getSnapshotTimestamp() != baseSnapshotTimestamp) {
            log.warn("Expected ack for {}, but received for a different snapshot {}", baseSnapshotTimestamp,
                    ack.getMetadata());
            throw new Exception("Wrong base snapshot ack");
        }
        return ack;
    }

    private void logSnapshotAckFailure(UUID snapshotSyncEventId, Exception e) {
        if (e instanceof TimeoutException) {
            // Not a defect, the sink is unresponsive: a stack trace adds nothing.
            log.error("Snapshot sync {} on base snapshot {} abandoned. {}", snapshotSyncEventId,
                    baseSnapshotTimestamp, e.getMessage());
            return;
        }
        log.error("Exception caught while blocking on snapshot sync {}, ack for {}",
                snapshotSyncEventId, baseSnapshotTimestamp, e);
        if (snapshotSyncAck != null && snapshotSyncAck.isCompletedExceptionally()) {
            log.error("Snapshot Sync completed exceptionally", e);
        }
    }

    private int processReads(List<LogReplicationEntryMsg> logReplicationEntries,
                             UUID snapshotSyncEventId,
                             boolean completed) {
        int numMessages = 0;

        // If we are starting a snapshot sync, send a start marker.
        if (startSnapshotSync) {
            dataSenderBufferManager.sendWithBuffering(getSnapshotSyncStartMarker(snapshotSyncEventId));
            startSnapshotSync = false;
            numMessages++;
        }

        if (MeterRegistryProvider.getInstance().isPresent()) {
            dataSenderBufferManager.sendWithBuffering(logReplicationEntries,
                    "logreplication.sender.duration.nanoseconds",
                    Tag.of("replication.type", "snapshot"));
        } else {
            dataSenderBufferManager.sendWithBuffering(logReplicationEntries);
        }

        // If Snapshot is complete, add end marker
        if (completed) {
            LogReplicationEntryMsg endDataMessage = getSnapshotSyncEndMarker(snapshotSyncEventId);
            log.info("SnapshotSender sent out SNAPSHOT_END message {} ", endDataMessage.getMetadata());
            snapshotSyncAck = dataSenderBufferManager.sendWithBuffering(endDataMessage);
            numMessages++;
        }

        return numMessages + logReplicationEntries.size();
    }

    /**
     * Prepare a Snapshot Sync Replication start marker.
     *
     * @param snapshotSyncEventId snapshot sync event identifier
     * @return snapshot sync start marker as LogReplicationEntry
     */
    private LogReplicationEntryMsg getSnapshotSyncStartMarker(UUID snapshotSyncEventId) {
        LogReplication.LogReplicationEntryMetadataMsg metadata = LogReplication.LogReplicationEntryMetadataMsg.newBuilder()
                .setEntryType(LogReplicationEntryType.SNAPSHOT_START)
                .setTopologyConfigID(fsm.getTopologyConfigId())
                .setSyncRequestId(getUuidMsg(snapshotSyncEventId))
                .setTimestamp(Address.NON_ADDRESS)
                .setPreviousTimestamp(Address.NON_ADDRESS)
                .setSnapshotTimestamp(baseSnapshotTimestamp)
                .setSnapshotSyncSeqNum(Address.NON_ADDRESS)
                .build();
        return getLrEntryAckMsg(metadata);
    }

    private LogReplicationEntryMsg getSnapshotSyncEndMarker(UUID snapshotSyncEventId) {
        LogReplication.LogReplicationEntryMetadataMsg metadata = LogReplication.LogReplicationEntryMetadataMsg.newBuilder()
                .setEntryType(LogReplicationEntryType.SNAPSHOT_END)
                .setTopologyConfigID(fsm.getTopologyConfigId())
                .setSyncRequestId(getUuidMsg(snapshotSyncEventId))
                .setTimestamp(Address.NON_ADDRESS)
                .setPreviousTimestamp(Address.NON_ADDRESS)
                .setSnapshotTimestamp(baseSnapshotTimestamp)
                .setSnapshotSyncSeqNum(Address.NON_ADDRESS)
                .build();
        return getLrEntryAckMsg(metadata);
    }

    /**
     * Complete Snapshot Sync transfer, insert completion event in the FSM queue.
     *
     * @param snapshotSyncEventId unique identifier for the completed snapshot sync.
     */
    private void snapshotSyncTransferComplete(UUID snapshotSyncEventId, boolean forcedSnapshotSync) {
        // We need to bind the internal event (COMPLETE) to the snapshotSyncEventId that originated it, this way
        // the state machine can correlate to the corresponding state (in case of delayed events)
        fsm.input(new LogReplicationEvent(LogReplicationEventType.SNAPSHOT_TRANSFER_COMPLETE,
                new LogReplicationEventMetadata(snapshotSyncEventId, baseSnapshotTimestamp, baseSnapshotTimestamp, forcedSnapshotSync)));
    }

    /**
     * Cancel Snapshot Sync due to an error.
     *
     * @param snapshotSyncEventId unique identifier for the snapshot sync task
     * @param error               specific error cause
     */
    private void snapshotSyncCancel(UUID snapshotSyncEventId, LogReplicationError error, boolean forcedSnapshotSync) {
        // Report error to the application through the dataSender
        dataSenderBufferManager.onError(error);

        log.error("SNAPSHOT SYNC is being CANCELED for {}, due to {}", snapshotSyncEventId, error.getDescription());

        // Enqueue cancel event, this will cause re-entrance to snapshot sync to start a new cycle
        fsm.input(new LogReplicationEvent(LogReplicationEventType.SYNC_CANCEL,
                new LogReplicationEventMetadata(snapshotSyncEventId, forcedSnapshotSync)));
    }

    /**
     * Reset due to the start of a new snapshot sync.
     */
    public void reset() {
        // TODO: Do we need to persist the lastTransferDone in the event of failover?
        // Get global tail, this will represent the timestamp for a consistent snapshot/cut of the data
        baseSnapshotTimestamp = runtime.getAddressSpaceView().getLogTail();
        fsm.getAckReader().setBaseSnapshot(baseSnapshotTimestamp);

        // Starting a new snapshot sync, reset the log reader's snapshot timestamp
        snapshotReader.reset(baseSnapshotTimestamp);
        dataSenderBufferManager.reset(Address.NON_ADDRESS);

        stopSnapshotSync.set(false);
        startSnapshotSync = true;
        snapshotCompleted = false;
        endAckWait = null;
        snapshotSyncAck = null;
        dataAckProgressSeqNum = Address.NON_ADDRESS;
        dataAckLastProgressMs = -1;
    }

    /**
     * Stop Snapshot Sync
     */
    public void stop() {
        stopSnapshotSync.set(true);
    }

    public void updateTopologyConfigId(long topologyConfigId) {
        dataSenderBufferManager.updateTopologyConfigId(topologyConfigId);
    }

    /**
     * State of the wait for the ACK of the end of the snapshot transfer.
     *
     * The wait is split in steps, one per {@link #transmit} call, so the thread of the (shared) worker pool is given
     * back between steps, as it is while the data is being sent.
     */
    private static final class EndAckWait {
        // Sequence number of the end marker
        final long endSeqNum;
        // Highest sequence number the sink acknowledged so far
        long highestSeqNum;
        // Highest sequence number at the last time the sink made progress, and when that was
        long progressSeqNum;
        long lastProgressMs;

        EndAckWait(long endSeqNum, long highestSeqNum) {
            this.endSeqNum = endSeqNum;
            this.highestSeqNum = highestSeqNum;
            this.progressSeqNum = highestSeqNum;
            this.lastProgressMs = System.currentTimeMillis();
        }
    }
}
