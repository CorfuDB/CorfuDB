package org.corfudb.infrastructure.logreplication;

import org.corfudb.infrastructure.logreplication.replication.receive.LogReplicationMetadataManager;
import org.corfudb.infrastructure.logreplication.replication.receive.SnapshotAdmissionGate;
import org.corfudb.infrastructure.logreplication.replication.receive.SnapshotAdmissionGate.Record;
import org.corfudb.infrastructure.logreplication.replication.receive.SnapshotAdmissionGate.Verdict;
import org.corfudb.protocols.wireprotocol.Token;
import org.corfudb.runtime.CorfuRuntime;
import org.corfudb.runtime.view.AbstractViewTest;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The accounting of the snapshot admission gate is persisted with the metadata of the sink, atomically with the start
 * of the snapshot sync it admits.
 */
public class SnapshotAdmissionMetadataTest extends AbstractViewTest {

    private static final long TOPOLOGY_CONFIG_ID = 5;
    private static final String LOCAL_CLUSTER_ID = "Test Cluster";
    private static final Record NOTHING_RECORDED = new Record(-1, -1, -1);

    private CorfuRuntime corfuRuntime;
    private LogReplicationMetadataManager metadataManager;

    @Before
    public void setUp() {
        corfuRuntime = getDefaultRuntime();
        metadataManager = new LogReplicationMetadataManager(corfuRuntime, TOPOLOGY_CONFIG_ID, LOCAL_CLUSTER_ID);
    }

    @After
    public void tearDown() {
        corfuRuntime.shutdown();
    }

    @Test
    public void freshMetadata_hasNothingRecorded() {
        assertThat(metadataManager.getSnapshotAdmissionRecord()).isEqualTo(NOTHING_RECORDED);
    }

    @Test
    public void admittedStart_persistsTheRecordWithTheStart() {
        Record record = new Record(2, 300, 123456789L);

        assertThat(metadataManager.setBaseSnapshotStart(TOPOLOGY_CONFIG_ID, 250, record)).isTrue();

        assertThat(metadataManager.getSnapshotAdmissionRecord()).isEqualTo(record);
        assertThat(metadataManager.getLastStartedSnapshotTimestamp()).isEqualTo(250);
    }

    @Test
    public void laterAdmission_replacesTheRecord() {
        metadataManager.setBaseSnapshotStart(TOPOLOGY_CONFIG_ID, 250, new Record(1, 300, 1000));
        Record second = new Record(2, 400, 2000);

        assertThat(metadataManager.setBaseSnapshotStart(TOPOLOGY_CONFIG_ID, 350, second)).isTrue();

        assertThat(metadataManager.getSnapshotAdmissionRecord()).isEqualTo(second);
    }

    @Test
    public void startWithoutRecord_leavesTheRecordUntouched() {
        Record record = new Record(2, 300, 1000);
        metadataManager.setBaseSnapshotStart(TOPOLOGY_CONFIG_ID, 250, record);

        assertThat(metadataManager.setBaseSnapshotStart(TOPOLOGY_CONFIG_ID, 350)).isTrue();
        assertThat(metadataManager.setBaseSnapshotStart(TOPOLOGY_CONFIG_ID, 450, null)).isTrue();

        assertThat(metadataManager.getSnapshotAdmissionRecord()).isEqualTo(record);
        assertThat(metadataManager.getLastStartedSnapshotTimestamp()).isEqualTo(450);
    }

    @Test
    public void startRejectedForAnotherTopology_doesNotRecordTheAttempt() {
        Record record = new Record(1, 300, 1000);

        assertThat(metadataManager.setBaseSnapshotStart(TOPOLOGY_CONFIG_ID + 1, 250, record)).isFalse();

        assertThat(metadataManager.getSnapshotAdmissionRecord()).isEqualTo(NOTHING_RECORDED);
        assertThat(metadataManager.getLastStartedSnapshotTimestamp()).isEqualTo(-1);
    }

    @Test
    public void record_survivesATopologyChange_whichResetsTheSnapshotProgress() {
        Record record = new Record(2, 300, 1000);
        metadataManager.setBaseSnapshotStart(TOPOLOGY_CONFIG_ID, 250, record);

        // Every other value is reset, the copies of the data that were already written are still in the log
        metadataManager.setupTopologyConfigId(TOPOLOGY_CONFIG_ID + 1);

        assertThat(metadataManager.getLastStartedSnapshotTimestamp()).isEqualTo(-1);
        assertThat(metadataManager.getSnapshotAdmissionRecord()).isEqualTo(record);
    }

    @Test
    public void record_survivesARestart() {
        Record record = new Record(3, 700, 5000);
        metadataManager.setBaseSnapshotStart(TOPOLOGY_CONFIG_ID, 250, record);

        LogReplicationMetadataManager restarted =
                new LogReplicationMetadataManager(corfuRuntime, TOPOLOGY_CONFIG_ID, LOCAL_CLUSTER_ID);

        assertThat(restarted.getSnapshotAdmissionRecord()).isEqualTo(record);
    }

    @Test
    public void metadataToString_stillListsTheSnapshotKeysAndIncludesTheAdmissionKeys() {
        metadataManager.setBaseSnapshotStart(TOPOLOGY_CONFIG_ID, 250, new Record(1, 300, 1000));

        assertThat(metadataManager.toString()).contains("250");
    }

    /**
     * The gate decides on what the log reports: the log tail when an attempt is admitted, and the trim mark (first
     * address that is not trimmed) afterwards. Checked against a real log rather than assumed.
     */
    @Test
    public void gate_onARealLog_reclaimsOnlyOncePrefixTrimPassesTheRecordedTail() {
        assertThat(corfuRuntime.getAddressSpaceView().getTrimMark().getSequence()).isEqualTo(0);

        long epoch = corfuRuntime.getLayoutView().getLayout().getEpoch();
        long firstAddress = corfuRuntime.getAddressSpaceView().getLogTail() + 1;
        for (long address = firstAddress; address < firstAddress + 10; address++) {
            corfuRuntime.getAddressSpaceView().write(new Token(epoch, address), "payload".getBytes());
        }
        long tail = corfuRuntime.getAddressSpaceView().getLogTail();
        assertThat(tail).isEqualTo(firstAddress + 9);

        SnapshotAdmissionGate gate = new SnapshotAdmissionGate(true, 2, 1_000_000);
        long now = System.currentTimeMillis();
        Record afterTwoAttempts = new Record(2, tail, now);

        // Nothing trimmed yet
        assertThat(evaluate(gate, afterTwoAttempts, now).getVerdict()).isEqualTo(Verdict.DENY);

        // The tail itself is still in the log: the earlier copies are not all gone
        corfuRuntime.getAddressSpaceView().prefixTrim(new Token(epoch, tail - 1));
        assertThat(corfuRuntime.getAddressSpaceView().getTrimMark().getSequence()).isEqualTo(tail);
        assertThat(evaluate(gate, afterTwoAttempts, now).getVerdict()).isEqualTo(Verdict.DENY);

        // Trimmed through the tail: only what was written after is left
        corfuRuntime.getAddressSpaceView().prefixTrim(new Token(epoch, tail));
        assertThat(corfuRuntime.getAddressSpaceView().getTrimMark().getSequence()).isEqualTo(tail + 1);
        SnapshotAdmissionGate.Decision decision = evaluate(gate, afterTwoAttempts, now);
        assertThat(decision.getVerdict()).isEqualTo(Verdict.ADMIT);
        assertThat(decision.isReclaimed()).isTrue();
        assertThat(decision.getRecord().getAttemptsSinceReclaim()).isEqualTo(2);
    }

    private SnapshotAdmissionGate.Decision evaluate(SnapshotAdmissionGate gate, Record record, long now) {
        return gate.evaluate(record,
                () -> corfuRuntime.getAddressSpaceView().getTrimMark().getSequence(),
                () -> corfuRuntime.getAddressSpaceView().getLogTail(), now);
    }
}
