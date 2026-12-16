package org.corfudb.infrastructure.logreplication.replication.receive;

import org.corfudb.infrastructure.logreplication.replication.receive.SnapshotAdmissionGate.Decision;
import org.corfudb.infrastructure.logreplication.replication.receive.SnapshotAdmissionGate.Record;
import org.corfudb.infrastructure.logreplication.replication.receive.SnapshotAdmissionGate.Verdict;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class SnapshotAdmissionGateTest {

    private static final int MAX_COPIES = 3;
    private static final long MAX_HOLD_MS = 1000;
    private static final long NOW = 10_000;
    private static final long TAIL = 500;

    private static final Record NOTHING_RECORDED = new Record(-1, -1, -1);

    private final SnapshotAdmissionGate gate = new SnapshotAdmissionGate(true, MAX_COPIES, MAX_HOLD_MS);

    private Decision evaluate(Record persisted, long trimMark) {
        return gate.evaluate(persisted, () -> trimMark, () -> TAIL, NOW);
    }

    @Test
    public void freshSinkAdmitsAndRecordsFirstAttempt() {
        Decision decision = evaluate(NOTHING_RECORDED, 0);

        assertThat(decision.getVerdict()).isEqualTo(Verdict.ADMIT);
        assertThat(decision.getRecord()).isEqualTo(new Record(1, TAIL, NOW));
        assertThat(decision.getCopies()).isZero();
    }

    @Test
    public void belowMaxCopiesAdmitsAndCountsAttempt() {
        Decision decision = evaluate(new Record(2, 100, NOW - 1), 0);

        assertThat(decision.getVerdict()).isEqualTo(Verdict.ADMIT);
        assertThat(decision.getRecord()).isEqualTo(new Record(3, TAIL, NOW));
        assertThat(decision.getCopies()).isEqualTo(2);
        assertThat(decision.isReclaimed()).isFalse();
    }

    @Test
    public void atMaxCopiesDeniesWithoutRecordAndReportsHoldRemaining() {
        Decision decision = evaluate(new Record(MAX_COPIES, 100, NOW - 400), 0);

        assertThat(decision.getVerdict()).isEqualTo(Verdict.DENY);
        assertThat(decision.getRecord()).isNull();
        assertThat(decision.getCopies()).isEqualTo(MAX_COPIES);
        assertThat(decision.getHoldRemainingMs()).isEqualTo(MAX_HOLD_MS - 400);
    }

    @Test
    public void trimPassedRecordedTailResetsCopiesToOne() {
        // The latest copy lies above startTail, so trimming past it leaves exactly that one copy.
        Decision decision = evaluate(new Record(MAX_COPIES, 100, NOW - 1), 101);

        assertThat(decision.getVerdict()).isEqualTo(Verdict.ADMIT);
        assertThat(decision.isReclaimed()).isTrue();
        assertThat(decision.getCopies()).isEqualTo(1);
        assertThat(decision.getRecord()).isEqualTo(new Record(2, TAIL, NOW));
    }

    @Test
    public void trimMarkEqualToTailDoesNotCountAsReclaimed() {
        // The trim mark is the first untrimmed address: the tail itself is still there.
        Decision decision = evaluate(new Record(MAX_COPIES, 100, NOW - 1), 100);

        assertThat(decision.getVerdict()).isEqualTo(Verdict.DENY);
        assertThat(decision.isReclaimed()).isFalse();
    }

    @Test
    public void reclaimThenFillAgainDeniesAtMaxCopiesAgain() {
        Record afterReclaim = evaluate(new Record(MAX_COPIES, 100, NOW - 1), 101).getRecord();
        assertThat(afterReclaim.getAttemptsSinceReclaim()).isEqualTo(2);

        Decision third = evaluate(afterReclaim, 101);
        assertThat(third.getVerdict()).isEqualTo(Verdict.ADMIT);
        assertThat(third.getRecord().getAttemptsSinceReclaim()).isEqualTo(3);

        assertThat(evaluate(third.getRecord(), 101).getVerdict()).isEqualTo(Verdict.DENY);
    }

    @Test
    public void maxHoldElapsedAdmitsOneMoreCopy() {
        Decision decision = evaluate(new Record(MAX_COPIES, 100, NOW - MAX_HOLD_MS), 0);

        assertThat(decision.getVerdict()).isEqualTo(Verdict.ADMIT_AFTER_MAX_HOLD);
        assertThat(decision.getRecord()).isEqualTo(new Record(MAX_COPIES + 1, TAIL, NOW));
    }

    @Test
    public void maxHoldRestartsFromEachAdmission() {
        Record afterMaxHold = evaluate(new Record(MAX_COPIES, 100, NOW - MAX_HOLD_MS), 0).getRecord();

        // Admitting the extra copy renews the hold, the next one has to wait the whole period again.
        Decision next = gate.evaluate(afterMaxHold, () -> 0, () -> TAIL, NOW + MAX_HOLD_MS - 1);
        assertThat(next.getVerdict()).isEqualTo(Verdict.DENY);
        assertThat(next.getHoldRemainingMs()).isEqualTo(1);

        assertThat(gate.evaluate(afterMaxHold, () -> 0, () -> TAIL, NOW + MAX_HOLD_MS).getVerdict())
                .isEqualTo(Verdict.ADMIT_AFTER_MAX_HOLD);
    }

    @Test
    public void unreadableTrimMarkIsNotProofOfReclaim() {
        Decision decision = gate.evaluate(new Record(MAX_COPIES, 100, NOW - 1),
                () -> { throw new IllegalStateException("log unit unreachable"); }, () -> TAIL, NOW);

        assertThat(decision.getVerdict()).isEqualTo(Verdict.DENY);
        assertThat(decision.isReclaimed()).isFalse();
    }

    @Test
    public void unreadableTrimMarkStillAdmitsBelowMaxCopies() {
        Decision decision = gate.evaluate(new Record(1, 100, NOW - 1),
                () -> { throw new IllegalStateException("log unit unreachable"); }, () -> TAIL, NOW);

        assertThat(decision.getVerdict()).isEqualTo(Verdict.ADMIT);
        assertThat(decision.getCopies()).isEqualTo(1);
    }

    @Test
    public void unreadableLogTailFailsTheEvaluation() {
        // Admitting without recording the tail would leave the accounting wrong: the caller must fail closed.
        assertThatThrownBy(() -> gate.evaluate(NOTHING_RECORDED, () -> 0,
                () -> { throw new IllegalStateException("no tail"); }, NOW))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void noRecordedTailCannotProveReclaim() {
        // Attempts counted but the tail was never recorded (-1): the trim mark is not consulted at all.
        AtomicInteger trimMarkReads = new AtomicInteger();
        Decision decision = gate.evaluate(new Record(MAX_COPIES, -1, NOW - 1),
                () -> { trimMarkReads.incrementAndGet(); return Long.MAX_VALUE; }, () -> TAIL, NOW);

        assertThat(decision.getVerdict()).isEqualTo(Verdict.DENY);
        assertThat(trimMarkReads.get()).isZero();
    }

    @Test
    public void maxCopiesOfOneDeniesSecondAttemptUntilReclaimed() {
        SnapshotAdmissionGate single = new SnapshotAdmissionGate(true, 1, MAX_HOLD_MS);

        Decision first = single.evaluate(NOTHING_RECORDED, () -> 0, () -> TAIL, NOW);
        assertThat(first.getVerdict()).isEqualTo(Verdict.ADMIT);

        assertThat(single.evaluate(first.getRecord(), () -> TAIL, () -> TAIL, NOW).getVerdict())
                .isEqualTo(Verdict.DENY);
        assertThat(single.evaluate(first.getRecord(), () -> TAIL + 1, () -> TAIL, NOW).getVerdict())
                .isEqualTo(Verdict.DENY);
    }

    @Test
    public void suppliersAreOnlyReadWhenNeeded() {
        AtomicInteger trimMarkReads = new AtomicInteger();
        AtomicInteger tailReads = new AtomicInteger();

        // First attempt: nothing to compare with, and the tail is needed to record it.
        gate.evaluate(NOTHING_RECORDED, () -> { trimMarkReads.incrementAndGet(); return 0; },
                () -> { tailReads.incrementAndGet(); return TAIL; }, NOW);
        assertThat(trimMarkReads.get()).isZero();
        assertThat(tailReads.get()).isEqualTo(1);

        // A denial does not need the tail.
        gate.evaluate(new Record(MAX_COPIES, 100, NOW - 1), () -> { trimMarkReads.incrementAndGet(); return 0; },
                () -> { tailReads.incrementAndGet(); return TAIL; }, NOW);
        assertThat(trimMarkReads.get()).isEqualTo(1);
        assertThat(tailReads.get()).isEqualTo(1);
    }

    @Test
    public void disabledAlwaysAdmitsWithoutAccountingOrReads() {
        SnapshotAdmissionGate disabled = new SnapshotAdmissionGate(false, MAX_COPIES, MAX_HOLD_MS);

        Decision decision = disabled.evaluate(null,
                () -> { throw new AssertionError("trim mark read"); },
                () -> { throw new AssertionError("tail read"); }, NOW);

        assertThat(disabled.isEnabled()).isFalse();
        assertThat(decision.getVerdict()).isEqualTo(Verdict.ADMIT);
        assertThat(decision.getRecord()).isNull();
    }

    @Test
    public void invalidConfigurationIsRejected() {
        assertThatThrownBy(() -> new SnapshotAdmissionGate(true, 0, MAX_HOLD_MS))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SnapshotAdmissionGate(true, MAX_COPIES, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
