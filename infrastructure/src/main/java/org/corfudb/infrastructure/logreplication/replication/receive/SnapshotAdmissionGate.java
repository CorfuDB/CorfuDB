package org.corfudb.infrastructure.logreplication.replication.receive;

import lombok.Value;
import lombok.extern.slf4j.Slf4j;

import java.util.function.LongSupplier;

/**
 * Decides whether the sink admits a new snapshot sync attempt (a SNAPSHOT_START carrying a new sync id).
 *
 * Every admitted attempt leaves a full copy of the data in the sink's log until the log is trimmed past it. To keep
 * a source that restarts snapshot syncs over and over from growing the log without bound, at most
 * {@code maxCopies} copies may be un-reclaimed at any time. A copy is reclaimed when the trim mark moves past the log
 * tail recorded when the following attempt was admitted. If the log is not reclaimed for {@code maxHoldMs}, one extra
 * attempt is admitted anyway, so a stuck checkpointer cannot block replication forever.
 *
 * This class only holds the decision logic. The accounting is persisted by {@link LogReplicationMetadataManager}.
 */
@Slf4j
public final class SnapshotAdmissionGate {

    public enum Verdict {
        /** The attempt is admitted. */
        ADMIT,
        /** The attempt is admitted although {@code maxCopies} copies are still un-reclaimed, as maxHold has elapsed. */
        ADMIT_AFTER_MAX_HOLD,
        /** The attempt is not admitted now. The sender is expected to keep resending it. */
        DENY
    }

    /**
     * Persisted accounting of admitted attempts. -1 in every field means "nothing recorded".
     */
    @Value
    public static class Record {
        /** Admitted attempts since the log was last seen trimmed past an earlier copy. */
        long attemptsSinceReclaim;
        /** Log tail when the most recent attempt was admitted: its data lies above it, earlier copies at or below. */
        long startTail;
        /** Wall clock (ms) of the most recent admission. */
        long lastAdmitTimeMs;
    }

    @Value
    public static class Decision {
        Verdict verdict;
        /** Accounting to persist together with the admission, null when denied or when the gate is disabled. */
        Record record;
        /** Un-reclaimed copies considered for this decision, after applying the trim mark. */
        long copies;
        /** Time left until a denied attempt would be admitted anyway, 0 unless denied. */
        long holdRemainingMs;
        /** Whether the trim mark proved that all copies before the latest one were reclaimed. */
        boolean reclaimed;
    }

    private final boolean enabled;
    private final int maxCopies;
    private final long maxHoldMs;

    public SnapshotAdmissionGate(boolean enabled, int maxCopies, long maxHoldMs) {
        if (maxCopies < 1) {
            throw new IllegalArgumentException("maxCopies must be at least 1, got " + maxCopies);
        }
        if (maxHoldMs < 1) {
            throw new IllegalArgumentException("maxHoldMs must be positive, got " + maxHoldMs);
        }
        this.enabled = enabled;
        this.maxCopies = maxCopies;
        this.maxHoldMs = maxHoldMs;
    }

    public boolean isEnabled() {
        return enabled;
    }

    /**
     * Evaluate a snapshot start.
     *
     * @param persisted accounting persisted by the previous admissions
     * @param trimMark  supplies the first untrimmed address of the log. It is only called when needed and any
     *                  RuntimeException it throws means "unknown", never an admission.
     * @param logTail   supplies the current log tail, only called when the attempt is admitted
     * @param nowMs     current wall clock in milliseconds
     */
    public Decision evaluate(Record persisted, LongSupplier trimMark, LongSupplier logTail, long nowMs) {
        if (!enabled) {
            return new Decision(Verdict.ADMIT, null, 0, 0, false);
        }

        long copies = Math.max(persisted.getAttemptsSinceReclaim(), 0);
        if (copies == 0) {
            return admit(Verdict.ADMIT, copies, logTail, nowMs, false);
        }

        // The latest copy lies above its recorded tail, so trimming past that tail reclaims all earlier copies
        // and leaves exactly the latest one.
        boolean reclaimed = false;
        if (persisted.getStartTail() >= 0 && isTrimmedPast(trimMark, persisted.getStartTail())) {
            copies = 1;
            reclaimed = true;
        }

        if (copies < maxCopies) {
            return admit(Verdict.ADMIT, copies, logTail, nowMs, reclaimed);
        }

        long heldMs = nowMs - persisted.getLastAdmitTimeMs();
        if (heldMs >= maxHoldMs) {
            return admit(Verdict.ADMIT_AFTER_MAX_HOLD, copies, logTail, nowMs, reclaimed);
        }
        return new Decision(Verdict.DENY, null, copies, maxHoldMs - heldMs, reclaimed);
    }

    private boolean isTrimmedPast(LongSupplier trimMark, long tail) {
        try {
            return trimMark.getAsLong() > tail;
        } catch (RuntimeException e) {
            log.warn("Snapshot admission: cannot read the trim mark, the copies are considered un-reclaimed", e);
            return false;
        }
    }

    private Decision admit(Verdict verdict, long copies, LongSupplier logTail, long nowMs, boolean reclaimed) {
        Record record = new Record(copies + 1, logTail.getAsLong(), nowMs);
        return new Decision(verdict, record, copies, 0, reclaimed);
    }
}
