# Log Replication: sink-side backpressure for snapshot sync (reclaim-gated admission)

Status: **DRAFT spec, no code written.** Ticket: UBMNSX-17532.
Supersedes the approach of PR 4119 (symptom fix) and the size/upgrade profile of PR 4121 (sink-owned lease).

## 1. Problem

A snapshot sync that does not get its final ACK in time is cancelled by the source and restarted from
scratch under a new sync id. Nothing on the sink limits how many full copies those restarts leave behind:

* Every attempt appends a full copy of the data to the `<streamId>_SHADOW` streams. Shadow streams are
  never cleared (`StreamsSnapshotWriter` class comment), so superseded copies stay until trimmed.
* The checkpointer is frozen from `onSnapshotSyncStart` until a completed apply (or leadership loss in
  TRANSFER). A superseded attempt never releases it, and every admitted START refreshes the freeze token
  timestamp, so the 2 h token patience (`DistributedCheckpointerHelper.isCheckpointFrozen`) never runs out.
* Every sync that does complete its apply writes `CLEAR + full data` into the regular streams. If the
  source missed the ACK and restarts, the sink accepts the next START after the apply and does it again.
  A client that later materializes such a table replays every copy and runs out of heap.

The source cannot tell "sink is slow" from "sink failed", and the sink has no way to refuse more work.

## 2. Goals and non-goals

Goals

1. Bound the number of un-reclaimed full snapshot copies on the sink, **independent of what the source
   does and of the source's version**.
2. Remove the main trigger of spurious restarts on the source (single 5 s wait for the final ACK).
3. Make a stalled replication visible (sink and source) instead of silently looping.
4. Surgical: no new wire message, no new required proto field, no checkpointer/compactor change, no
   schema change in anything other than three additive keys of the existing LR metadata table.

Non-goals (explicitly deferred)

* Lease / handshake protocol of PR 4121 (typed BUSY replies, admission epoch, generations).
* Why the sink is slow (single LR server thread, 5-slot queue, blocking plugin call).
* Restart backoff on the source (PR 4119 part 2). The gate bounds footprint regardless of restart rate;
  backoff would add about 140 lines across two FSM states without bounding anything.
* Source-side metadata reconcile before cancelling. It would add a metadata RPC from `SnapshotSender` that
  shares the sink's single thread and 5-slot queue; re-sending END already obtains a re-ACK from the sink
  through existing paths. Revisit only if field data shows END re-ACKs are not enough.
* The 30-minute apply-wait give-up of PR 4119. It cancels legitimately slow applies and creates duplicates.
* `ongoingApply` not reset when the apply throws (own PR, own risk).
* Freeze-token heartbeat: a transfer longer than the 2 h patience loses its freeze today and still does.

## 3. Compatibility requirements

Source and sink are **never assumed to be upgraded together**. No requirement below depends on the peer's
version; every new behaviour either lives on one side only or degrades to today's behaviour.

| Source | Sink | Behaviour |
|---|---|---|
| old | old | unchanged |
| old | new | Gate may silently drop START and data (the existing "not now" signal used while an apply runs). The old source's window fills and it retransmits its pending messages, START included; it does not cancel (the only snapshot-path cancels are the final-ACK wait, trim and read exceptions). When the gate opens the resent START is admitted and the same attempt resumes. |
| new | old | Source-side END resend works with any sink: a duplicate END is already re-ACKed (`LogReplicationSinkManager.receive`). Footprint is unbounded for genuine restarts, as today. |
| new | new | Both. |
| any | rollback / mixed-version sink leaders | Gate and keys vanish for old nodes, which ignore the keys. Nothing on the wire changes. |

Wire format: **no change**. `ISnapshotSyncPlugin` gains one `default` method (section 6), so plugin jars
built against the old interface keep working.

## 4. Sink design

### 4.1 Terms

* **Copy**: the data written by one admitted snapshot attempt (shadow streams and, once applied, regular streams).
* **startTail**: `getLogTail()` read when an attempt is admitted. Every copy written earlier lies at or
  below it; the attempt's own data lies above it.
* **Reclaimed**: a copy is reclaimed when the log is trimmed past it. `getTrimMark()` returns the first
  untrimmed address (`StreamLogFiles.getTrimMark` returns the starting address); `prefixTrim(a)` trims
  addresses `<= a`. So "everything at or below `startTail` is gone" is `trimMark > startTail`.
* **K** (`snapshot_admission_max_copies`, default **3**): the maximum number of un-reclaimed copies,
  counting the most recent one.
* **maxHold** (`snapshot_admission_max_hold_ms`, default **4 h**, see open item O1): the longest the gate
  keeps a START out before it admits one extra copy anyway.

### 4.2 Persisted state

Three additive keys in the existing LR metadata table (`LogReplicationMetadataType`):

| Key | Meaning | Absent / -1 means |
|---|---|---|
| `SNAPSHOT_ATTEMPTS_SINCE_RECLAIM` | admitted attempts since the log was last seen trimmed past an earlier copy | 0 |
| `SNAPSHOT_ATTEMPT_START_TAIL` | `startTail` of the most recent admitted attempt | no history |
| `SNAPSHOT_LAST_ADMIT_TIME_MS` | wall clock of the most recent admission | never admitted |

* Written **in the same transaction** as `setBaseSnapshotStart` (new overload; the existing two-argument
  method delegates with "no gate record" and is otherwise unchanged). Admission and accounting are atomic;
  a failed `setBaseSnapshotStart` writes nothing.
* **Exempt from the bulk reset in `setupTopologyConfigId`** (it resets every enum value to -1 today).
  The log footprint does not disappear on a topology change, so neither may the counter.
* The decision is a pure function of persisted values, the current trim mark and the clock, so it
  survives restart and LR leader failover. In-memory state is limited to log/nudge rate-limiting.

### 4.3 Gate (new class `SnapshotAdmissionGate`)

Pure, immutable logic with injected clock; no Corfu dependency, so it is unit-testable in isolation.

```
evaluate(attempts, startTail, lastAdmitMs, trimMark /*optional*/, logTail, nowMs):
  if attempts <= 0:                                   -> ADMIT, attemptsAfter = 1
  count = attempts
  if trimMark present and startTail >= 0 and trimMark > startTail:
        count = 1                                     // all earlier copies reclaimed
  if count < K:                                       -> ADMIT, attemptsAfter = count + 1
  if nowMs - lastAdmitMs >= maxHold:                  -> ADMIT_AFTER_MAX_HOLD, attemptsAfter = count + 1
  else                                                -> DENY
on any ADMIT: new record = (attemptsAfter, startTail = logTail, lastAdmit = nowMs)
```

Notes

* Reclaim only ever resets to **1**, never 0: the latest copy's own data is above its `startTail`.
* Trim mark unreadable (exception) means "not proven reclaimed": the persisted count is used. It never
  causes an admit by itself; maxHold is the escape.
* The reset needs no separate write: the next admission persists `count + 1`.
* maxHold bounds the extra growth to one copy per `maxHold`, so the worst case is `K + elapsed/maxHold`
  instead of unbounded. This is the agreed policy for a stalled checkpointer (`CHECKPOINT_STALLED`).
* `snapshot_admission_gate_enabled=false` makes `evaluate` return ADMIT without touching state
  (exactly today's behaviour; no keys written).

### 4.4 Placement in `LogReplicationSinkManager.receive`

Today's order is kept; additions are marked.

1. topology-id check (unchanged)
2. **Stale-id fence (new).** For SNAPSHOT_MESSAGE / SNAPSHOT_END whose sync id differs from
   `lastSnapshotSyncId`: drop (return null), whatever the state. Today this drop exists only while an apply
   is ongoing. Without it, after a denied START the old attempt's buffer manager would answer the new
   attempt's data messages with an ACK of its own high sequence number, and the source would evict
   unprocessed messages as acknowledged. Old and new sources send one sync id for all messages of an
   attempt (`SnapshotSender`, `StreamsSnapshotReader.generateMessage`), so legitimate traffic is unaffected.
3. `isMessageFromNewSnapshotSync && ongoingApply` drop (unchanged)
4. SNAPSHOT_START → `isValidSnapshotStart`:
   * duplicate-id check (unchanged)
   * **gate evaluation (new)**, before the existing `setBaseSnapshotStart`, which has side effects
     (it zeroes the transfer counters)
   * `setBaseSnapshotStart` (overload carrying the gate record), then `lastSnapshotSyncId = ...` (unchanged)
5. non-valid-state messages and the END re-ACK path, with the **sync-id check (new, 4.6)**
6. `processReceivedMessage` (unchanged)

A DENY returns null before `processSnapshotStart` and before `onSnapshotSyncStart`: no writer reset, no
re-freeze, no metadata reset. A resent START of the same attempt is simply re-evaluated each time.

### 4.5 On DENY

In this order, all idempotent:

1. **Leave stale transfer state.** If `rxState == SNAPSHOT_SYNC` and `snapshotWriter.getPhase() ==
   TRANSFER_PHASE`, set `rxState = LOG_ENTRY_SYNC` under `synchronized (this)`. The superseded attempt is dead
   (the source gave up on it) and its late messages must not be processed or ACKed. Never touch state in
   `APPLY_PHASE`. No source produces LOG_ENTRY messages in this state because the source is in snapshot sync.
2. **Decide whether the freeze may be released.** Using persisted values only (so it also works after a
   restart):
   * transfer incomplete: `started >= 0 && transferred != started` → abandoned TRANSFER, release allowed
   * transfer complete, apply done: `applied == started` → nothing frozen, only nudge
   * transfer complete, apply not done (`transferred == started && applied != started`) → **APPLY pending:
     do not call the hook**, the shadow data is still needed. Only drop.
3. **Nudge** (`onSnapshotSyncReclaimRequested`, section 6): first denial immediately, then at most every
   `snapshot_admission_nudge_interval_ms` (default 5 min), on a dedicated single-thread daemon executor, at
   most one call in flight, exceptions logged and swallowed. It must not run on the LR server thread: the
   plugin retries transactions and a stalled call would back up the 5-slot request queue.
4. **Report** (4.7).

Releasing is done only on DENY. Below K nothing changes: a retry is admitted immediately and the freeze
stays as today.

### 4.6 Sync-id check on the END re-ACK path (the hazard)

`receive()` answers a SNAPSHOT_END that arrives outside SNAPSHOT_SYNC with `SNAPSHOT_TRANSFER_COMPLETE`
if `snapshotSinkBufferManager.generateAckMetadata` finds `lastProcessedSeq == snapshotEndSeq`. That buffer
manager belongs to the last admitted attempt and the check never looks at the sync id. If the START of a
newer attempt was dropped and its END arrives, the sink tells the source the transfer completed when it
never received it; the source then waits for an apply that never happens. Today that needs a dropped START,
which the gate makes routine.

Change: re-ACK only if all hold

* `snapshotSinkBufferManager != null` (also removes the NPE after a sink restart, where it is never set)
* sync id of the message equals `lastSnapshotSyncId`
* `message.snapshotTimestamp == baseSnapshotTimestamp` (the in-memory base of that attempt)

Otherwise fall through to the existing "drop all other invalid messages" branch. After a sink restart the
conditions fail and the source restarts, which is correct if wasteful. The fence in 4.4(2) already stops
foreign ids earlier; this check is the explicit second line of defence at the site of the hazard.

### 4.7 Observability (sink)

* Stable log token `SNAPSHOT_ADMISSION_GATED` at WARN on the first denial of a closure and as a reminder
  at the nudge interval, with: attempts, K, trimMark, startTail, time since last admission, time until
  maxHold, whether the freeze was released, whether APPLY is pending. `SNAPSHOT_ADMISSION_OPEN` at INFO
  when it admits again; `SNAPSHOT_ADMISSION_MAXHOLD` at WARN when it admits beyond K.
* Gauge `logreplication.snapshot.admission.gated` (0/1), same `MeterRegistryProvider` pattern as
  `SnapshotSender`.
* No `HealthMonitor` issue: LR code does not use it and `Component` has no LR entry.

### 4.8 Executor lifecycle

The new executor is created in `init`, and shut down in `shutdown()` next to `applyExecutor`.

## 5. Source design

Scope: the ACK waits in `SnapshotSender.transmit` (the final ACK, 5.1, and the data phase, 5.1.1) and log noise.
The state machine, FSM and messages are untouched.

### 5.1 Final-ACK wait (replaces the single `snapshotSyncAck.get(5s)`)

Two facts drive the shape: the router fails the send future with its own 5 s request timeout and drops the
request from `outstandingRequests` (a late ACK is discarded), so waiting longer on the same future cannot
work; and the sink already re-ACKs a duplicate END, so re-sending END is the retry.

The budget is an **idle** budget: the time without any ACK progress before the source gives up on the
attempt. It is not a total deadline, so a sink that is slow but advancing is never cancelled.

The wait is **re-entrant**: each `transmit()` call performs one step (below, one loop iteration, at most about
one request timeout plus one `resend()` wait, i.e. what the single `get(5 s)` blocked before) and then queues
`SNAPSHOT_SYNC_CONTINUE`, exactly as the data phase does between batches. The worker thread belongs to a pool
shared by all remote clusters, and a stop request waits for the running `transmit()` to return
(`InSnapshotSyncState.cancelSnapshotSync`), so a wait of minutes on one thread would starve other tasks and
delay stop/leadership events. State between steps is kept in `SnapshotSender.endAckWait` (cleared by `reset()`).

```
idleBudget = snapshot_end_ack_idle_budget_ms (default DEFAULT_SNAPSHOT_END_ACK_IDLE_BUDGET_MS = 5 min)
lastProgress = now; lastMaxAck = dataSenderBufferManager.maxAckTimestamp
loop until (now - lastProgress) >= idleBudget or stopSnapshotSync:
   ack = current END future .get(DEFAULT_TIMEOUT_MS)
     ACK type SNAPSHOT_TRANSFER_COMPLETE for baseSnapshotTimestamp  -> done
     ACK for a different snapshot timestamp                         -> fail as today ("Wrong base snapshot ack")
     any other ACK type (SNAPSHOT_REPLICATED = sink not at END yet)  -> keep waiting, pause <= 1 s
   TimeoutException, or ExecutionException whose cause is TimeoutException:
        dataSenderBufferManager.resend()                 // re-sends pending incl. END, re-registers futures
        current END future = pendingCompletableFutureForAcks.get(lastSentSeq)   // new request id
   any other exception -> fail as today
   if dataSenderBufferManager.maxAckTimestamp > lastMaxAck (or a non-final ACK carried a higher seq):
        lastProgress = now; lastMaxAck = new value        // progress: reset the idle clock
idle budget exhausted -> cancel as today (SYNC_CANCEL, new sync id)
```

Termination: the acknowledged sequence number is bounded by the END sequence number, so progress cannot
continue forever.

Cadence with default timers (`log_reader_resend_timer` and `log_reader_resend_timeout` default 5 s, sender
window 2): one round is a 5 s wait plus a `resend()` that may wait up to 5 s more, so 5 minutes is roughly
30-60 retransmit rounds. The budget is wall-clock, not a round count; the retransmit timers may be overridden
in the properties file.

Difference from today: the old source retransmits pending messages while it is still reading (every
`transmit()` call starts with `resend()`), but once the reader finishes it queues the last messages and END,
makes one `get(5 s)` and never calls `resend()` again. The new source keeps retransmitting through that wait.

What expiry means: the source **abandons the attempt**. The router has already dropped the timed-out
request, the sender's pending queue is cleared on reset, and the FSM ignores events carrying the old sync
id, so a late ACK for the cancelled attempt is never accepted. The next START carries a new sync id and is
subject to the sink gate: below K it is admitted (one more copy, and the old attempt, if the sink did
complete it, is still applied there); at K it is denied. The idle budget therefore decides how often a
spurious restart happens, and the gate bounds what the restarts can cost. Neither replaces the other.

* `SenderBufferManager` gets one accessor for the sequence number assigned to the last sent message
  (`snapshotSyncSequenceNumber - 1`), because the END future is replaced on every resend, and
  `resend(boolean force)` (the loop must retransmit every pending message, not only the ones its call counter
  considers timed out; `resend()` is unchanged).
* **Bug fixed on the way.** `sendWithBuffering(LogReplicationEntryMsg)` (the variant without metrics) registered
  the ACK future under the sequence number of the caller's message (always -1) instead of the one it assigned,
  as the metrics variant does. Every freshly sent message then replaced the previous one's future under key -1;
  a stale failed future hid the ACKs of the rest in `anyOf`, so no ACK was consumed and no progress was seen.
  It only shows with the metrics registry absent, and the new wait depends on progress being seen, so the key is
  now the assigned message's (identical for log entry sync, whose key is the timestamp).
* The wait must honour `stopSnapshotSync` between iterations (a cancel must not wait out the budget).
* The same loop replaces the wait on the empty-log path.
* Re-sending END to a sink that already processed it is safe: SNAPSHOT_SYNC state re-ACKs when
  `lastProcessedSeq == snapshotEndSeq`; after the apply the re-ACK path (4.6) answers for the same id.

Interaction with the gate: if the sink has dropped this attempt (gate closed) and the source's buffer is
large enough to have sent END, no ACK arrives, so the idle budget runs out and the source cancels, at most
once per 5 min. No sink footprint is created while denied. (A small sender window never reaches END in that
state; the data phase has its own budget, 5.1.1.)

### 5.1.1 Data phase: the same rule before END

Until this point the data phase had no clock. When the window is full `transmit()` queues
`SNAPSHOT_SYNC_CONTINUE`; every pass starts with `resend()`, which waits up to `log_reader_resend_timeout` for an
ACK and force-resends the window on a miss. `log_reader_max_retry` is read by `SenderBufferManager` but never
used, and `LogReplicationPendingEntry.retry` is never checked, so a sink that stopped acknowledging kept the source
retransmitting the same window until something outside the sender stopped it (connection down, leadership loss,
topology change, a new snapshot sync request). A sink that does not admit the attempt (gate closed, 4.5) or that
is still applying an earlier one (`ongoingApply` drop) looks exactly like that to the source.

Rule, checked in `transmit()` right after the `resend()` that opens each pass (`isDataAckStalled`):

```
progress  = dataSenderBufferManager.maxAckTimestamp > highest seen        -> clock = now
idle      = nothing is waiting for an ACK (pending queue empty)           -> clock = now
stalled   = (now - clock) >= snapshot_data_ack_idle_budget_ms (5 min)      -> snapshotSyncCancel(UNKNOWN)
```

* Same signal as the END wait: the sink answers every message, duplicates included, with the sequence number it
  processed, so a slow sink that keeps advancing resets the clock and is never abandoned. Time the source spends
  reading with nothing pending does not count.
* The clock starts at the first pass of an attempt and is cleared by `reset()`. A stop request is honoured first
  (a stopped attempt is not cancelled again).
* Cancel is the existing path: `SYNC_CANCEL`, a new sync id and `baseSnapshotTimestamp`, `reset()` drops the
  pending window. Nothing accumulates on the source: one window at most, and the abandoned attempt is not
  replayed (it carries an older snapshot and an id the FSM no longer accepts).
* Effect against a sink that denies: one new attempt per budget (about 12 per hour), each START denied again, so
  **no copy reaches the sink**; the first START after the gate opens (trim, or `maxHold`) is admitted. Admission
  latency is the same as before because every new attempt sends START immediately.
* Cost per cancel: one ERROR line (`SNAPSHOT SYNC is being CANCELED`), one replication-status write
  (`markSnapshotSyncInfoOngoing`) and a new log-tail read. `DataSender.onError` is a no-op in `CorfuDataSender`.
* Attempts admitted before the sink went quiet are bounded by the gate like any other (K).
* Not covered: a sink that is connected, ACKing nothing and not gated is now abandoned and retried every budget
  instead of being retransmitted to forever. It is still not repaired, only retried.

The sink's ACK granularity is far below the budget: `log_writer_ack_cycle_count=2` and `log_writer_ack_cycle_time=100`
in the shipped properties (without the file every message is acknowledged), and END is always acknowledged at once.
The shadow-to-regular apply is not part of either wait: it starts on a separate thread after END has been
acknowledged and the source is then in `WaitSnapshotApply`.

### 5.2 Noise

`SenderBufferManager.resend()` logs a WARN with a full stack trace on every ACK timeout, and every
resend cycle. Change **logging only**:

* first timeout of a stall: one WARN without stack trace
* while still stalled: one WARN at most every 60 s: "no ACK from sink for N s, M messages pending, oldest
  seq S, retry R"
* first ACK after a stall: one INFO with the stall duration

`SnapshotSender`'s `log.error(..., e)` on the final-ACK timeout is reduced the same way (no stack trace
for `TimeoutException`). Shared by log entry sync; no behavioural change there.

### 5.3 Completeness (a slow sink must still finish)

Bounding copies must not turn "restarts forever" into "never completes". What guarantees completion:

* **New source.** The only snapshot cancels are the idle budgets (final-ACK wait 5.1, data phase 5.1.1),
  trim/read exceptions and an external request. With the idle budgets a sink that keeps acknowledging,
  however slowly, is never cancelled. Late ACKs are not needed for this: the router drops requests after its
  5 s timeout, but the sender retransmits unacknowledged messages and the sink ACKs duplicates cheaply with its
  last processed sequence number (`SinkBufferManager.processMsgAndBuffer`), which is the progress signal.
  After END is acknowledged `WaitSnapshotApplyState` polls without a give-up, so a slow apply completes too.
  This is why the 30-minute apply give-up is excluded.
* **Gate.** Applies at START only. An admitted attempt is never gated mid-transfer: resends of its START hit the
  duplicate-id check before the gate. Denial can only delay the *start* of a sync, until reclaim or `maxHold`.
* **Old source (cannot be fixed from the sink).** It cancels 5 s after it finishes reading, whatever the sink
  is doing, and the sink cannot acknowledge END early. Against a sink that needs more than 5 s for the last
  window, an old source may not complete until it is upgraded; the gate keeps that bounded, and gating plus the
  reclaim nudge gives the sink room to recover (trim, less memory pressure), so a later admitted attempt may
  fit inside 5 s. Expected, not proven.
* **No progress for the idle budget** (sink hung, or this attempt dropped by the gate): cancelling is correct.

Required test: end-to-end with a sink that takes longer than 5 s per message. A new source must complete the
snapshot, transition to log entry sync, and leave exactly one copy; an old-source simulation (5 s final wait)
against the same sink must stay within K copies.

## 6. Plugin contract

`ISnapshotSyncPlugin`:

```java
/** Release any checkpoint/trim freeze held for an unfinished transfer and ask the checkpointer to run a
 *  cycle with trim now. Idempotent, may be called repeatedly. Must not throw. */
default void onSnapshotSyncReclaimRequested(CorfuRuntime runtime) { onSnapshotSyncEnd(runtime); }
```

* Old plugin jar on a new sink: default → `onSnapshotSyncEnd` (unfreeze only; reopening then depends on the
  periodic trigger interval).
* New plugin jar on an old sink: never called.
* `NsxLogReplicationSnapSyncer` (nsx-agent) overrides it: `unfreezeCheckpointing(runtime)` (this also
  removes the legacy-mode token during rolling upgrade) and then `freezer.instantTrigger(true)`.
  `DynamicTriggerPolicy` checks the freeze **before** the instant trigger, so the order matters.
  Failures are caught and logged (the existing freeze/unfreeze helpers already swallow after 8 attempts).

Why the nudge exists: after an unfreeze the compactor waits for its normal interval; trim happens at the
start of the **next** cycle from the previous cycle's checkpoints (`CompactorService`); a cycle left in
flight by the freeze resumes with its old cut and trims to an address below `startTail`. An instant
trigger with trim runs a cycle and trims straight after it (`CompactorLeaderServices.deleteInstantKeyIfPresent`).
The call is repeated at the nudge interval because the first instant key can be consumed by the old-cut cycle.

Freeze token expiry (verified): `isCheckpointFrozen` deletes the token once it is older than 2 h and logs
"run out of patience". Under the gate no START is admitted while denied, so nothing refreshes it. Legacy-mode
token expiry belongs to old compactors outside this repository and is not verified.

## 7. Configuration

Sink, in `/config/corfu/corfu_replication_config.properties` (read by `LogReplicationSinkManager.readConfig`,
defaults used when absent):

| Key | Default |
|---|---|
| `snapshot_admission_gate_enabled` | `true` |
| `snapshot_admission_max_copies` | `3` |
| `snapshot_admission_max_hold_ms` | `14400000` (4 h) |
| `snapshot_admission_nudge_interval_ms` | `300000` (5 min) |

Source, same file (read by the `SnapshotSender` constructor; a missing file, key or an invalid value gives the
default, an invalid value is logged at ERROR):

| Key | Default |
|---|---|
| `snapshot_end_ack_idle_budget_ms` | `300000` (5 min), `DEFAULT_SNAPSHOT_END_ACK_IDLE_BUDGET_MS` |
| `snapshot_data_ack_idle_budget_ms` | `300000` (5 min), `DEFAULT_SNAPSHOT_DATA_ACK_IDLE_BUDGET_MS` |

Note on `snapshot_admission_max_copies=1`: the latest copy always counts, so one copy is never "reclaimed" away
and a second attempt waits for `maxHold`. Use 2 or more for a gate that reopens on trim.

## 8. Failure modes

| Situation | Result |
|---|---|
| Compactor healthy | gate reopens within about one nudge interval plus a cycle |
| Compactor stuck / `CHECKPOINT_STALLED` | gate stays closed, nudges repeat, one extra copy per `maxHold`, WARN token every 5 min |
| Plugin unfreeze fails (swallowed after 8 tries) | freeze expires at 2 h, then the compactor runs; gate follows the trim mark, not the plugin |
| `getTrimMark` throws | persisted count used, DENY unless maxHold |
| Sink restart / LR leader failover | state is persisted; `rxState` starts in LOG_ENTRY_SYNC; stale-id fence drops old traffic; release is re-issued once (idempotent) |
| Topology config change | gate keys retained (exempt from reset) |
| First START after upgrade | keys absent → count 0 → ADMIT; pre-upgrade footprint is not known to the gate |
| Metadata txn fails during admission | START not admitted; source resends it |
| Old source while denied | retransmits pending messages, no cancel, resumes the same attempt when admitted |
| New source while denied | cancels after the data idle budget and starts a new attempt (new sync id, new snapshot timestamp); no copy reaches the sink; first START after the gate opens is admitted |
| Sink silent but connected, not gated | abandoned and retried every budget (was: retransmitted forever) |
| Sink clock jump / different node clock after failover | affects only the maxHold timer (hours); no safety impact |
| Admission and apply of an earlier sync race | not possible: `ongoingApply` drop precedes the gate |

## 9. Threading and cost

All gate work runs on the LR server thread already used for START processing: three small metadata reads,
one `getLogTail`, one `getTrimMark` per START that reaches the gate (resends of a denied START arrive at
the sender's resend timer, not per message). Plugin calls never run there (4.5).

## 10. Test plan

Unit (`SnapshotAdmissionGate`, no Corfu): fresh sink; count below K; count at K denied; reclaim resets to 1
and admits; `trimMark == startTail` is not reclaimed; maxHold admit and rate limit; absent/-1 keys;
trim mark unavailable; disabled flag; K=1 and K=3 boundaries.

Sink (in-process Corfu, `MetadataManagerTest` style):

* gate keys written atomically with `setBaseSnapshotStart`; not written when it returns false
* gate keys survive `setupTopologyConfigId`
* DENY: no writer reset, no `onSnapshotSyncStart`, `rxState` leaves SNAPSHOT_SYNC for a TRANSFER-phase attempt,
  untouched for APPLY, no hook call when APPLY is pending
* denied attempt's data messages are dropped and **not ACKed** (no eviction on the source)
* hazard: END of a newer sync after a dropped START gets no TRANSFER_COMPLETE; END of the completed same sync
  is re-ACKed; END after restart (no buffer manager) is dropped without exception
* hook is invoked off the LR thread, rate-limited, one in flight, shutdown cleans up
* resent START of the same attempt is admitted after trim passes `startTail`

Source: late ACK arrives within budget; router-timeout `ExecutionException` leads to resend and success;
non-final ACK keeps waiting; wrong snapshot ACK fails; ACK progress resets the idle clock (slow but advancing
sink is not cancelled); no progress for the idle budget cancels; stop flag ends the wait; the same for the
data phase (never-acknowledging sink cancelled, slow advancing sink not, stall then recovery, stop flag, new sync
restarts the clock, time with nothing pending does not count); budget configuration (default, valid, invalid);
log throttling emits one line per interval. A test must exercise the **real** router timeout path, not only
a mocked future.

Compatibility: old-source simulator (fixed window, no END wait) against a gated sink: stalls, resumes
without restart; new source against a sink without gate/fence behaviour (mock of old replies).

Plugin (nsx-agent, `NsxLogReplicationSnapSyncerTest/IT`): reclaim hook unfreezes (current and legacy token),
triggers `instantTrigger(true)`, is idempotent, End-after-End and Start-after-End are harmless, failures do not escape.

End-to-end: slow-sink injection reproducing the 5 s ACK miss; count copies and applies; assert the bound.

### 10.1 Implemented tests and results

| Class | Module | Covers |
|---|---|---|
| `SnapshotAdmissionGateTest` | infrastructure | decision logic, boundaries, lazy suppliers, trim mark failure, disabled, validation |
| `LogReplicationSinkManagerAdmissionTest` | infrastructure | admission, deny effects, stale-sync fence, END re-ACK guard, hook (off-thread, rate limit, in flight, failure, apply pending, unreadable state), config parsing, shutdown |
| `SnapshotSenderAckWaitTest` | infrastructure | END wait with a simulated sink: late/lost ACK, non-final ACK, slow but advancing sink, no progress, stalled then recovered, wrong snapshot, other failures, stop, empty log, yielding the worker thread, no resend after completion. Data phase idle budget: never-acknowledging sink, slow but advancing, stall then recovery, stop, new sync, nothing pending. Budget configuration |
| `SnapshotAdmissionMetadataTest` | test | keys persisted with the start, untouched otherwise, survive topology change and restart |
| `NsxLogReplicationSnapSyncerTest` / `IT` | nsx-agent | reclaim hook (not run in this environment, see the pull request) |

The sink tests use a package-private constructor taking the runtime and the plugin so no server is needed. The
mutation checks that were run: removing the fence, removing the `rxState` change on deny, removing the idle
clock reset, and (data phase) not resetting the clock on progress, not resetting it when nothing is pending,
ignoring the stop flag, and not clearing the clock in `reset()` each make a test fail.

Not covered by an automated test: a source and a real sink in one process (the sink needs a live Corfu log for
its writer; the pieces are covered on each side with the other simulated), the gauge (global registry), the
real router timeout path (the simulated sink fails requests with `TimeoutException` after a delay, as the router
does).

## 11. Rollout and rollback

* Two pull requests, in either order: **CorfuDB** (everything in this document except the NSX override:
  sink gate, fence, re-ACK check, source END wait and logging, plugin interface default method, tests) and
  **nsx-agent** (`NsxLogReplicationSnapSyncer.onSnapshotSyncReclaimRequested` and its tests, a separate
  repository). Order is irrelevant because the interface method has a default.
* Ship with the gate enabled; `snapshot_admission_gate_enabled=false` restores today's sink behaviour.
* Rollback to a previous version needs no cleanup: older code ignores the keys.
* Order of upgrade does not matter (section 3).

## 12. Assumptions to verify before coding

* O1. RESOLVED. `snapshot_admission_max_hold_ms` = 4 h. Checkpoint runs every 15 or 30 min, so twice the
  interval plus the 2 h token patience is at most 3 h.
Status after implementation: A1 is **verified** (`SnapshotAdmissionMetadataTest`, against an in-memory log, and
`AddressSpaceViewTest.testGetTrimMark`). A2 is still unverified (the test log is not empty after its setup); the
gate stays correct either way because the first admission has count 0 and does not look at the tail. A3 and A5 are
exercised only by the nsx-agent tests. A4 was verified and led to the key fix in 5.1. A6 holds.

* A1. After `prefixTrim(a)`, `getTrimMark()` is `a + 1` (test against a real log unit).
* A2. `getLogTail()` on an empty log returns `Address.NON_ADDRESS`; `startTail = -1` is then "no history", which
  is safe only because the first admission has count 0.
* A3. `txn.delete` of an absent key does not throw (plugin unfreeze when not frozen).
* A4. `SenderBufferManager.resend()` re-registers the END future under the same sequence key and its
  `processAcks` (`anyOf`) does not hot-loop when the END future already failed.
* A5. `getOnSnapshotSyncPlugin` closes its `URLClassLoader` after loading; confirm the new hook does not need a
  class that is only loadable from the closed loader (exercise it in the plugin IT).
* A6. Nothing else iterates or bulk-resets `LogReplicationMetadataType` beyond `setupTopologyConfigId` and `toString`
  (checked: those are the only two).

Observed and left alone: the sink's `bufferSize` is read from the property `log_reader_max_retry`
(`LogReplicationSinkManager.readConfig`), which looks like a copy-paste slip.
