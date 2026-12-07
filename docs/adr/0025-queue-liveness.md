# ADR-25: Queue liveness, quiet registry edits and short log-database write holds

- Status: accepted (owner decision 2026-12-07: released as 0.10.0)
- Date: 2026-12-07
- Amends: [ADR-9](0009-durable-execution-queue.md) (sections 4 and 5: pacing
  and joining the queue)
- Related: [ADR-16](0016-execution-first.md) (execution first),
  [ADR-10](0010-log-disk-budget.md) (pruning and compaction),
  [ADR-8](0008-background-first-trade-offs.md) 4B

## Context

An audit on 2026-12-07 measured five places where a rare event stopped or
delayed unattended execution, which ranks above history. All numbers are from
this repository on a real disk (btrfs), no viewers.

1. **The queue never emptied.** A queueable trigger joins the queue whenever
   it is non-empty (ADR-9 section 4), and the drain started at most
   `drain_rate` (default 5) items per second (section 5). With more than 5
   triggers per second, one burst that filled the gate once left the queue
   non-empty for good: 20 triggers/s of 0.2 s jobs on 16 slots needs 4 slots;
   after one 1 s burst, 1–2 of 16 slots were in use, the queue stayed at its
   100-item limit and about 15 triggers/s were skipped `queue_full` until a
   restart.
2. **One queued run stopped everything during a database outage.** With the
   metadata database write-locked and one run queued, every scheduled trigger
   joined the queue, and each enqueue waited for the database while holding
   the admission lock: scheduled triggers took 55, 75 and 95 s, and a worker
   start behind them 95 s, with both slots free. ADR-16 says a launch never
   waits for a history write.
3. **Any registry edit reset every worker.** Saving, importing or deleting a
   definition, or saving an alert channel, ran the supervisor's full reload:
   it restarted a worker an operator had stopped, re-ran a `restart = "never"`
   worker that had finished, and revived a crash-looping worker that had
   exhausted its restart budget.
4. **Compaction stalled log capture.** `Compact` ran the whole incremental
   vacuum and WAL truncate in one hold of the log database's writer; archiving
   and therefore buffer release waited. A capture probe stalled 0.43 s after
   256 MiB was freed, 1.8 s after 1 GiB and 9.9 s after 4 GiB (16–28 ms
   without compaction).
5. **Every prune pass scanned all runs.** After deleting chunks, the size and
   disk prunes ran `deleteEmptyRuns`, a scan of every `log_runs` row, in a
   writer hold: 37 ms at 100,000 runs, 254 ms at 600,000 and 1.4 s (once
   6.4 s) at 3,000,000, when nothing was empty.

## Decision

1. **Only a restart backlog is paced.** `ResumeQueue` records how many items
   it found; that many departures (starts, drops, expiries) are paced at
   `drain_rate`. Items queued while the daemon is up start as soon as a
   capacity slot is free. The storm ADR-9 guards against is the one after
   downtime; in normal operation `max_concurrent_runs` is the bound, and it
   was already the bound for triggers that found a free slot.
2. **The queue is bypassed while metadata storage is failing.** With the
   storage breaker open (ADR-16), a trigger without an idempotency key does
   not join a non-empty queue: it takes a free slot and its history is
   deferred. With no slot free, one enqueue is tried as the recovery probe;
   while deferred history is already waiting it is refused at once
   (`ErrQueueUnavailable`, counted). An enqueue is limited to 2 s
   (`createRunTimeout`, the limit a run-row insert already had) and its
   failure opens the breaker.
3. **Registry edits reconcile, reloads reset.** `Supervisor.Reconcile` leaves
   a worker whose definition is unchanged exactly as it is, including down.
   A new or changed worker is started, which lifts its own hold and
   exhaustion. `Supervisor.Reload` (SIGHUP, the reload API) keeps its
   meaning: an explicit operator reset.
4. **Compaction releases the writer between steps.** Each vacuum step and
   the final WAL truncate is its own short hold of the writer.
5. **Prunes delete the runs they emptied.** A prune batch returns the run ids
   it touched and deletes those left without chunks in the same transaction.
   The age prune keeps one full scan per pass (daily) for rows emptied any
   other way.

Rejected:

- *Raise the default `drain_rate`* (1000 recovers in 2 s in the measurement):
  it moves the threshold and gives up the restart protection the setting
  exists for.
- *Let a trigger take a free slot whenever one exists, queue or not*: simpler,
  but newer work would overtake older queued items in normal operation, which
  ADR-9 forbids.
- *Release the admission lock around the enqueue*: tried for run-row inserts
  on 2026-11-13 and not adopted (it collapses the large tier into the queue).
- *Diff definitions in the daemon instead of the supervisor*: the supervisor
  owns holds, exhaustion and the loops, so the comparison belongs there.

## Guarantees and bounds

Unchanged: the queue's count, byte, per-job and age limits; persist before
acknowledging an enqueue; an item that may have started is never re-queued;
FIFO per definition and round robin across definitions among queued items;
idempotent triggers always require the database; overlap, retry and catch-up
policies; constraint violations still refuse a launch.

- Starts per second from a restart backlog: at most `drain_rate`, as before.
- Concurrent runs: at most `max_concurrent_runs`, as before.
- Time a trigger can hold the admission lock for an enqueue: 2 s, once per
  outage while history is pending (later ones are refused without a write).
- `Reconcile` keeps one remembered definition per worker that has settled
  (stopped, finished or exhausted), removed when the worker is deleted,
  disabled, changed or started.
- A vacuum step and a prune batch are each one bounded writer hold; total
  compaction work is unchanged.

## Accepted downsides

- After a burst, queued items start as fast as slots free up instead of 5 per
  second. Children are bounded by `max_concurrent_runs` only.
- During a database outage a new trigger can run before an older queued one,
  and `on_overlap = "skip"` is judged from memory as for any degraded launch.
  Queued items wait for the database; they expire at `max_age` as before.
- While the breaker is open and history is pending, overflow triggers are
  refused instead of queued, even if the failure is partial and an enqueue
  would have succeeded. The refusal is explicit and counted.
- A worker that is down stays down across unrelated edits. Operators who
  relied on "save any job" to revive a worker must start it, edit it or
  reload.
- Between compaction steps another writer can commit, so a compaction pass
  can take longer in total and the file shrinks in steps.

## Measurements

Same machine, toolchain and filesystem as the audit, run serially after the
change:

| | Before | After |
| --- | --- | --- |
| Queue after one burst, 20 triggers/s | pinned at 100, ~15 skips/s, 1–2 of 16 slots used | empty in 2 s, 0 skips, 4 of 16 slots used |
| Trigger with database locked, 1 queued | 55 / 75 / 95 s | under 10 ms |
| Worker start behind them | 95 s | under 10 ms |
| Longest capture stall, 1 GiB freed | 1.8 s | 43 ms (control 48 ms) |
| Longest capture stall, 4 GiB freed | 9.9 s | 132 ms (control 42 ms) |
| Empty-run cleanup per prune batch | full scan, 37 ms–1.4 s | by id, 0.6–1.1 ms |

The by-id figure is from the audit's comparison query, not a rerun.

Tests added: `TestLiveQueueDrainsAtCapacityNotDrainRate`,
`TestQueuedRunDoesNotBlockExecutionDuringOutage`,
`TestReconcileLeavesUnchangedWorkersAlone`; changed:
`TestResumedBacklogIsRateBoundedAndExpiresStaleItems` (now resumes a real
backlog), `TestSustainedFailuresWithDegradedMetadataStayBounded` (accepts the
explicit refusal). `go vet ./...`, `go test ./...` and `go test -race ./...`
were run on 2026-12-07; all pass except
`TestConfiguredTrustedLookupDoesNotUseAmbientPATH`, which fails the same way
on the unchanged tree on a host where `/usr/sbin` is a symlink to `/usr/bin`.

Not measured: the 5A small-server profile, ext4 or xfs, and a production-size
metadata database.

## Revisit when

- A burst of queued starts is shown to hurt a small server: pace live items
  too, but at a rate derived from capacity, never a fixed rate below arrival.
- Operators want queued items to keep their place during an outage.
- Partial storage failures turn out to be common enough that the immediate
  refusal loses work an enqueue would have kept.
