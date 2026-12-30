# minicrond: design and performance decisions

## Workload and priorities

- Treat approximately **99.9999% of jobs/workers as unattended**, with **zero live-log viewers**. This is the owner's product assumption, not measured telemetry. People inspect logs mainly during setup or when something fails.
- Prefer the design that makes background execution cheaper and more reliable. **1–3 seconds of live-log display lag is acceptable**; subsecond delivery and polished live-view UX are not optimization goals.
- Decision order: correctness/security → **continuous execution of schedules and workers** → recoverable history → bounded resources and low background cost → simplicity/maintainability → on-demand diagnostic speed. Run history and run logs are important but rank below execution (owner decision, [ADR-16](docs/adr/0016-execution-first.md)).
- Display lag alone does **not** permit delayed termination, broken worker restart policies, lost accepted logs, or incorrect final state. The explicit owner-approved overload/durability exceptions below are separate decisions. Rare readers must still be prevented from exhausting or blocking the daemon.

## Owner-approved choices: 1B, 2A, 3A, 4B, 5A, 6 (execution first)

1B–5A were implemented in the merged tree `57063ba` (2026-10-06), with open items; 6 on 2026-10-22. See [ADR-8](docs/adr/0008-background-first-trade-offs.md) for scope, chosen defaults and open items, and [ADR-16](docs/adr/0016-execution-first.md) for 6.

1. **Batched log durability:** write accepted frames through to the OS/file immediately; group fsync on a roughly 1–3-second cadence with a byte limit and final sync. Preserve daemon-crash recovery. Accept recent unsynced-log loss after OS crash/power failure; storage stalls can extend that nominal window. No accepted-output buffering solely in RAM.
2. **Continue on log-storage failure:** keep the child running and drain stdout/stderr, discarding output that cannot be stored. Report missing output/storage failures when possible via bounded observations. This does not relax timeouts. (Execution-state persistence is relaxed separately by ADR-16 below.)
3. **Disk budget before retention age:** prune oldest eligible logs early under pressure. Account for all log tiers and disk headroom; quarantine needs a separate explicit policy. Never reclaim metadata or pending execution records as log space.
4. **Bounded durable queue before skipping:** queue excess execution work for later with count/byte/age limits, persist before acknowledging durable enqueue, and drain at a bounded rate. Reject explicitly when full or persistence is unavailable; expose expiry. Define replay semantics and respect definition/overlap/retry/catch-up policies, without assuming exactly-once execution.
5. **Small-server-first tuning:** benchmark roughly 1 CPU / 512 MiB, 10 workers, four concurrent jobs, and modest output. This is a planning profile, not a capacity guarantee or fixed runtime limits; child resources are additional. Favor small caches/queues and limited archive concurrency.

6. **Execution first (ADR-16, 2026-10-22):** schedules and workers keep running when the metadata database or log storage fails (full, read-only, locked, stalled). Launches, running/terminal transitions, restarts, retries and alerts never wait for a history write; history is written synchronously while storage is healthy and by a bounded background writer (1024 runs) otherwise, then dropped with a counter. Constraint violations (e.g. an already-recorded scheduled occurrence) still refuse a launch; idempotent API triggers and the durable queue still require the database. minicrond runs as a container's PID 1 with a built-in init. Do not reintroduce a database dependency on the execution path. Exception: jobs may opt in with `on_history_unavailable = "skip"` (ADR-19, 2026-10-25) to not start when their run row cannot be stored; the default stays `run`.

7. **Log archive write path (ADR-20, 2026-10-25):** in batch durability, seal and pipe EOF fsyncs join the group sync (a finished run's last ~2 s can be lost on OS crash, like a running run's). Chunks ≥ 64 KiB compressed are archived as files under `log-archive/` referenced by their row (commit before rename), not copied into SQLite. Short runs are archived in multi-run transactions.

8. **Adaptive log capture (ADR-21, 2026-11-12):** frames are written through once per pipe read (≤ 16 KiB or `sync_max_dirty`), not per frame. A run's first chunk is plain (raw zstd blocks, no encoder); past 16 KiB it is promoted to compressed chunks, and worker checkpoints release the encoder. Plain chunks are compressed once at archive time by one shared encoder; small sealed runs are handed to the archiver in memory (≤ 8 MiB). Do not reintroduce a per-run encoder for runs that never pass the plain limit.

9. **Archive on the group-sync pass (ADR-22, 2026-11-13):** queued short runs wait for the next group-sync pass (or a full batch of 32) and share one archive transaction; the pass asks the archiver first and never fsyncs a buffer it removed. Not in `"frame"` durability.

10. **Deferred history sync (ADR-23, 2026-11-13):** with `synchronous = "full"`, a run's row and terminal state are committed without their own fsync and made durable by one synced commit within about 2 s (one timer, armed only while something is unsynced) and at orderly shutdown. A daemon crash loses nothing. After an OS crash or power loss the last ~2 s of run history can be missing: a finished run can read `interrupted`, a fired run can have no row, and under `catch_up` its occurrence can run again. This is an explicit exception to "incorrect final state" above. Jobs with `on_history_unavailable = "skip"`, idempotent triggers, the durable queue and definitions keep a synced commit per write.

11. **Flat log buffers (ADR-24, 2026-11-15):** a run's buffer is `logs/<run>.json` plus `logs/<run>.NNNNNN.zst`, with no directory per run; the group sync fsyncs `logs/` once per pass. A run's files are found from its index (`open` field plus probing), and only the sweeps list `logs/`. Run ids must not contain `.`, `/` or `\`. No disk gain was measured in normal operation ([benchmark](docs/benchmarks/2026-11-15-flat-log-buffers/README.md)); it was adopted for the fsyncs it saves while the archiver is behind. Do not reintroduce per-run directories.

12. **Queue liveness and quiet edits (ADR-25, 2026-12-07):** `queue.drain_rate` paces only the backlog found at a restart; runs queued while the daemon is up start as slots free up. While metadata storage is failing, triggers without an idempotency key bypass the queue (free slot, deferred history) and an enqueue never holds the admission lock for more than 2 s. Registry edits call `Supervisor.Reconcile`, which leaves unchanged workers alone (stopped, finished and exhausted ones stay down); only an explicit reload resets them. `Compact` releases the log-database writer between vacuum steps, and prunes delete emptied runs by id. Do not pace live queue items at a fixed rate, and do not add a full `log_runs` scan to a prune batch.

13. **Run-log file I/O threads (ADR-27, 2026-12-30, Rust):** run-log file I/O, pipe pumping, readers and log maintenance run on a dedicated Tokio runtime (1 worker thread for `"batch"`, `min(CPUs, 4)` for `"frame"`, plus up to 8 on-demand blocking threads) so a hanging disk never freezes the main runtime. Every wait on a log task is bounded (1 s probe + 2 s stall, 0.1 s while stalled); after 64 abandoned logs new runs hold output in their pipes until recovery. Accepted trade-offs: ~400 MB/s single-thread cap in batch mode, children writing past the 64 KiB pipe buffer block until the stall clears, and `log_truncated` (with `log_bytes = 0`) can be set on runs whose log later completes. Do not move run-log file I/O back onto the main runtime or share blocking threads with SQLite.

**Tried and not adopted (2026-11-13):** skipping `index.json` for in-memory handoffs, releasing the concurrency slot before the terminal commit, `wal_autocheckpoint` 4000, dropping the per-fire `schedule_state` write, lazy running state (no `running` write for jobs that end within 1 s: no fsync saved, more CPU), and releasing the admission lock before the run-row insert (this one collapses the large tier into the queue). Measurements and reasons are in [docs/benchmarks/2026-11-13-happy-path](docs/benchmarks/2026-11-13-happy-path/README.md); read it before proposing them again.

**Tried and not adopted (2026-12-23, [ADR-26](docs/adr/0026-keep-pure-go-sqlite-and-zstd.md)):** replacing `modernc.org/sqlite` and `klauspost/compress/zstd` with CGo `mattn/go-sqlite3` and native `libzstd`. Pure SQLite/zstd microbenchmarks improved 1.3–2.1× and `BenchmarkDaemonLoaded` rose 28.6%, but real-disk zero-viewer daemon CPU moved only −1.8% on 5A (`active`) and −3.7% on `tier-large` (user CPU −17.7%, RSS −17.1%) because kernel syscalls dominate. Not worth giving up `CGO_ENABLED=0` static builds and memory-safe Go log handling; read ADR-26 before proposing CGo again.

Chosen defaults are in ADR-8 and ADR-9/10/11/16; they are not capacity guarantees. Still unmeasured: the 5A small-server profile, power-loss behavior of batched fsync, and numerical log-volume targets. The earlier 5 GiB disk example is not a selected default.

## System design defaults

- Keep capture, execution, recovery, and terminal persistence independent of whether anyone is watching.
- Avoid speculative live-tail payload copies/caches, per-frame fan-out, subscriber queues, polling, or viewer timers with zero viewers. Prefer stored-log cursor reads on demand. Any reader cache must be justified, byte-bounded, and released when no longer needed.
- Prefer simple bounded follow polling every 1–3 seconds. Existing SSE can remain as batched delivery with coalesced sequence hints rather than payload queues; preserve public resume/event contracts. Do not rewrite transports solely to improve live latency.
- Bound reader admission, page bytes, work, and lock occupancy. Prefer throttled/retryable diagnostics over slowing capture or process control. Keep sequence order, retention-gap reporting, and final-tail-before-done behavior correct.
- Favor bounded batching/coalescing where it reduces background CPU, allocations, wakeups, syscalls, or I/O. Define byte/time limits and EOF/seal/shutdown behavior; do not create a ticker per idle writer.
- **Visibility, file writes, fsync, and archival are different boundaries.** ADR-8 authorizes batched log fsync with its explicit power-loss trade-off, not buffering accepted output only in RAM, weakening metadata/queue SQLite durability, or changing archive commit-before-unlink ordering. Update affected log durability contracts, configuration, operations docs, and recovery tests together when implementing it.
- Keep the file-first capture/asynchronous archive architecture unless measurements justify changing it. Archive cadence follows buffer pressure, throughput, disk limits, and recovery—not viewer freshness. Reads must not wait for the next archive checkpoint to see stored output.
- Bound retries, finalizers, archive discovery/backlogs, alert work, and disk use globally, not only active job count. Prefer the approved bounded durable execution queue on overload; never hide unbounded work in goroutines, channels, or timers. Do not silently discard required state to satisfy a memory cap. Missing log output and early history deletion are allowed only under the explicit capture-failure/disk-pressure policies above.
- Alerts and their drop/error reporting must not synchronously hold execution capacity. Preserve failure evidence for later diagnosis with bounded observation work.
- Compute expensive diagnostics on demand; short-lived request-triggered caching/coalescing is preferable to always-on dashboard refresh or precomputation.
- Follow existing project structure and APIs. Prefer the smallest measured improvement over a new storage engine, service, abstraction, or concurrency subsystem.

## Evidence and validation

- Primary benchmark: active jobs/workers **with no viewers**, including sparse/bursty/chatty output, many writers, short-job completion, long-lived-worker archival, degraded storage, and retry/finalizer backlog. Keep a no-output idle control; idle results alone do not establish active capture efficiency.
- Secondary benchmark: the same workload with occasional readers, slow readers, and bounded downloads/metrics. Measure their interference with writers and process control, not just API throughput or live latency.
- Track daemon CPU, allocations/GC, retained heap, goroutines/wakeups, fsync count, write bytes, pipe/lock blocking, completion/restart latency, and disk growth. Separate daemon cost from child cost, allocated bytes from retained memory, and tmpfs from real-disk evidence.
- Run comparisons serially with repeated samples on the same toolchain/hardware/filesystem. Use real storage for durability/I/O claims. Do not claim gains from source inspection alone.
- For implementation changes, run relevant tests and normally `go test ./...`, `go test -race ./...`, and `go vet ./...`. Test cancellation, overload, tier migration, retention gaps, reconnects, and final-tail delivery when affected. State exactly what was run; do not present old audit results as new validation.

## Recording trade-offs

For a design/performance decision, record:
1. The workload and zero-viewer cost being addressed.
2. Alternatives, the chosen option, and the simpler option rejected (if any).
3. Resource bounds, overload behavior, lifecycle ownership, and durability/correctness guarantees.
4. The accepted downside—e.g. slower first read or 1–3-second display lag—and why background execution benefits.
5. Measurements/tests, remaining uncertainty, and conditions for revisiting the choice.

Use an ADR for substantial architecture/durability changes and update operational/configuration docs when contracts change. Older live-tail-oriented drafts are not a reason to optimize for constant viewers, but do not silently break public APIs or durability promises.

Past audits (`astra-audit-code.md`, `audit-claude.md`, `perf.md`, `docs/database-performance-audit.md`) and the pre-implementation `specs/` drafts were removed from the tree on 2026-10-22 because their findings were resolved or superseded; read them in git history if needed. The current sources of truth are `docs/` (including the ADRs), the checked-in schemas and the code. When auditing, distinguish severity from workload-based investment order: a viewer-only OOM risk remains serious when exposed even though reader speed is secondary.
