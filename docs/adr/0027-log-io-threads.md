# ADR-27: Run-log file I/O on its own threads (Rust)

- Status: proposed, implemented in `rust/`. The owner asked for the freeze to be
  fixed on 2026-12-30; the trade-offs below have not been reviewed yet.
- Date: 2026-12-30
- Applies to: the Rust port only (see "Go" below)
- Related: [ADR-16](0016-execution-first.md) (execution first),
  [ADR-8](0008-background-first-trade-offs.md) 1B and 2A,
  [ADR-20](0020-log-archive-write-path.md), [ADR-21](0021-adaptive-log-capture.md)

## Context

ADR-16 says that schedules and workers keep running when log storage stalls. In
the Rust port they did not: one log write that hung stopped the whole daemon for
as long as the hang lasted.

Opening a run's log, its system lines, the pipe pump and the seal all ran inline
on Tokio's worker threads. A worker that blocks in `write(2)` right after it
polled the I/O driver leaves that driver without a thread: the other workers
sleep on futexes and nobody sees timers, child exits or API requests. More
workers do not help, and a server with one CPU has only one.

Failing disks (errors, full) were handled. Hanging ones were not: a dying drive,
a lost network volume, a hypervisor pause, a device whose write queue is blocked.

## Decision

1. **Log file I/O runs on a small runtime of its own** (`src/logio.rs`): one
   thread, plus up to 8 blocking threads that exit when idle. With
   `durability = "frame"` it has as many threads as CPUs, at most 4, because each
   write there waits for an fsync. It starts with the first run or log read, and
   keeps its size if `durability` is changed by a reload.
2. **One task per run owns its log from creation to seal** (`RunLogTask`). The
   run sends it system lines and "finish" and waits for one result. The main
   runtime does no log file I/O and takes no lock that is held during it.
3. **Every wait for it is bounded.** After 1 s the run asks its log task for a
   sign of life; with no answer for 2 s it gives up on the log, not on the run:
   the real status is recorded, `log_truncated` is set, and the task finishes the
   log when the disk is back. While all log threads are known to be stuck, later
   runs wait 0.1 s.
4. **What a stall leaves behind is bounded.** After 64 abandoned logs, a new run
   keeps its output in its pipes on the main runtime until the stall ends. It
   gets its log then; if it ends before that, its output is lost and logged.
5. **Log readers and log maintenance use the same runtime's blocking threads**, so
   they cannot use up the ones that database calls need. A read keeps its
   admission slot until it really ends.
6. **Shutdown steps that touch the disk are bounded.** After the first one that
   times out, the databases are left open, as already happened when a maintenance
   loop was stuck. SQLite recovers at the next start.

Rejected:

- *`spawn_blocking` for each pipe read*: two thread handoffs per read, and a
  stall fills the 8 shared blocking threads, which stops database calls instead.
- *`block_in_place`*: a handoff per write, the same shared threads, and it panics
  on the one-CPU runtime.
- *Moving only the pump*: creating, sealing and even reading a run's byte count
  wait on the same lock as a stalled write.
- *Several log threads with batched durability too*: keeps the old capture limit,
  but costs more CPU and context switches at normal load (see below).
- *Reading and discarding output during a stall*, as when writes fail: a stall
  often ends by itself, and output that waits in the pipe is not lost.

## Bounds

- Threads: 1 log thread (`"frame"`: `min(CPUs, 4)`), up to 8 blocking ones on
  demand. None wakes up while idle; the only timer belongs to a run that waits for
  its log.
- A run whose log is stuck ends at most about 3 s later than it would have, 0.1 s
  once the stall is known. Descendants that hold the pipes still get 5 s. A seal
  that hangs is a stuck task like any other, so it gets 3 s instead of 5 s.
- An abandoned log holds two pipes, one file and a small writer, at most 64 plus
  the runs that were active when the stall began.

## Accepted downsides

- `log_truncated` can be set, with `log_bytes` 0, on a run whose log turns out to
  be complete after the stall.
- A child that prints more than its pipe holds (64 KiB per stream on Linux) blocks
  on its own output until the stall ends. ADR-8 2A promises to keep draining, but
  only failing writes do that. Go behaves the same way.
- A run's output is handled on another thread than its process, which costs a few
  more context switches per run.
- One thread stores about 400 MB/s for all runs together, less than half of what
  four runtime threads could. Children that print faster wait on their pipes.

## Go

From its source, not tested: the Go daemon cannot freeze this way, because a
goroutine in a blocked system call costs only a thread. Its `launch` and
`sealLogs` do wait for the disk without a limit, so a run there can neither start
nor finish during a stall. Nothing in Go was changed.

## Measurements

Machine: 8 CPUs, btrfs on a virtual disk, no log viewers. "Before" is the same
tree without this change.

**During a stall.** A preloaded library made every file call that changes the
`logs` directory hang for 25 s, under a real daemon with four chatty workers, a
crash-looping worker, a 1 s job and a job with a 2 s timeout:

| | Before | After |
| --- | --- | --- |
| Starts of the 1 s job | 0 | 21 |
| Restarts of the crash-looping worker | 0 | 13 |
| Longest run of the job with a 2 s timeout | 26.6 s | 5.0 s |
| `GET /readyz` answered | 1 of 4, others timed out at 3 s | 25 of 25, under 10 ms |
| API trigger | no answer in 12 s | accepted at once |
| `SIGTERM` while the whole data directory hangs | still running after 60 s | exits in 14–19 s |

The results are the same with the daemon on one CPU. With the whole data directory
hanging, jobs, workers and timeouts go on as in the table; the API trigger waits
(see "Not covered").

**At normal load.** `scripts/bench-5a`, 30 s windows after 8 s of warm-up, three
runs each, serial, order reversed every round, median [min-max]:

| | `active` before | after | `tier-large` before | after |
| --- | --- | --- | --- | --- |
| Daemon CPU, ms/s | 6.2 [6.2-6.4] | 6.2 [6.1-6.6] | 46.3 [46.3-49.4] | 46.6 [45.7-46.8] |
| Context switches/s | 194 [163-211] | 199 [195-222] | 1,629 [1,595-1,634] | 1,647 [1,633-1,716] |
| RSS, MiB | 15.3 | 16.0 | 28.8 | 29.3 |
| Threads | 18 | 20 | 22 | 24 |
| Schedule to child start, p50, ms | 9.7 | 9.9 | 107 | 104 |
| Child exit to end of run, p50 / p95, ms | 0.42 / 0.62 | 0.44 / 0.51 | 0.35 / 0.96 | 0.48 / 4.0 |

Ten idle workers (`idle-sleepers`, two runs, measured with two log threads) use no
CPU before or after. With two log threads `tier-large` took 17% more context
switches and about 7% more CPU than before.

**Heavy output**, three runs each: six workers that print 60 MB each took 0.30 s
before, 0.89 s with one log thread and 0.32 s with four. With
`durability = "frame"`, eight workers with 1200 lines each took 3.9 s before,
5.8 s with one thread and 3.6 s with four, hence the exception for that mode.

**Tests added:** `test_stalled_log_disk_does_not_stop_execution` (and the same on
one CPU), `test_one_stuck_log_leaves_the_others_alone`,
`test_long_log_stall_holds_new_logs_back`, `test_shutdown_ends_during_a_log_stall`,
`test_pipes_held_by_a_descendant_are_closed`, `test_run_log_can_be_finished_twice`
and two in `logio`. They block a real `write(2)` on a full pipe. Changed:
`test_stalled_startup_line_does_not_hold_the_run` (was
`test_stalled_startup_log_releases_output_gate`): output is no longer stored ahead
of a start line that hangs, it is stored after it. The whole Rust suite (348
tests) passes.

## Not covered

- Starting a program from a stalled disk: `spawn` waits for `exec` on a main
  runtime thread. A hung network mount that holds the commands themselves can
  still stop the daemon.
- A stalled *metadata* database: scheduled runs go on (ADR-16), but an API trigger
  waits, because its definition is read over the database's writer connection, in
  Go too.
- No test was made with a real hanging device. The stall was simulated by making
  the daemon's file calls hang.

## Revisit when

- Children that block on full pipes during a stall turn out to hurt: drain and
  discard after a grace time.
- Log threads show up in profiles at normal load.
