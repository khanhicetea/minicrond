# Operations runbook

## Data directory

Default `~/.local/share/minicrond`, or `/var/lib/minicrond` when there is no
usable HOME (`--data-dir` / `MINICROND_DATA` to change). The daemon **requires**
it to be private (group/other bits zero). An empty directory owned by the
daemon's user (a fresh container volume) is tightened to 0700 at startup; any
other non-private directory makes it refuse to start.

```
data/
├── minicrond.db          # definitions + run history + audit (SQLite, WAL)
├── minicrond-logs.db     # log archive (SQLite, WAL) — separate database
├── log-archive/<run_id>/ # archived large log chunks (files the log archive references)
├── logs/                 # live run log buffers, flat files per run (ADR-24):
│   ├── <run_id>.json      #   index: sealed chunks, final flag, capture evidence
│   └── <run_id>.NNNNNN.zst #  zstd chunks: plain, then compressed
├── minicrond.sock        # mode-0600 Unix socket (local CLI)
├── minicrond.lock        # instance lock (flock + pid)
└── initial-token        # one-time initial bearer token (mode 0600)
```

Rules of thumb:

- Never write the databases directly. SQLite runs in WAL mode; a binary
  that encounters a newer schema refuses to start (no silent downgrades).
- One daemon per data directory, enforced by `minicrond.lock`.
- Databases created by pre-0.6 development builds are refused (`not created
  by minicrond 0.6 or later`); they cannot be upgraded. Remove the data
  directory and start fresh.

## CPU and memory monitoring

Open **Monitor** (`/monitor`) for daemon and running job/worker CPU and RSS.
The page polls every 3 seconds only while visible. Linux procfs is required for
live CPU/RSS; daemon Go heap and goroutine count remain available on Darwin.
CPU 100% means one logical CPU. Job/worker live values cover the direct child,
not its descendants. The first sample has no interval CPU rate, and `—` is
unavailable, not zero. At most 256 active runs are shown; overload can refuse
monitoring with a retryable 503 rather than delaying process control.

Completed runs save kernel user/system CPU time and peak RSS in run history,
without periodic job sampling. Each worker restart/job retry has a separate
summary, shown on its run detail page. Peak RSS is not a combined process-tree
peak; exit CPU may include waited-for descendants. Live samples are not stored.
Older/unspawned/crash-interrupted runs have no resource summary. Run retention
also removes the summary; export histories separately before pruning if needed
for later aggregation. See
[ADR-12](adr/0012-resource-monitoring.md) for limits and accounting caveats.

## Hybrid log storage

Log storage is two-tier (ADR-6):

1. **Live tier** — running runs write compressed chunk files
   `data/logs/<run_id>.NNNNNN.zst` with an index `data/logs/<run_id>.json`
   (flat files, no directory per run:
   [ADR-24](adr/0024-flat-log-buffers.md)). Every accepted frame is written to the chunk file
   before the next line is read, so a daemon crash loses no accepted output.
   With `logs.durability = "batch"` (default, ADR-8 1B) the fsync is grouped:
   one shared timer, armed only while some run holds unsynced output, syncs all
   dirty buffers `logs.sync_interval` (default 2 s) after the first unsynced
   write, and a run syncs at once when it holds `logs.sync_max_dirty` (default
   1 MiB) of unsynced output. A sparse run is synced by the timer without
   another line arriving. Pipe EOF and run completion join the same group
   ([ADR-20](adr/0020-log-archive-write-path.md)): the sealed chunk, its index
   and the `logs/` directory are synced by the next group sync (one directory
   fsync per pass for all runs), or never if the archiver
   has already committed the run and removed its buffer; orderly shutdown
   always syncs. An **OS crash or power loss can lose output newer than the
   last sync**, a finished run's last output included (nominally the sync
   interval, longer if the disk stalls); a daemon crash loses nothing. Run history has the same
   window ([ADR-23](adr/0023-deferred-history-sync.md)): after a power loss a run that
   finished in the last ~2 s can read `interrupted` or be missing. `"frame"` is the strict mode: every line is fsynced before the next
   is read. `log_max` defaults to `100MiB` and bounds raw frame bytes
   in the file buffer (with `log_on_full` = `drop_old`/`drop_new`), not the
   archive. Successful archival frees buffer capacity for either policy.
2. **Archive tier** — finished runs are sealed on completion and archived
   into `data/minicrond-logs.db` by a background archiver, which then removes
   their buffer files. Run completion never waits on the archive; the sealed
   buffer stays readable until it is moved. Still-running
   workers seal+archive their chunks every `logs.worker_flush_interval`
   (default 15m). Chunks of at least 64 KiB compressed are not copied into the
   database: their row points to the file, which is renamed into
   `data/log-archive/<run_id>/`. Under load the archiver commits up to 32
   short runs in one transaction (ADR-20). Back up the whole data directory:
   the archive is the database plus `log-archive/`.

Crash-safety: buffers orphaned by a crash are salvaged into the archive at
startup, up to the last intact frame. Failed final archival leaves its buffer
on disk and is retried at the worker flush cadence, without a restart; the
same happens to sealed runs still queued at shutdown, which are archived at
the next start. At most two transfers run at once, each in batches of at most
8 MiB / 64 chunks (one oversized chunk is allowed); live writers can proceed
between batches. `GET /api/v1/daemon` reports the archive backlog under
`diagnostics.log_archive_backlog`, and connection waits for both databases
(`diagnostics.databases`, writer and read pool) to show whether SQLite is the
bottleneck.
Reads synchronize with archival (a chunk moving from buffer to archive) and share one page budget across the
database and the buffer files (the active chunk included, since it is written
through on every read from the child). The daemon keeps **no in-memory payload tail or
per-viewer queue**: a log viewer reads stored chunks on demand, so an
unwatched run costs nothing extra and a stalled viewer holds no memory.

Accepted downside of following a run (ADR-8 / audit D03): each SSE poll (every
2 s per viewer) re-decodes the active chunk from its start — up to 1 MiB of raw
output, more only for oversized lines — and holds that run's shared read lock
for the page, so the run's writer waits for the decode, once per poll per
viewer. The cost exists only while someone watches, is bounded by the 64-stream
limit and the 1 MiB page budget, and ends when the viewer disconnects; display
lag of up to about two seconds is the price of paying nothing for unwatched runs.

On-demand reads other than SSE (JSON log pages, raw downloads, run metrics) pass
one admission gate with a small slot count, a byte budget and a per-request
work deadline (`[reads]` in `docs/configuration.md`; defaults 4 slots, 32 MiB,
20 s). JSON pages carry at most about 1 MiB of payload. Metrics are computed on
request only, shared between concurrent requests and kept for about 3 seconds;
there is no background refresh, and the aggregation stops when its request is
canceled or times out. Excess requests receive a retryable `503` rather than
competing with job execution. API metadata lookups (run, definition, listings)
use the SQLite read pool instead of the single writer connection; the execution
and supervisor paths keep using the writer connection. The read pool has four
connections, the same as the default `reads.slots`, so four concurrent metrics
computations (different `range`/`buckets`) can briefly queue those metadata
lookups behind them; each is bounded by `reads.work_timeout`, and none of it
touches the writer connection. Design record:
[ADR-11](adr/0011-read-admission.md).

Log storage failures (ADR-8 2A): if writing or fsyncing a run's log fails (disk
full, I/O error), the run keeps executing and its stdout/stderr keep being
drained; output that cannot be stored is discarded. The run is flagged
`log_truncated`, the failure is logged once (not per line), and the buffer's
index records `dropped_frames`/`dropped_bytes`/`sync_failures`. Capture retries
on a fresh chunk with a growing delay (1 s up to 30 s, evaluated when the next
line arrives) and, once storage works again, writes a `system` line stating how
many lines were not stored. Lines discarded while capture is down do not
consume sequence numbers, but the frames of the one write that failed do (at
most one read of the child's output, up to 16 KiB; they may be partly on disk),
so a failure shows up as a short run of skipped sequences — which an
SSE `gap` event can report — plus the `system` line. Timeouts and stop requests
are unaffected, and so is the final status: if closing the log fails when a run
ends, the run keeps its real status (for example `succeeded`) and is marked
`log_truncated`.

Stalled log storage ([ADR-27](adr/0027-log-io-threads.md)): when writes to the
log directory hang instead of failing, schedules, timeouts, stops, restarts, the
API and new runs go on. The daemon logs `log storage is stalled` about 3 seconds
after the first run that had to wait for its log, and `log storage answers again`
when it is over. During the stall:

- A run that ends does not wait for its log. It keeps its real status, is marked
  `log_truncated` with `log_bytes` 0, and its log is completed on disk after the
  stall. In other words, `log_truncated` means the log may be incomplete *or*
  was not finalized when the run ended, so the log can turn out to be complete
  after all.
- Output waits in the child's pipes (64 KiB each on Linux) and is stored after
  the stall. Unlike failing writes (which drain and discard immediately under
  ADR-8 2A), a chatty child that writes more than 64 KiB per stream during a
  prolonged stall (for example a hung network mount) blocks on its own output
  until the stall ends; its timeout and stop still work.
- After 64 finished runs are waiting for storage, new runs hold their output in
  their pipes only, and one that ends before the stall does loses it.
- Reading run logs can fail or time out.

`SIGTERM` during a stall stops all runs as usual, then exits without closing the
databases (`shutdown step did not finish in time`). Only the disk's own delay can
hold the process longer. SQLite and the log buffers recover at the next start.

Corrupt buffers: an orphaned chunk that cannot be decoded at all is never
deleted. It is moved at once to `data/logs/.quarantine/<run>.<chunk>.zst.corrupt`,
the run's valid chunks are archived (so the run stays readable), and the sweep
reports the quarantine once. A chunk corrupt after a valid prefix has the prefix
archived and the original bytes copied to the same
`.quarantine/<run>.<chunk>.zst.corrupt` name. If the quarantine move itself
fails, the chunk stays in place and fails each sweep; after repeated failures the
whole buffer moves to `.quarantine/<run>/`, its files keeping their names. Torn tails left by a crash are still
salvaged up to the last intact frame. By default quarantined files are kept
forever and never pruned automatically: watch `quarantine_bytes`,
`quarantine_entries` and `quarantine_oldest_age_s` under
`diagnostics.log_storage.disk` (see below) and remove or repair them
deliberately. To bound them, opt in to `logs.quarantine_keep_for` (days) and/or
`logs.quarantine_max_size` (MiB): the daily log prune then deletes whole
top-level entries (a `<run>.<chunk>.zst.corrupt` file or a `<run>/` directory),
oldest first, and logs every deletion at warn level with its reason. Disk
pressure never touches the quarantine.

## Log disk budget

`log_max` bounds one run's hot buffer, not the disk; `logs.db_max_size` is a
once-a-day archive-only limit. The log **disk budget** (ADR-8 3A,
[ADR-10](adr/0010-log-disk-budget.md)) is the real bound and outranks retention
age: when it is exceeded, the oldest logs are deleted early,
even if `keep_for` / `logs.db_keep_for` have not elapsed.

Two rules, both reloadable:

| Setting | Default | Meaning |
|---|---|---|
| `logs.disk_min_free` (MiB) | `512` | Keep this much free on the filesystem of the data directory. Below it, reclaim up to 125% of it. The value is clamped to a quarter of the filesystem. `0` disables the rule. |
| `logs.disk_budget` (MiB) | `0` (off) | Cap on the log tiers: archive database **plus WAL**, sealed buffers and live buffers (not the quarantine). Reclaim starts at 90% of it and stops at 80%. |

What is deleted, oldest first: archived chunks, then sealed buffers of
completed runs still waiting for archival. For a running worker, only archived
chunks older than its newest 8 MiB (compressed) are eligible, so weeks of worker
output cannot force every other run's logs out while its recent output stays
readable. What is **never** deleted by this mechanism: live buffers, the newest
8 MiB of archived chunks of runs that still have a writer (workers), `.quarantine/`, `minicrond.db` metadata (definitions, run
records, audit, pending execution records) and anything outside the log tiers.
A run whose logs were reclaimed keeps its run record; its log reads empty.

A pass runs on the hourly retention tick, the worker-flush tick and the daily log
prune, at startup and on reload, and when the log store hints that pressure may
have changed (a chunk rotated, a run sealed, log capture failed), at most once per
10 seconds. An idle daemon runs nothing. Without pressure a pass is a single
`statfs`; the tiers are walked only when a watermark may be exceeded. If
`statfs` fails, headroom is skipped (reported as `statfs_error`) and only the byte
budget is enforced.

If everything eligible is gone and pressure remains, `diagnostics.log_storage.disk`
shows `insufficient: true` and the daemon logs one error per episode. Running
children then follow the capture-failure policy above (output is discarded, they keep
running). **Admission is not tied to disk pressure:** jobs and workers still
start normally while `insufficient` is true, and the only effect on them is that
their log output is dropped (ADR-8 2A) until space returns. Fix the cause: free space, raise
`logs.disk_budget`, or lower retention. Expect occasional shorter history during
noisy periods; this is the accepted trade-off.

### Diagnostics

`GET /api/v1/daemon` returns, under `diagnostics`:

- `log_storage.disk` — `hot_bytes`/`hot_runs`, `sealed_bytes`/`sealed_runs`,
  `archive_bytes` (database + WAL, `archive_wal_bytes` separately), `log_bytes`
  (what the budget applies to), `quarantine_bytes`/`quarantine_entries`/
  `quarantine_oldest_age_s`, `quarantine_purged_*`, the policy (`budget_bytes`,
  `min_free_bytes` effective, `free_bytes`, `total_bytes`, `statfs_error`) and the
  outcome (`pressure`, `insufficient`, `passes`, `pressure_passes`,
  `insufficient_passes`, `pruned_runs`/`pruned_chunks`/`pruned_bytes`,
  `sealed_runs_deleted`/`sealed_bytes_deleted`). Tier sizes are measured on
  demand and cached for a few seconds; polling it does not scan continuously.
  Alert on `insufficient`, on `free_bytes` approaching `min_free_bytes`, and on
  growing `quarantine_bytes`.
- `log_storage.capture` — `failures_total` (runs that entered degraded capture
  since start), `dropped_frames`/`dropped_bytes`, `sync_failures`, `active_writers`,
  `degraded` and up to ten `degraded_runs` with their error. It never waits for a
  busy writer (`unavailable` counts those skipped).
- `log_storage.maintenance` — per task (`retention`, `worker_flush`, `log_prune`,
  `disk_budget`, `quarantine_purge`): `runs`, `last_ms`, `max_ms`, `total_ms`,
  `last_at`.
- `log_storage.writer_lock_waits` — `count`, `total_ms`, `max_ms` of log writes
  that blocked on the run lock or the writer lock (behind an archive batch, a
  read page or a flush). Uncontended writes are not counted, so it costs nothing
  on the happy path.
- `terminal_persistence` — time from a run's process end to its terminal state
  being committed (`persisted`, `last_ms`, `max_ms`, `total_ms`) and
  `pending`/`pending_oldest_age_ms` for runs still retried in the background
  (should be 0).

Archive cursor reads (log pages, downloads, SSE catch-up) seek by frame sequence
(A06): the cost of a read depends on the chunks it returns, not on how many
chunks of the run precede it.

Retention:

- **Runs:** per-definition `keep_runs` (default `storage.keep_runs_default`
  = 10,000) and `keep_for` in days (default 7). Pruning a run removes its logs from
  both tiers.
- **Log archive:** chunks older than `logs.db_keep_for` in days (default 30) are
  pruned daily at `logs.db_prune_at` (default 03:30 local), in small batches.
  With `logs.db_max_size` set, the same sweep then removes the oldest chunks
  until the archive (database plus `log-archive/` files) fits that many MiB. The log disk budget (below) applies
  independently and earlier, whenever its watermarks are crossed. Afterwards freed pages are returned
  to the filesystem (incremental auto-vacuum) and the WAL is truncated.

Monitor data-directory free space (the log disk budget above reacts to
low headroom, but only by deleting logs). The main `minicrond.db` does not shrink after run retention deletes rows;
if physical reclamation is needed there, stop the daemon, back up the
complete directory, and use SQLite `VACUUM` before restarting.

## Execution queue and pending work

Design and limits: [ADR-9](adr/0009-durable-execution-queue.md); settings: the
`[queue]` section of [configuration](configuration.md). A job trigger
(`schedule`, `manual`, `retry`) that finds `scheduler.max_concurrent_runs` full
is persisted as a run with status `queued` and started later, oldest first with
round-robin fairness across definitions, as slots free up. Only the backlog
found at a restart is paced at `queue.drain_rate` per second
([ADR-25](adr/0025-queue-liveness.md)). Workers and `[[init]]` jobs are never
queued.

- **Outcomes you can see.** `queued` (waiting), then the usual run lifecycle with
  `started_at - queued_at` as the wait; or a terminal `skipped` run whose
  `end_reason` says why it never ran: `queue_expired` (waited longer than
  `queue.max_age`), `queue_full` (a limit was hit; scheduled/retry triggers only),
  `definition_removed` / `definition_disabled` (deleted, recreated, or disabled
  while queued), `retry_budget` (the definition now allows fewer retries),
  `overlap_skip`, `retry_dropped` (see below). Deleting or disabling a definition drops its queued runs at once. `POST /api/v1/runs/{id}/stop` on a queued run cancels it: status `stopped`, end reason `queue_cancelled`. A manual trigger that meets a full
  queue gets HTTP 429 `queue_full` with `Retry-After` and creates no run; if the
  queue cannot be persisted it gets 503 `queue_unavailable`. `wait=true` follows a queued run until it
  is terminal or the wait `timeout` ends (then `202` with the current run).
- **Restart.** Queued runs survive a restart; `pending`/`running` runs are marked
  `interrupted` as before and never re-queued, so a command that may have started
  is not replayed. The backlog found at startup drains at `drain_rate` into free
  slots (runs queued after the start are not counted against it) and expires
  after `max_age`, so a long outage ends with expired records, not a start storm.
  There is no exactly-once guarantee. The current definition is used when an item
  is taken (an edit applies; the run records the revision that actually ran).
- **Database outage.** The queue needs the metadata database. While it is
  failing (`diagnostics.run_history` shows degraded storage), triggers do not
  wait behind queued runs: a scheduled or manual trigger without an idempotency
  key takes a free slot directly and its history is deferred, as ADR-16
  describes. With every slot busy and history already waiting it is refused at
  once (`queue_unavailable` for a manual trigger, an error log for a scheduled
  one, both counted in the queue's `unavailable` counter; no run row). Runs queued before the outage stay
  queued and start, or expire, once the database is back, so during an outage a
  newer trigger can run before an older queued one.
- **Retries.** Failed runs wait for `retry_delay` in one in-memory scheduler,
  capped by `queue.max_pending_retries`; they are still lost on restart. Beyond
  the cap a retry is dropped with evidence: an error log, the `dropped` counter
  and a `skipped` / `retry_dropped` run (attempt N+1, linked to the failed run).
- **History writes ([ADR-16](adr/0016-execution-first.md)).** Execution never
  waits for the metadata database. If a run's row, running state or terminal
  state cannot be written, the run keeps executing (alerts, retries and worker
  restarts use the in-memory outcome) and one background history writer stores
  the missing stages in order, each item with its own 1s to 30s backoff (a
  permanently failing item never starves the others; three consecutive failures
  pause the pass). Up to 1024 runs wait there; beyond that a run's history is
  not kept (logged, counted in `diagnostics.run_history.dropped`). No
  concurrency slot is ever held for history, so `diagnostics.finalizers.inline`
  is always 0. History still waiting at shutdown is lost; a stored nonterminal
  row is marked `interrupted` by recovery.
  Exception: a job with `on_history_unavailable = "skip"` does not start when
  its row cannot be stored; it is recorded `skipped` / `history_unavailable`
  once the database recovers ([ADR-19](adr/0019-history-unavailable-policy.md)).
- **Archive discovery.** The archiver keeps at most 4096 sealed run ids in memory;
  beyond that buffers stay on disk and the idle archiver sweeps the directory to
  find them (the periodic worker-flush sweep does too).

`GET /api/v1/daemon` shows all of it under `diagnostics`: `execution_queue`
(`depth`, `bytes`, `oldest_age_s`, limits, and `expired`, `rejected`,
`unavailable`, `dropped` counters since the daemon started), `pending_retries`
(`count`, `max`, `dropped`), `finalizers` (`background`, `inline`, `max`),
`run_history` (`storage_degraded`, `read_only`, `deferred`, `dropped`, `pending`;
shown as the "Run history storage" check in the web UI's diagnostics) and
`log_archive` (`queued`, `overflow`, `overflow_total`, `sealed_runs`,
`sealed_bytes`, computed per request from a bounded directory walk). Counters
reset at restart; the `skipped` run records are the durable evidence. Run
metrics (`/api/v1/metrics/runs`) count `queued` runs under `queued`. Alert when
`depth` stays near `max_items`, `expired` or `rejected` grow, or `sealed_bytes`
keeps rising while the archiver is up.

## Alert delivery

Create/edit channels in Settings → Alert channels or the alert-channel API.
The metadata database stores **literal bot credentials in plaintext** (protected
by the data directory's 0700 and database's 0600 permissions, not encryption).
Treat `minicrond.db`, its WAL, filesystem snapshots and backups as secrets.
Token rotation must also account for old backups/WAL copies; deleting a channel
is not secure erasure. API list/save responses and audit entries redact tokens.
Save/delete reloads all channels in memory; no config polling is added.
Queued batches keep their original channel even after edit/deletion.

Alert channels are not configured in TOML: an `[[alert_channel]]` block is
rejected as an unknown key. Job/worker references must resolve before daemon
startup. The delete checkbox removes registry-owned
references atomically; config-owned definitions must be edited in the file first.
See [configuration](configuration.md#alerts) and [ADR-13](adr/0013-database-alert-channels.md).

Monitor `GET /api/v1/metrics/alerts` (`counts.failed`, `counts.dropped`,
`counts.interrupted`, and `queue_depth`). Inspect a failed run at
`GET /api/v1/runs/{id}/alerts` for per-channel attempts and the last safe
error message. These are observations, not a durable delivery queue: after a
crash, in-flight alerts are marked `interrupted` but not replayed. Test an
individual channel with `POST /api/v1/alert-channels/{name}/test`.

`counts.dropped` (queue full or channel unavailable) is recorded off the
run-completion path: pending drop observations are held in a bounded list
(256) and written by the alert batch goroutine, so a slow database delays the
record, never the run. Under sustained overload drops beyond that list are
counted in the daemon log (`alert drop observations discarded`) but not
stored.

## Shutdown

On SIGTERM the daemon stops accepting work, cancels log maintenance, signals
worker supervision and the executor, stops the scheduler (5s), then stops runs
(each run's `grace`, capped by `scheduler.shutdown_grace` when set, within a
15s stage before a forced kill), joins worker supervision (5s) and
maintenance (10s), drains alerts, and shuts down HTTP (5s). The stages before
alert drain share a 45s target; alert delivery always gets at least 5s and HTTP
and the log archiver keep small reserved slices, so the worst case is somewhat
over 45s. This is a target, not a hard guarantee: a run that survives a forced
kill, or file/fsync work that cannot be interrupted, can still overrun it. A
reload waiting on a worker's long `grace` is abandoned rather than waited for.

Log maintenance and archive calls honor the shutdown context. If a maintenance
loop still has not stopped after its 10s join, the daemon logs `maintenance
loops did not stop ... databases will be left open` and deliberately does **not**
close the SQLite databases under it; SQLite recovers from the unclosed WAL at
the next start. A trigger that races with shutdown can be refused with
`ErrShutdown` after its run row exists; that row is marked `failed`
(`start_error`) and, for API idempotency keys or scheduled occurrences, is not
replayed.

A worker whose terminal state cannot be written (storage fault) is restarted
per its policy from the in-memory outcome; the state is written in the
background. Queued runs stay queued across shutdown and are not started by it.

## Containers

The repository ships a [`Dockerfile`](../Dockerfile) and a
[Compose example](../examples/docker/compose.yaml). What matters for running
minicrond as a container's process manager:

- **PID 1.** When minicrond is PID 1 and runs the daemon, it starts the daemon
  as its only child and acts as a minimal init: it forwards SIGTERM, SIGINT,
  SIGHUP, SIGQUIT, SIGUSR1 and SIGUSR2, reaps every orphaned process, and exits
  with the daemon's status after giving leftover processes SIGTERM and up to 2 s.
  Without it, a job such as `sleep 1 & exit 0` leaves zombies that are never
  reaped (about 3 per second in tests) until the PID limit is exhausted.
  Stops ignore zombie group members. No `--init`/tini is
  needed; with one, set `MINICROND_INIT=0` (or leave it: minicrond is then not
  PID 1 and does nothing extra).
- **Stop timeout.** Shutdown sends each run its `stop_signal` and waits up to
  its `grace` (10 s by default) before killing it. Docker's default `docker stop`
  timeout is also 10 s. Either cap the grace used at shutdown with
  `scheduler.shutdown_grace` (the image's example config sets `5`), or give the
  container more time: Compose `stop_grace_period`, `docker run --stop-timeout`,
  or Kubernetes `terminationGracePeriodSeconds` of at least the largest grace
  used at shutdown plus 10 s. If the runtime kills the daemon first, nothing is
  corrupted: the next start marks the runs `interrupted` and salvages their logs.
- **Data volume.** Mount a volume at the data directory
  (`MINICROND_DATA=/var/lib/minicrond` in the image). An **empty** directory owned
  by the daemon's user is tightened to 0700 at startup (runtimes create mount
  points 0755 or 1777); a non-empty directory with group/other access is refused.
  Run one daemon per data directory: a second container on the same volume exits
  with `locked by another daemon`, so rolling deploys must stop the old
  container first.
- **Health.** `minicrond healthcheck` probes `/readyz` over the private socket
  within 3 s and exits 0 or 1 without output. Readiness does not depend on the
  databases: a failing metadata store degrades history, not execution
  ([ADR-16](adr/0016-execution-first.md)), so an orchestrator will not restart a
  daemon that is still running jobs. HTTP starts after `[[init]]` tasks finish;
  cover their duration with the healthcheck start period.
- **Storage faults.** A full or read-only volume or a locked database does not
  stop jobs or workers, and does not count against a worker's restart budget;
  check `diagnostics.run_history` in `minicrond status`. A volume that is
  already read-only at boot still starts when its metadata database is readable
  and current (opened read-only; see the troubleshooting table); an empty,
  unreadable or outdated one is fatal. If the log archive
  database cannot be opened at boot, the daemon runs on file log buffers alone.
- **Exhausted workers.** A worker that crash-loops past `max_restart_attempts`
  stays down (with an alert). Revive it with `minicrond start <name>`
  (config-owned workers accept start/stop/restart; only edits are refused) or a
  reload (`docker kill -s HUP <container>`), which leaves healthy workers
  running. Saving, importing or deleting another definition (API, UI, alert
  channels) does not revive it and does not restart a worker you stopped or one
  that finished under `restart = "never"`; editing the worker itself does. To never give up on a container's main service, set
  `restart_backoff_max` (for example `300`): the worker then keeps restarting
  with exponential backoff instead of retiring.
- **Time zones.** Zone rules are read from the system's zoneinfo (`tzdata`),
  so keep that package current; a reload picks up new rules. The binary also
  embeds the IANA time zone database, so definitions may name any zone on
  minimal images, with rules as old as the binary. Child processes still need
  zoneinfo in the image for their own `TZ` handling.
- **Output.** Job and worker output goes to minicrond's log store (UI, `minicrond
  logs`), not to `docker logs`; only the daemon's own log goes to stderr.
- **Executables.** Bare `argv` names are looked up in `/usr/bin` and `/bin`
  only; add root-owned directories such as `/usr/local/bin` with
  `scheduler.trusted_path` ([ADR-15](adr/0015-trusted-executable-path.md)).
- **Static binary.** Build with `CGO_ENABLED=0` (`make build`, the Dockerfile and
  releases do) so it runs on scratch, distroless and musl images.

## Backup and restore

1. Stop the daemon (`systemctl stop minicrond` or SIGTERM; wait for exit).
2. Copy the **complete** data directory: `minicrond.db`, `minicrond-logs.db`,
   their WAL files, `log-archive/` and `logs/` buffers together. Copying only
   `minicrond.db` does not preserve log history.
3. Restore = stop the daemon, replace the directory, start the daemon.
   Never restore into a directory a daemon is using, and never run two
   daemons against one data directory.

## Tokens

- With TCP enabled, first boot writes `initial-token` (mode 0600) exactly once — read and
  remove it after provisioning.
- Lost token: rotate locally with `minicrond token --rotate` (uses the
  Unix socket, no token needed). The old token is revoked immediately.
- The daemon status exposes a token fingerprint only — tokens are never
  stored in the registry or logs.
- Unix-only mode creates no new token and disables rotation. A pre-existing
  token hash is retained for a later return to TCP mode; rotate after that
  return if the old token is unknown.

## Unix-only and proxied operation

Set `server.tcp_enabled = false` and keep `server.unix_socket = true`, then
restart the daemon. This is a general local service option: the CLI and all
HTTP routes use `MINICROND_DATA/minicrond.sock`, while no TCP port is opened.
Keep the data directory mode 0700 and socket mode 0600. The socket accepts
the daemon UID and root; a proxy therefore needs a same-UID relay or process
identity, with access granted only to trusted operators.

If an HTTP reverse proxy serves the UI, use Unix-only mode. The proxy must
authenticate and authorize every request to the app origin, including SPA
assets, API mutations, downloads, and SSE. Deny `/api/v1/token/rotate`,
enforce CSRF/Origin checks on writes, prevent credential forwarding to other
origins, and give each daemon its own browser origin. API access permits
arbitrary job commands as the daemon UID, so treat it as full operator access.
Direct daemon responses deny framing; an embedding proxy may replace
`X-Frame-Options: DENY` and the existing CSP `frame-ancestors 'none'` directive
with a narrow framing policy, preserving the other CSP restrictions. Adding
a second CSP header does not override the original restriction.
Never grant access by trusting a caller-supplied identity header.

For an unprivileged numeric UID without a passwd entry, set an absolute
`MINICROND_DATA` and a usable `HOME` for the daemon process. Set each job's
`working_dir` and, if needed, `env.HOME` explicitly. Jobs inherit the actual
daemon UID/GID; they do not inherit an ambient `HOME`, `USER`, or `LOGNAME`
when that UID has no passwd entry. Set `env.PATH` for shell commands and
use absolute `argv[0]` paths for programs outside `/usr/bin` or `/bin`, or configure
`[scheduler] trusted_path = ["/usr/local/bin", "/usr/bin", "/bin"]` and restart.
Configured paths and executable targets must be root-controlled and non-writable
by non-root users, including symlink routes; they are revalidated on every spawn.

## Security model

- TCP is plaintext HTTP, enabled by default, and defaults to loopback. A non-loopback bind is
  rejected at load unless `server.allow_insecure_remote = true`; use that
  opt-in only behind a TLS-authenticated tunnel or reverse proxy.
- Every `/api/` endpoint and `/openapi.json` require the bearer token over TCP;
  `/healthz`, `/readyz`, and UI shell assets are public
  and disclose nothing.
- The Unix socket is mode 0600 in a 0700 data directory; daemon-UID and root
  peers are authorized by kernel credentials.
- Job/worker `secret_env` values are `env:NAME` or `file:/absolute/path`
  references resolved at spawn. Alert `bot_token` values are literal credentials
  stored in SQLite, never returned in API responses or audit entries. All API
  principals can configure destinations and replace credentials; use trusted
  admin access, TLS for remote writes, and secret-safe database backups.
- `run_as` is available only to a root daemon; in user mode jobs and
  workers always run as the daemon user.
- The daemon signals process **groups** for stop/timeout. Deliberately
  daemonized descendants can escape; minicrond is not a hostile-workload
  sandbox.

### MPTCP disabled by default

Builds embed `multipathtcp=0` through the `go.mod` `godebug` directive, so
release binaries, source builds and the container image default to ordinary
TCP for Go dialers and listeners. No runtime environment variable is needed.
An explicit runtime `GODEBUG` setting can override this default; do not enable
MPTCP on an unpatched kernel.

For an existing binary, disable MPTCP at runtime:

```sh
GODEBUG=multipathtcp=0 minicrond daemon
```

If `GODEBUG` already contains other settings, retain them and append
`,multipathtcp=0`. This is a process-level precaution against Linux MPTCP
vulnerabilities, not a kernel fix or a system-wide disable. The embedded default
does not set `GODEBUG` in job/worker environments or prevent child processes
from using MPTCP. Update the host kernel; administrators can also disable MPTCP
in the relevant network namespace with `sudo sysctl -w net.mptcp.enabled=0`
where supported. Containers share the host kernel.

### Browser XSS defenses

The UI renders job definitions, API errors, and decoded log output as React
text. ANSI log formatting uses fixed CSS classes, not generated HTML or
clickable terminal hyperlinks. The chart dependency generates SVG markup;
its text and attribute escaping must remain intact when upgrading it. Keep
untrusted values out of raw HTML, script, and URL insertion paths. CSP
supplements this escaping. In standalone mode the bearer token is held in
`sessionStorage`, which executing scripts can read; XSS could gain full
operator access, including job command execution.

The daemon sends CSP on UI, asset, API, and error responses. Scripts and
stylesheets are limited to the same origin; inline scripts, event-handler
attributes, eval, inline stylesheet blocks, objects, frames, workers, and
native form submissions are blocked. Forms use authenticated fetch calls.
Style attributes remain allowed for chart SVG and dynamic UI styling, and
data images remain allowed. `base-uri 'self'` permits the SPA's validated
`BASE_PATH` tag while blocking an external base URL.

This is an origin allowlist policy. For internet-facing deployments or
deployments with less-trusted log producers, consider a nonce- or hash-based
script policy, especially if the origin also serves other applications or
user-controlled files. Such a policy must authorize the Vite entry script
and any future imports; adding `'strict-dynamic'` without a nonce or hash
will block the app. Keep each daemon on its own origin: stricter CSP cannot
isolate applications that already share browser storage and origin access.
Test a stronger policy in report-only mode before enforcement. Trusted Types
enforcement needs compatibility work on the chart dependency's HTML sinks.
See the [OWASP CSP guidance](https://cheatsheetseries.owasp.org/cheatsheets/Content_Security_Policy_Cheat_Sheet.html).

## systemd installation

```sh
sudo minicrond service install                    # root daemon
sudo minicrond service install --user alice --port 7424
sudo minicrond service uninstall [--user alice]
```

| Mode | Unit | Config | Data dir | Port |
|---|---|---|---|---|
| root daemon | `minicrond` | `/etc/minicrond/config.toml` | `/var/lib/minicrond` | 7423 |
| per-user | `minicrond@USER` | `~USER/.minicrond/config.toml` | default (user's) | required, unique |

A hand-written sample unit is checked in at
[`examples/systemd/minicrond.service`](../examples/systemd/minicrond.service).
`--port` is required for per-user daemons so every daemon on the host binds
a unique TCP port. Service mode logs to the journal.

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `data directory must be a private directory` | `chmod 700` the data dir (or recreate it) |
| `data directory is locked by another daemon` | Another daemon owns it; stop it first |
| Daemon won't start: unknown alert channel | A definition references a channel that does not exist. Create it via UI/API or fix the reference; `[[alert_channel]]` TOML blocks are not supported |
| `not created by minicrond 0.6 or later` | The data directory was written by a pre-0.6 development build. Remove it (back it up first if needed) and start fresh |
| `non-loopback plaintext HTTP requires allow_insecure_remote=true` | Intentional; bind loopback or set the opt-in behind TLS |
| Web UI 401 | Wrong/rotated token — rotate again or re-check `initial-token` |
| Runs recorded as `interrupted` | Daemon was killed; recovery marks unobservable active runs `interrupted` at boot |
| `metadata storage is failing; runs keep executing...` | The metadata database rejects writes (full/read-only volume, external lock). Jobs and workers keep running; history is written when storage recovers. Watch `diagnostics.run_history` in `minicrond status`; `dropped > 0` means some history was lost |
| `metadata database opened read-only` / `Unix socket unavailable` | The data directory is not writable (read-only volume or mode). Jobs and workers run from the stored definitions; no history, logs, schedule state or API token can be written, the local CLI cannot connect (TCP still works when enabled), and `minicrond healthcheck` fails. Make the volume writable and restart. Boot still fails when the metadata database is missing, unreadable, or has an unsupported schema |
| `run history not recorded ... budget is full` | Storage stayed down long enough for 1024 runs' history to wait; later history is dropped until it recovers |
| Runs stay `queued` / end `queue_expired` | `max_concurrent_runs` stays full for longer than `queue.max_age`; raise the limit, shorten jobs, or raise `max_age` (see Execution queue) |
| Jobs didn't fire while daemon was down | By design (`catch_up = "none"` default); use `catch_up = "latest"` to fire the most recent miss |

## Upgrade / rollback

Stop the daemon, back up the data directory (above), replace the binary,
start. Rollback = stop, restore the directory snapshot, restore the old
binary, start. Never downgrade a live newer-schema database. 0.6.0 is the
first release with a stable schema; data directories from earlier
development builds are refused and must be recreated.

**Small or nearly full disks.** `logs.disk_min_free` is **on by default**
(512 MiB, clamped to a quarter of the filesystem). A host with less than that
free on the data directory's filesystem deletes the oldest archived logs
(completed runs' and running workers' chunks beyond their newest 8 MiB) and, if
that is not enough, sealed buffers on the first pass at startup; deleted logs
are not recoverable. Check `df` for the data directory, and either free space,
size `logs.disk_budget` deliberately, or set `logs.disk_min_free = 0` to turn
the rule off. The daemon logs one `log disk budget:` INFO line at every start
and reload with the configured and effective values (`min_free_mib`,
`effective_min_free_mib`, `filesystem_mib`, `budget_mib`, quarantine policy);
see [Log disk budget](#log-disk-budget).
