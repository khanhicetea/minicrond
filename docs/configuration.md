# Configuration reference

minicrond has two configuration surfaces:

1. **Bootstrap config** — the strict-TOML file the daemon loads at startup
   (`minicrond.toml` by default). It configures the *daemon*: server,
   scheduler, storage, logs, job defaults, and optional
   config-owned `[[init]]`, `[[job]]`, and `[[worker]]` entries. Unknown fields are errors.
2. **Registry** — jobs, workers, and alert channels created/edited in the web UI or via the API.
   Their source of truth is SQLite. Jobs and workers
   can be round-tripped through TOML bundles with `minicrond import` /
   `minicrond export`. Import is an explicit copy; imported files are not
   linked or watched. Config-owned definitions are mirrored into SQLite for
   scheduling and run history; the main TOML file remains authoritative for them.

---

## Bootstrap config

```toml
[server]
bind = "127.0.0.1:7423"        # host:port; loopback enforced unless opted out
tcp_enabled = true             # false: serve only the private Unix socket
unix_socket = true             # mode-0600 local socket, token-free CLI access
allow_insecure_remote = false  # required true for a non-loopback bind

[scheduler]
timezone = "UTC"               # IANA name; default schedule timezone
max_concurrent_runs = 32       # global gate across all definitions
shutdown_grace = 0             # seconds; caps each run's grace at daemon shutdown (0 = definition grace)
# trusted_path = ["/usr/local/bin", "/usr/bin", "/bin"] # optional; restart to change

[queue]                        # durable queue for triggers that find the gate full (ADR-9; restart to change)
enabled = true                 # false: over-capacity triggers are skipped (queue_full) as before
max_items = 100                # total queued runs (1..10000)
max_per_job = 25               # queued runs per definition (1..max_items)
max_bytes = 256                # ceiling on accounted queue payload, KiB (1..65536); ~250 B per item
max_age = 900                  # seconds a run may wait before it expires (1..604800)
drain_rate = 5                 # after a restart: queued runs started per second at most (1..1000)
max_pending_retries = 500      # retries waiting for retry_delay (1..100000)

[storage]
keep_runs_default = 10000      # default per-definition run history length
keep_for_default = 7           # default per-definition run age retention, days
audit_keep = 10000             # audit-log rows kept
synchronous = "full"           # SQLite fsync policy: "full" or "normal" (restart)

[logs]
backend = "file"               # only "file" is supported
max_line = 256                 # single log line cap in KiB (1..16384)
worker_flush_interval = 15     # seal+archive cadence for running workers, minutes
db_keep_for = 30               # log-archive age budget, days (rolling)
db_prune_at = "03:30"          # daily prune sweep, local time HH:MM
db_max_size = 0                # log-archive size budget, MiB (0 = none, max 1073741824)
durability = "batch"           # log fsync policy: "batch" or "frame"
sync_interval = 2000           # batch: ms until dirty log buffers are fsynced (100..60000)
sync_max_dirty = 1024          # batch: KiB of unsynced output that forces an fsync (1..65536)
disk_min_free = 512            # keep this much free on the data-dir filesystem, MiB (0 = off)
disk_budget = 0                # cap on archive+WAL+buffers, MiB (0 = none, max 1073741824)
quarantine_keep_for = 0        # delete quarantined log data older than N days (0 = keep)
quarantine_max_size = 0        # cap quarantined log data, MiB (0 = no cap)

[reads]                        # expensive diagnostic reads (restart)
slots = 4                      # JSON log pages, raw downloads and metrics running at once (1..64)
budget = 32                    # MiB of estimated working set shared by those reads (8..4096)
work_timeout = 20              # seconds one request's read/aggregation may run (1..300)

[defaults]
shell = "/bin/bash"           # optional defaults for newly saved jobs/workers
retry_delay = 15                # seconds

[[init]]
name = "prepare"
command = "./prepare.sh"     # runs synchronously on every daemon start

[[worker]]
name = "api"
command = "./start-api.sh"   # supervised after init tasks succeed
restart = "always"

[[job]]
name = "cleanup"
schedule = "0 3 * * *"
command = "./cleanup.sh"
```

### Field notes

Numeric durations and sizes use fixed units, not strings such as `"10s"` or
`"100MiB"`: definition `timeout`, `grace`, job `retry_delay`, worker
`restart_delay` / `healthy_after`, and alert `batch_window` are seconds;
`logs.worker_flush_interval` is minutes; retention `keep_for`,
`storage.keep_for_default`, and `logs.db_keep_for` are days. `log_max` is MiB;
`logs.max_line` is KiB. Cron schedules and `@every 1m` are strings, as is
the `logs.db_prune_at` clock time (`"HH:MM"`). Counts such as `keep_runs`
and `max_concurrent_runs` are unitless.

- `server.tcp_enabled` — defaults to `true`. Set `false` for a Unix-only
  daemon; `unix_socket` must then remain enabled. `bind` is unused in that
  mode. Changing either listener setting requires a daemon restart.
- `server.bind` — when TCP is enabled, a non-loopback host is rejected at load time unless
  `server.allow_insecure_remote = true`. TCP is plaintext HTTP; use the
  opt-in only behind a TLS-authenticated tunnel or reverse proxy.
- `MINICROND_BASE_PATH` — optional daemon environment variable for serving the API and
  web UI below a URL prefix, such as `/tools/minicrond`. It must start with `/`
  and contain URL path segments made of letters, digits, `-`, `_`, `.`, or `~`.
  A trailing slash is accepted. The prefix applies to both TCP and Unix
  socket routes, including `/healthz`, `/readyz`, and `/openapi.json`.
  Set the same variable for local Unix-socket CLI commands, or include the
  prefix in `MINICROND_URL` for HTTP CLI commands. Restart the daemon after
  changing it. The former `BASE_PATH` variable is ignored; there is no fallback.
- `MINICROND_ALLOW_IFRAME` — optional daemon environment variable to allow
  embedding the web UI in an iframe, for example `MINICROND_ALLOW_IFRAME=1`.
  Unset, empty, or whitespace-only values and `0`, `false`, `f`, `no`, `n`,
  or `off` keep embedding blocked (case-insensitive, with surrounding
  whitespace ignored). Any other value enables embedding by omitting
  `X-Frame-Options` and CSP's `frame-ancestors` directive. Restart the daemon
  after changing it.
- `MINICROND_PROFILE` — optional environment variable selecting the runtime
  profile (`default` when unset/empty, or `minimal`, case-insensitive; unknown
  values fail fast on `daemon` and `validate`). `MINICROND_PROFILE=minimal`
  tunes `minicrond` for high-density per-container sidecars ([ADR-28](adr/0028-minimal-profile.md)):
  single-thread Tokio runtime, lazy `minicrond-logs.db` and ADR-27 log threads,
  idle-exiting archiver/sync threads, bounded SQLite caches with 30 s idle
  reader reaping, Linux `timerfd` clock-jump sleeps, deferred startup sweeps,
  and a 7 s staged shutdown budget. When omitted in `minicrond.toml`, it also
  lowers container-sized defaults to `scheduler.shutdown_grace = 5`,
  `scheduler.max_concurrent_runs = 8`, `reads.slots = 2`, `reads.budget = 8`,
  `queue.max_items = 32`, `queue.max_per_job = 8`, and
  `queue.max_pending_retries = 64` (explicit values in `minicrond.toml`,
  including `scheduler.shutdown_grace = 0`, always win; `logs.disk_budget`,
  `logs.db_max_size`, and `logs.disk_min_free` are unchanged). Restart the
  daemon after changing it.
- `scheduler.shutdown_grace` — seconds (0..3600, default 0). When positive,
  a run stopped because the daemon is shutting down gets at most this long
  after its `stop_signal` before SIGKILL, instead of its own `grace` (a shorter
  `grace`, including 0, is kept). Use it to fit a container runtime's stop
  timeout: `5` suits Docker's default 10 s. Ordinary stops, timeouts and
  reloads still use each definition's `grace`. Applied on reload.
- `scheduler.trusted_path` — optional ordered list of 1–32 absolute executable
  search directories. Omission preserves `/usr/bin:/bin`; an empty list is invalid.
  For example, `["/usr/local/bin", "/usr/bin", "/bin"]` supports official container
  toolchains. Directories, executable files and **all traversed symlink paths and
  ancestors** must be root-owned and not group/other writable. This conservative
  policy also rejects user-owned read-only directories (their owner could chmod
  them) and writable POSIX ACL masks. Root is the trusted administrator, not a
  sandboxed job identity; non-root jobs cannot replace trusted executables.
  Validation happens at bootstrap and again on spawn. Relative paths, missing
  directories, colon-containing paths and unsafe symlink routes are rejected.
  Changing this setting requires daemon restart. Explicit absolute executables
  retain their existing semantics; `run_as` still requires a root daemon.
- `scheduler.max_concurrent_runs` — 1..1024. When the cap is reached,
  job triggers (`schedule`, `manual`, `retry`) are queued durably, see
  `[queue]` below; `[[init]]` startup jobs are never queued. See `catch_up`
  below for how missed fires are handled.
- `[queue]` — the bounded durable execution queue ([ADR-9](adr/0009-durable-execution-queue.md)).
  A queued trigger is a run with status `queued`, persisted before the trigger is
  acknowledged and started later, oldest first with round-robin fairness across
  definitions, only into a free `max_concurrent_runs` slot. The backlog found at
  a restart is also limited to `drain_rate` starts per second; runs queued while
  the daemon is up are not paced ([ADR-25](adr/0025-queue-liveness.md)). A run that waits longer than `max_age` becomes
  `skipped` with end reason `queue_expired`. When `max_items`, `max_per_job` or
  `max_bytes` is reached a manual trigger is refused (HTTP 429 `queue_full`) and a
  scheduled/retry trigger is recorded `skipped` / `queue_full`. Items survive a
  restart (a restart never re-queues a run that may have started); the current
  definition is used when an item is taken, and a deleted/disabled one is dropped
  (`skipped` / `definition_removed` or `definition_disabled`). `enabled = false`
  restores the old skip-on-full behavior (items already queued still drain or
  expire). `max_pending_retries` bounds retries that
  are waiting for `retry_delay`; an overflowing retry is dropped with a
  `skipped` / `retry_dropped` run. Workers and `[[init]]` jobs are never queued.
  `max_bytes` is a safety ceiling on the accounted payload (the identity strings of each item plus a fixed overhead, roughly 250 bytes per item, not real on-disk bytes), so with defaults `max_items` (100) is reached long before it; it only matters if you raise `max_items` a lot. A zero numeric value selects its default. Changing any `[queue]` value requires a
  daemon restart.
- `logs.db_keep_for` / `logs.db_prune_at` — the SQLite log archive has a
  rolling age budget; chunks older than `db_keep_for` are pruned once a day
  at `db_prune_at` (scheduler timezone). Pruning deletes in small batches,
  then returns the freed space to the filesystem and truncates the WAL.
  Job runs, logs included, are also deleted by run retention
  (`keep_for`/`storage.keep_for_default`), so a job's logs are kept for the
  shorter of the two budgets.
- `logs.db_max_size` — optional size budget for the log archive, in MiB. When
  the archive's used space (database pages plus the chunk files in
  `log-archive/`) exceeds it after the age prune, the oldest chunks are
  removed until it fits. `0` (the default) disables the budget; values
  above 1073741824 MiB (1 PiB) are rejected so the byte conversion cannot wrap.
- `logs.durability` — `"batch"` (the default) writes every log line to the
  buffer file before accepting the next one, so a daemon crash loses nothing,
  but fsyncs as a group (see `logs.sync_interval` and `logs.sync_max_dirty`),
  the end of output and the run's final chunk included (ADR-20).
  An OS crash or power loss can lose output newer than the last sync, a
  finished run's last output included —
  nominally `sync_interval`, longer if the disk stalls. `"frame"` is the strict
  mode: it fsyncs every line; a child that prints faster than the disk can sync
  (a few hundred lines per second on many disks) is then slowed down, because
  it blocks writing to its full pipe. Reloadable; applies to runs started
  afterwards (in the Rust daemon, the dedicated log-I/O runtime keeps its
  startup thread count — 1 for `"batch"`, up to 4 for `"frame"` — until
  restart, and logs a warning on reload when that count differs; see
  [ADR-27](adr/0027-log-io-threads.md)).
- `logs.sync_interval` — batch durability: milliseconds between the first
  unsynced log write and the group fsync of every dirty run buffer (default
  2000, range 100–60000). One timer is shared by all runs and exists only while
  some run is dirty; idle runs and an idle daemon schedule nothing. Reloadable.
  `0` selects the default and does not disable batching or syncing; values below
  100 are rejected. Use `logs.durability = "frame"` for per-line fsync.
- `logs.sync_max_dirty` — batch durability: KiB of unsynced output after which a
  run's buffer is fsynced immediately (default 1024, range 1–65536). Reloadable.
  `0` selects the default and does not mean "no limit".
- `logs.disk_min_free` — MiB of free space to keep on the filesystem holding the
  data directory (default 512). Below it the oldest logs are
  deleted early, ahead of retention age, until free space reaches 125% of it; the
  value is clamped to a quarter of the filesystem. Omitted selects the default;
  an explicit `0` disables the rule (unlike `sync_interval`, where `0` means the
  default). Reloadable. See [operations](operations.md#log-disk-budget).
- `logs.disk_budget` — optional cap, in MiB, on everything the log tiers occupy:
  the archive database and its WAL, sealed buffers and live buffers (not the
  quarantine). Reclamation of the oldest logs starts at 90% and
  stops at 80% of it. `0` (the default) sets no byte budget; values above
  1073741824 MiB are rejected. Unlike `logs.db_max_size` it is enforced whenever
  pressure may have changed, not once a day, and it never deletes live buffers,
  the newest 8 MiB of a running worker's archived chunks, quarantine or metadata. Reloadable.
- `logs.quarantine_keep_for` / `logs.quarantine_max_size` — opt-in purge of the
  quarantine of corrupt log chunks, applied by the daily log prune: entries older
  than that many days, then the oldest entries until the rest fits that many MiB.
  Both default to `0`: keep everything (and only report its size). Every deletion
  is logged. Reloadable.
- `reads.slots`, `reads.budget`, `reads.work_timeout` — shared admission for
  the expensive on-demand reads: `GET .../log` pages, `GET .../log/raw`
  downloads and `GET /api/v1/metrics/runs` (the SSE follow stream has its own
  64-stream limit). A request needs one of `slots` and a share of `budget` (a
  log page or download is estimated at 4 MiB, a metrics computation at 8 MiB,
  so the default 32 MiB admits at most four of them). The budget is a second,
  independent limit: at the defaults it never binds before `slots` does, and it
  only matters when it is lowered or `slots` is raised (the per-request figures
  are fixed estimates, not measurements; one frame near `logs.max_line` can
  exceed a page's estimate); it queues for up to
  0.5 s, then is refused with `503` and `Retry-After: 1` (`read_busy`). Waiting
  requests are themselves capped at four per slot. `work_timeout` bounds the
  read or aggregation of one request (one page for a download), answering `503`
  `read_timeout` when exceeded; it is separate from the socket write deadline,
  which is renewed for the response. A raw download holds its slot until it
  finishes, so a slow client occupies one slot; a stalled one is cut off by the
  write deadline. At most `max(1, slots-1)` downloads run at once and a further
  one is refused immediately (`503 read_busy`), so downloads cannot lock out
  JSON pages and metrics (with `slots = 1` a download necessarily does). Defaults suit about 1 CPU / 512 MiB. `0` selects the default.
  Changing them requires a daemon restart (reload rejects the change).
- `storage.synchronous` — SQLite synchronous mode for `minicrond.db` and
  `minicrond-logs.db`. `"full"` (the default) fsyncs every commit. `"normal"`
  saves one fsync per commit and stays consistent after a crash, but can lose
  the most recent commits on power loss. Requires a daemon restart. With
  `"full"`, a run's metadata writes are still committed without their own
  fsync: the `running` transition and the schedule's last/next fire (ADR-18),
  and the run row and terminal state
  ([ADR-23](adr/0023-deferred-history-sync.md)). All survive a daemon crash
  and become durable with the next full commit, at most about 2 s later.
  After an OS crash or power loss the last ~2 s of run history can be missing:
  a finished run can read `interrupted`, a fired run can have no row, and under
  `catch_up` its occurrence can run again. A job with
  `on_history_unavailable = "skip"` keeps a synced commit for its run row and
  terminal state. Definitions, the durable queue and idempotent triggers are
  always fully synced.
- `[defaults]` fills omitted common fields when a job or worker is created/updated through the API
  or imported. Explicit definition values take precedence; bundle `[defaults]` takes
  precedence over bootstrap `[defaults]`. Values are persisted in the registry;
  changing bootstrap defaults does not retroactively change stored definitions.
  Newly omitted fields on save/import inherit defaults; explicit stored values win.
  Workers inherit common settings such as `env_base` and `working_dir`, not job retries.
  Zero-valued numeric fields use their defaults (as with bundle defaults).
- `[[init]]` entries run once per daemon start, in file order, before workers
  start and before HTTP is ready. A failed init stops daemon startup. They do
  not rerun on reload. Disabled init entries are skipped.
- Config-owned `[[job]]` entries require a schedule; `[[worker]]` entries use normal supervision.
  Names must be unique across init, job, worker, and registry definitions.
- Reload: `SIGHUP` or `minicrond reload` re-reads the main config and syncs
  its definitions. Removed config-owned entries are disabled and hidden; their
  run history is retained. Listener changes still require a restart.
- Config-owned entries appear in the UI as view-only. API edits, deletion,
  enable/disable, import takeover, and manual job triggers are rejected;
  config-owned workers still accept runtime `start`, `stop`, and `restart`.

Validate any file with `minicrond validate PATH`. The JSON Schema is
`schema/minicrond.schema.json` (also: `minicrond schema`).

---

## Job and worker definitions

Exhausted worker restart budgets are persisted separately from execution runs.
`minicrond list`, `minicrond status` (`worker_exhaustions`), definition detail,
and `/api/v1/workers/states` expose the reason, attempts, revision, timestamp,
and last run ID (absent if admission failed before creating a run). The UI shows
**Exhausted**, not just an enabled worker with no process. State queries report
storage errors rather than pretending the worker is healthy. While storage is
unavailable, the existing supervisor loop retries persistence with capped backoff;
`exhaustion_pending` identifies the not-yet-durable outcome. No worker is restarted
on that path. Start/restart and reload clear the persisted outcome before resuming;
a failed clear rejects the operation. Daemon startup performs a reload too.

An exhaustion event is sent to the worker's `alerts` channels after persistence,
using the same bounded, best-effort batching pipeline as run failures. Its status
is `exhausted`; this does not modify the last run's status. Delivery observations
use `<channel>~worker_exhausted` to avoid overwriting that run's failure alert.
If no run exists, the event is still delivered but has no per-run delivery row.
Events are not replayed automatically after a daemon crash.

Use `minicrond start|stop|restart WORKER` for worker lifecycle control;
`run` remains job-only. `minicrond runs NAME [--limit N]` lists recent runs
(default 50), and `minicrond delete NAME` deletes a job or worker definition.

Jobs have a schedule and run to completion; workers are supervised
long-running processes with restart policies. Both share the definition
schema below.

| Field | Default | Applies to | Description |
|---|---|---|---|
| `name` | — (required) | both | `^[a-z0-9][a-z0-9_.-]{0,99}$`; unique across jobs *and* workers |
| `enabled` | `true` | both | Disabled definitions are skipped by the scheduler |
| `command` | — | both | Shell string, run via `shell -c`. Exactly one of `command`/`argv` |
| `argv` | — | both | Direct exec array (no shell) |
| `shell` | `/bin/sh` | both | Shell used for `command` |
| `schedule` | — | job | 5-field cron (`m h dom mon dow`, `@daily` etc. supported) or `@every 30s` (min 1s). Required for jobs |
| `timezone` | `[defaults]`, else `[scheduler]`, else `UTC` | both | Per-definition IANA timezone; DST-safe (wall-clock schedules keep local time across transitions). Definitions saved through the API or the web UI, and imports, resolve an omitted timezone the same way and store the result; a later change to `scheduler.timezone` does not rewrite stored definitions |
| `catch_up` | `none` | job | `none`: skip missed fires; `latest`: fire only the most recent miss and mark intermediate ones `missed` |
| `on_overlap` | `skip` | job | `skip`: a new fire is recorded `skipped` while one runs; `parallel`: allow concurrent runs |
| `on_history_unavailable` | `run` | job | When the run row cannot be stored (database full, read-only, locked): `run`: start anyway and store history later ([ADR-16](adr/0016-execution-first.md)); `skip`: do not start, record `skipped` / `history_unavailable` once the database recovers. Use `skip` for jobs that must never run twice for one occurrence ([ADR-19](adr/0019-history-unavailable-policy.md)) |
| `retries` | `0` | job | Number of additional attempts after a failed run (0..1000); each attempt is a new run. An explicit `retries = 0` overrides a nonzero `[defaults]` value; omitting the key inherits it |
| `retry_delay` | `5` | job | Seconds before each retry (1..86400; 0 uses default 5); constant delay; timeouts and stopped runs are not retried |
| `run_as` | daemon user | both | `user`, `uid`, or `user:group`. **Root daemon only** |
| `working_dir` | daemon cwd | both | Absolute working directory for the process |
| `env_base` | `clean` | both | `clean`: minimal fixed env; `inherit`: start from the daemon's env |
| `env` | `{}` | both | Literal environment map |
| `secret_env` | `{}` | both | Values must be `env:NAME` or `file:/abs/path`, resolved at spawn |
| `env_file` | — | both | Absolute path to a KEY=VALUE file (≤ 1 MiB) |
| `timeout` | `0` (none) | both | Maximum runtime in seconds; a timeout is reported even if the process then exits 0. An explicit `timeout = 0` (no timeout) overrides a nonzero `[defaults]` value; omitting the key inherits it |
| `grace` | `10` | both | Seconds to wait after `stop_signal` before SIGKILL to the process group |
| `stop_signal` | `SIGTERM` | both | INT, HUP, QUIT, USR1, USR2, TERM, or KILL |
| `success_codes` | `[0]` | both | Exit codes counted as success |
| `keep_runs` | storage default | both | Per-definition run-history length (0 = use `storage.keep_runs_default`) |
| `keep_for` | storage default | both | Per-definition run age retention in days (0 uses `storage.keep_for_default`) |
| `log_max` | `100` | both | Per-run file-buffer budget in MiB (0 = default, 1..1048576); successful archival frees capacity; not an archive quota |
| `log_on_full` | `drop_old` | both | Hot buffer full: `drop_old` or `drop_new` frames |
| `labels` | `{}` | both | Free-form metadata map |
| `alerts` | `[]` | both | Alert channel names; each channel's `notify_on` decides which run statuses it delivers |
| `autostart` | `true` | worker | Start on daemon boot |
| `restart` | `always` | worker | `always`, `on-failure` (non-zero exit), or `never` |
| `restart_delay` | `5` | worker | Delay between restart attempts, in seconds |
| `max_restart_attempts` | `5` | worker | 1..1000; supervisor gives up after this many consecutive failures. Reload, a new definition/revision, and explicit start/restart reset the counter |
| `restart_backoff_max` | `0` (off) | worker | Seconds (`restart_delay`..86400). When set, the worker is **never retired**: each consecutive unhealthy exit doubles `restart_delay` up to this cap, and reaching `max_restart_attempts` only logs a `crash looping` warning. A healthy run resets the delay. Useful for a container's main service |
| `healthy_after` | `30` | worker | Seconds a failed worker must have run to reset the crash counter. Successful exits always reset it, even before this threshold; `restart = "always"` still applies its restart delay |

Pending retry timers are in memory and are canceled on daemon shutdown; retries do not resume after a daemon crash. A retry uses the current enabled definition and retry budget. If it overlaps a running job under `on_overlap = "skip"`, it is recorded as skipped.

Not supported (validation rejects): `priority`, `run_on_start` for jobs —
use `[[init]]` in the main config for startup tasks; workers use `autostart`.

### Import bundle format

```toml
[defaults]              # optional: values applied to every entry below
grace = 30              # seconds

[[job]]
name = "backup"
command = "./backup.sh"
schedule = "0 2 * * *"
timezone = "Europe/Berlin"
catch_up = "latest"
alerts = ["ops"]

[[worker]]
name = "bridge"
argv = ["/usr/local/bin/bridge", "--config", "/etc/bridge.conf"]
restart = "on-failure"
```

- One `[[job]]`/`[[worker]]` table per definition; `defaults` fills omitted
  scalar fields.
- Exactly one of `command` or `argv` per definition.
- Workers must not have `schedule`; jobs must.
- Unknown fields are errors; `minicrond import` previews server-side before
  applying, and is idempotent by `name`.
- Export includes registry-owned definitions. Main-config entries remain in
  the main TOML file.

### Runtime environment of a process

With `env_base = "clean"` (default) the process gets a minimal environment:
`PATH=/usr/bin:/bin` (or the configured `scheduler.trusted_path` joined with `:`),
the definition's `TZ`, a passwd-resolved `HOME` when
available, everything from `env`, `env_file`, and resolved `secret_env`, plus the metadata variables
`MINICROND_JOB`, `MINICROND_RUN_ID`, `MINICROND_TRIGGER` (`schedule`,
`manual`, `worker`), and `MINICROND_ATTEMPT`.

If the daemon UID has no passwd entry, jobs and workers still run as its
actual UID/GID. Set an absolute `HOME` in a definition's `env` or `env_file`
when a home directory is needed, and set `working_dir` independently when
the process needs a particular directory. Without either, the process uses
the daemon's working directory and no `HOME` is supplied. `~/...` in
`working_dir` requires a known or explicitly supplied `HOME`. In this case,
`env_base = "inherit"` does not carry the daemon's `HOME`, `USER`, or
`LOGNAME`, which could describe a different user. Its `TZ` is set from the
definition. `env_base = "inherit"` preserves ambient `PATH`, and explicit `env.PATH`
still wins. Neither influences bare `argv` executable lookup: it uses only
`scheduler.trusted_path`, or `/usr/bin` and `/bin` when unset. Use the bootstrap
setting above or an absolute `argv[0]` for toolchains elsewhere. This lookup policy
is not a sandbox: shell commands and programs' own child lookups still use their
process environment.

### Choosing a shell

The shell matters little for cost. Measured on 2026-11-12 (Ubuntu 26.04, 8-vCPU
VM, started the way minicrond starts jobs), `shell -c "<one command>"` took
0.5–0.9 ms from spawn to exit for every common shell. A shell that stays
alive while its job runs uses 0.3–1.7 MiB (PSS):

| Shell | Start + one command | Memory while alive | Stays alive for a one-command job |
|---|---|---|---|
| mksh (static) | 0.48 ms | 0.3 MiB | no |
| busybox ash (Alpine `/bin/sh`) | 0.53 ms | 1.0 MiB | no |
| dash (Debian/Ubuntu `/bin/sh`) | 0.68 ms | 0.4 MiB | **yes** |
| bash | 0.76 ms | 1.1 MiB | no |
| zsh | 0.88 ms | 1.7 MiB | no |

- **One program, no shell syntax:** use `argv` instead of `command`. Nothing
  runs between minicrond and the program.
- **dash keeps itself alive.** Most shells replace themselves with the last
  command (`sh -c "python3 job.py"` leaves only `python3`). dash 0.5.12 does
  not: the shell waits beside the job for its whole run. Write
  `command = "exec python3 job.py"` to hand over explicitly. Timeouts and
  stops are unaffected either way, because the stop signal goes to the
  whole process group. The cost is one extra process per running job
  (about 0.4 MiB), which adds up mainly for long-lived workers.
- **Pick bash or zsh only when commands need their syntax** (arrays, `[[ ]]`,
  `${var//a/b}` and so on). Otherwise `/bin/sh` is lighter.

### Alerts

Manage channels in **Settings → Alert channels** or with
`PUT /api/v1/alert-channels/{name}`. SQLite stores the channel settings and
literal Telegram `bot_token`; `env:` and `file:` references are not supported.
`[[alert_channel]]` is not accepted in bootstrap TOML or bundles. Definitions
must reference existing channels before startup.

Example PUT body (name comes from the URL):

```json
{"type":"telegram","bot_token":"123456:actual-token","chat_id":"-1001234567890","disable_notification":false,"batch_window":10,"notify_on":["failed","timeout","exhausted"]}
```

`notify_on` lists the run statuses the channel delivers: `succeeded`, `failed`,
`timeout`, `skipped`, `missed` and `exhausted` (a worker that stopped
restarting). Empty or omitted selects `failed`, `timeout` and `exhausted`, which
is also what channels created before this setting keep. Saving a channel
without `notify_on` resets it to that default. To be told when a backup
succeeds, add a channel with `"notify_on":["succeeded"]` and list it in the
backup job's `alerts` next to the failure channel.

`batch_window` defaults to 10 seconds (1–3600); at most 100 channels are allowed.
Names use the same 100-character lowercase name rules as definitions. Chat IDs
and tokens are capped at 256 bytes. List/save responses and audits redact tokens;
`has_bot_token` indicates whether a credential is saved. Omit `bot_token` or send
an empty string on edit to retain the saved credential. Saving reloads **all**
channels into memory, with no polling or database reads per delivery. Already
queued alerts retain their original credentials, destination and batch window.

`DELETE /api/v1/alert-channels/{name}` refuses referenced channels. The UI's
**Also remove from job and worker definitions** checkbox sends
`?remove_from_definitions=true`: deletion and reference removal commit atomically,
with definition revisions/audit preserved, then scheduling is reconciled.
Config-owned definitions must be edited in their authoritative file first;
even with the checkbox, deletion refuses those references without partial edits.
Definition reconciliation follows the usual worker-replacement behavior and may
restart affected workers. Deletion does not cancel already queued alert batches.
Channels and credentials are not included in job/worker bundle import/export.
Protect the metadata database and its backups as secret-bearing files (ADR-13).

Runs are delivered asynchronously to the named channels whose `notify_on`
includes the run's status; manually stopped and interrupted runs never alert.
`skipped` covers runs declined when triggered (`overlap_skip`, `queue_full`,
`history_unavailable`) or dropped from the execution queue while their job is
still enabled (`queue_expired`, `overlap_skip`, `retry_budget`); dropped retries
(`retry_dropped`) do not alert. `missed` is the crash-recovery record of fires
missed while the daemon was down. A worker run that exits successfully is
`succeeded` too, so a `succeeded` channel on a restarting worker alerts on every
clean exit. Each delivery writes its status to the database, so a `succeeded`
channel on a frequent job adds those writes to every run.
Delivery is best-effort: each channel groups failures arriving within its
`batch_window` (measured from the first alert) into one Telegram message.
Long batches are split to fit the provider limit. An in-memory bounded queue
and limited parallelism mean queued alerts do not survive a daemon crash.
Delivery attempts, drops and failures can be inspected under a run's Alerts
section or via `GET /api/v1/runs/{id}/alerts`; `GET /api/v1/metrics/alerts`
reports status counts and outstanding delivery depth. Interrupted deliveries are
marked on daemon restart; they are **not** resent. Test a channel with the
web editor or `POST /api/v1/alert-channels/{name}/test`. Definitions must
reference existing channel names; config reload validates references against
the database-backed in-memory registry. Additional providers implement the alert channel interface without
touching run execution.
