# ADR-28: Minimal runtime profile (`MINICROND_PROFILE=minimal`)

- Status: accepted (owner decision, 2027-01-02); implemented in Rust `0.13.0`.
- Date: 2027-01-02
- Related: [ADR-8](0008-background-first-trade-offs.md), [ADR-16](0016-execution-first.md), [ADR-20](0020-log-archive-write-path.md), [ADR-21](0021-adaptive-log-capture.md), [ADR-22](0022-archive-on-group-sync.md), [ADR-23](0023-deferred-history-sync.md), [ADR-24](0024-flat-log-buffers.md), [ADR-27](0027-log-io-threads.md)

## Context

`minicrond`'s default tuning assumes a standalone server where one daemon owns its host's scheduler and worker supervision. When `minicrond` is instead embedded as a per-container sidecar across dozens of containers on a single host (often with 64–512 MiB container memory limits, tight PID limits, hibernation/zram, and 8 s container stop grace windows), the default per-instance overhead multiplies across the fleet:

- **Threads & PIDs:** on a multi-CPU host, each idle instance holds 8 OS threads (main + 4 Tokio workers + 2 archiver workers + 1 `minicrond-log` thread initialized by the startup disk-budget pass) and peaks at 14 `clone3` calls on warm boot. Across 20 containers that is 160 idle threads before a single job runs.
- **Retained private RAM:** SQLite's default 2 MiB page cache per connection across `minicrond.db` and `minicrond-logs.db` writer + up to 4-connection `ReaderPool`s—combined with pooled zstd archive encoders and unreturned glibc heap arenas—leaves a container with 5,000 historical runs pinned at ~6.2 MiB `RssAnon` permanently after a single UI visit.
- **Idle wakeups & zram faults:** every scheduled job sleeps in 30 s `MAX_WALL_WAIT` chunks, `worker_flush_loop` wakes every 15 minutes even with zero workers, `log_prune_loop` wakes hourly, and `retention_loop` scans SQLite hourly even with zero runs.
- **Container shutdown mismatch:** the 45 s default shutdown budget (`15 s` executor budget, `shutdown_grace = 0`, default worker `grace = 10 s`) lets container supervisors with an 8–10 s grace window send `SIGKILL` before SQLite and log buffers finish flushing.

## Decision

Introduce an explicit opt-in runtime profile controlled by the `MINICROND_PROFILE` environment variable (`src/profile.rs`). Unset, empty, or `"default"` preserves standalone behavior unchanged (`Profile::Default`). `"minimal"` (ASCII case-insensitive) activates `Profile::Minimal`; unknown values fail fast at daemon start and `minicrond validate`.

### Changes under `Profile::Minimal`

1. **Single-thread runtime & smaller thread stacks:** force Tokio's `current_thread` runtime regardless of host CPU count (`max_blocking_threads = 4`, `keep_alive = 5 s`, `512 KiB` thread stacks). Keep the dedicated ADR-27 `LogIo` runtime separate from the main runtime (never move log file I/O onto main threads), capped at 4 blocking threads (`512 KiB` stacks) and kept truly lazy until first run, log read, or non-empty buffer sweep.
2. **Bounded SQLite caches, lazy/reaping reader pools, and idle allocator trim:**
   - Writer connections: `PRAGMA cache_size = -512`, `wal_autocheckpoint = 250`, `journal_size_limit = 4 MiB`, prepared statement cache 24.
   - `ReaderPool`: max 2 connections, `cache_size = -256`, lazy open (`open = 0` at boot), `PRAGMA shrink_memory` on every `ReaderGuard` return, and a lazy async reaper closing idle readers after 30 s (`0` open when idle).
   - Call `PRAGMA shrink_memory` on `MetaWriter` / `LogDb` idle exit, clear `archive_enc_pool`, and call glibc `malloc_trim(0)` on Linux only when idle pools/workers retire (never on hot paths).
3. **Lazy `LogDb` and lazy/idle-exiting log threads:**
   - Defer `LogDb::open` until first archive write, existing-archive read/delete/prune, or disk-pressure reclaim; idle instances with no runs never open or create `minicrond-logs.db`.
   - Use 1 archiver worker (`max_sealed_images = 1 MiB`), spawned on first enqueued run and exiting after 10 s idle; `minicrond-log-sync` also exits after 10 s idle (`SyncPool` capped at 3 helpers with 512 KiB stacks).
4. **Zero-wakeup idle sleeps & dirty-gated maintenance:**
   - On Linux, sleep waits longer than 30 s in `Scheduler` and `log_prune_loop` use `timerfd_create(CLOCK_REALTIME, TFD_NONBLOCK | TFD_CLOEXEC)` armed with `TFD_TIMER_ABSTIME | TFD_TIMER_CANCEL_ON_SET` via Tokio `AsyncFd`, eliminating 30 s / 1 h polling while waking immediately on NTP or VM-resume clock steps (`ECANCELED`).
   - `worker_flush_loop` parks on `Notify` until a writer opens when no active writers or buffer files exist.
   - `retention_loop` tracks `Store::mutations_seq()` and skips SQLite sweeps when `has_prunable_rows()` was false and no mutations occurred.
   - `disk_budget_loop` skips its unconditional boot pass when `logs.disk_budget == 0`, running on first log seal, reload, or non-empty startup sweep.
5. **Fast zero-write warm start & deferred sweeps:**
   - Coalesce startup SQLite bootstrap into one blocking task; skip `spawn_blocking(initialize_token)` when `tcp_enabled = false`; defer startup orphan/archive sweeps until 2 s after `/readyz` and skip `LogIo` when `logs/` and `log-archive/` are empty; skip `fsync` on the diagnostic PID write inside `minicrond.lock` (`flock` enforces mutual exclusion).
   - Shared with `Profile::Default`: read-only existence probes before `DROP INDEX`, `interrupt_alerts`, `recover`, and `sync_config_definitions` avoid write transactions and fsyncs on unchanged warm starts.
6. **Container-sized config defaults (explicit TOML always wins) & 7 s shutdown budget:**
   - When omitted in `minicrond.toml`: `scheduler.shutdown_grace = 5` (explicit `0` in TOML still disables capping), `scheduler.max_concurrent_runs = 8`, `reads.slots = 2`, `reads.budget = 8`, `queue.max_items = 32`, `queue.max_per_job = 8`, `queue.max_pending_retries = 64`. `logs.disk_budget` (`0`), `logs.db_max_size` (`0`), and `logs.disk_min_free` (`512`) are unchanged to avoid unexpected early pruning.
   - Staged shutdown fits inside 7 s (`5.5 s` executor budget so a worker `SIGKILL`ed at the 5 s `shutdown_grace` boundary reaps and seals cleanly, `1 s` stage caps, `0.5–1.5 s` alert/archiver drain, `1.5 s` store close, `0.5 s` runtime teardown).
7. **Low-alloc hot paths:** snapshot filtered inherited environment once for `env_base = "inherit"` spawns under `Profile::Minimal`; handle `GET <base_path>/healthz` without `String`/`Router` clones; serialize list endpoints (`list_jobs`, `list_runs`, `list_alert_channels`, `run_alerts`) via typed structs rather than intermediate `serde_json::Value` trees.

### Alternatives considered and rejected

- *Moving run-log file I/O onto the main runtime to save 1 thread after first run:* rejected—violates [ADR-27](0027-log-io-threads.md) and would reintroduce daemon freezes on stalled storage. Keeping `LogIo` lazy gives 0 log threads while idle and full ADR-27 stall isolation once active.
- *Enabling `logs.disk_budget` or `logs.db_max_size` by default in `minimal`:* rejected—changing retention silently could delete user logs unexpectedly; explicit TOML remains the source of truth.
- *Changing on-disk SQLite schema or `synchronous = NORMAL` by default:* rejected—breaks external backup/scrub tools expecting exact 10-table schema (`application_id = 0x4d43524e`, `user_version = 1`) and weakens durability guarantees (ADR-8 / ADR-23).
- *Auto-detecting container cgroup limits without an env flag:* rejected—silent behavior flips between dev/prod or cgroup v1/v2 layouts are harder to reason about than an explicit `MINICROND_PROFILE=minimal` opt-in.

## Bounds, durability, and accepted downsides

- **Preserved contracts:** exact on-disk SQLite schemas (`minicrond.db` + `minicrond-logs.db`) and binary zstd frame format; ADR-8 write-through frames and capture-failure draining; ADR-16 execution-first non-fatal storage failures; ADR-20–24 archival and deferred history sync; ADR-27 dedicated log I/O stall isolation; all public HTTP/SSE/CLI contracts.
- **Accepted downsides:**
  - Main runtime runs single-threaded (`current_thread`), reducing peak multi-core HTTP/trigger parallelism per daemon in exchange for 1 idle thread/container.
  - First log archive or read after an idle period pays a ~0.5–2 ms one-time open of `LogDb` / `ReaderPool` / `LogIo` and a ~50 µs `malloc_trim(0)` on idle retirement.
  - Smaller SQLite page caches (512 KiB writer / 256 KiB reader) and more frequent WAL checkpoints (`wal_autocheckpoint = 250`) can increase read page faults on multi-gigabyte databases compared to `Profile::Default`.
  - Default `shutdown_grace = 5` and 7 s shutdown budget SIGKILL slow workers after 5 s on daemon stop unless overridden in `minicrond.toml`.
  - Skipping `fsync` on `minicrond.lock` means the diagnostic PID text inside the lock file could lag after power loss; mutual exclusion still comes strictly from `flock`.

## Measurements and validation

Machine: Linux x86-64, 8 cores, 11 GiB RAM, real btrfs filesystem, release binary (`target/release/minicrond`, `0.13.0`). All A/B comparisons were run serially on the same binary (`MINICROND_PROFILE` unset vs `MINICROND_PROFILE=minimal`).

### High-density sidecar & lifecycle A/B

| Workload | `default` | `minimal` | Delta |
|---|---:|---:|---:|
| 20 idle apps — total OS threads (settled 17 s) | 160 (8/app) | **20 (1/app)** | **−87.5%** |
| 20 idle apps — total host `Pss` | 67,721 KiB | **55,049 KiB** | **−18.7%** |
| 20 idle apps — total private `Pss_Anon` | 56,888 KiB | **45,056 KiB** | **−20.8%** |
| 20 idle apps — total open FDs | 540 (27/app) | **440 (22/app)** | **−18.5%** |
| Cold boot to `/readyz` (median of 20) | 26.29 ms | **10.59 ms** | **−59.7%** |
| Warm restart to `/readyz` (median of 3) | 10.62 ms | **5.58 ms** | **−47.5%** |
| Warm restart syscalls / `clone3` / `fsync` / `futex` | 1,163 / 14 / 1 / 222 | **613 / 4 / 0 / 46** | **−47% / −71% / −100% / −79%** |
| 65 s steady-state idle wakeups (daily+weekly jobs) | 9 vol ctxsw | **0 vol ctxsw** | **−100%** |
| 5,000-run DB (`3.1 MiB` meta + `2.9 MiB` logs): boot `RssAnon` | 4,792 KiB | **2,156 KiB** | **−55.0%** |
| 5,000-run DB: peak `RssAnon` (Tasks tab + metrics + concurrent log reads) | 6,192 KiB | **4,464 KiB** | **−27.9%** |
| 5,000-run DB: settled 35 s `RssAnon` (open readers) | 6,192 KiB (3 open) | **3,380 KiB (0 open)** | **−45.4%** |
| Stubborn worker (`grace = 30`, ignores `SIGTERM`) shutdown | 15.02 s (exit 1) | **5.04 s (exit 0)** | fits `< 8 s` |

### 5A single-instance zero-viewer benchmark (`scripts/bench-5a/run-profile.sh`, 1 CPU, 2 reps × 30 s)

| Scenario & metric | `default` | `minimal` |
|---|---:|---:|
| `idle-empty` — threads max / `RssAnon` | 5 / 2.49 MiB | **2 / 2.02 MiB** |
| `idle-sleepers` (10 workers) — threads max / `RssAnon` | 7 / 3.15 MiB | **4 / 2.75 MiB** |
| `active` (10 workers + 6 jobs, 89 runs/30 s) — CPU (schedstat) | 6.91 ms/s | **6.87 ms/s** |
| `active` — CPU per 1 s p95 / max | 16.0 / 17.7 ms | **12.3 / 13.3 ms** |
| `active` — threads max / context switches/s | 15 / 241/s | **10 / 200/s** |
| `active` — `du` growth KiB/min (WAL bounded) | 5,092 KiB/min | **1,396 KiB/min** |
| `active` — fire→start p50 (1 s jobs) / WARN+ERROR lines | 4.18 ms / 0 | **4.00 ms / 0** |

### Validation run

- `cargo test` (360 unit/integration tests, including new tests for `Profile`, config overrides, lazy/reaping `ReaderPool`, zero-write warm start, concurrent lazy `LogDb` + `LogIo` timer reaper, Linux `timerfd`, cached inherited env, `/healthz` fast path, and end-to-end `Profile::Minimal` daemon lifecycle + schema parity + bounded shutdown): all passed, zero warnings.
- `taskset -c 0 cargo test --lib daemon`: 16/16 passed.
- `MINICROND_PROFILE=minimal PHASE_SECONDS=10 bash scripts/storage-faults/run.sh ./bin/minicrond ...` (real ext4 loopback: healthy, disk-full, space-freed, db-write-locked, lock-released, boot-on-full-disk, `EXT4_IOC_SHUTDOWN`): all phases passed with 0 dropped runs and 0.02 s / 0.0 s shutdown.

## Remaining uncertainty and conditions for revisiting

- Power-loss durability of `minicrond.lock` PID text and batched durability remains unmeasured on real power cut (consistent with ADR-8/23).
- On non-glibc Linux (e.g., musl static builds), `maybe_trim_allocator` is a no-op; if musl sidecars retain significant post-read heap, evaluate an explicit allocator or arena configuration.
- Revisit `current_thread` or `reads.slots = 2` if a `minimal` deployment regularly serves high-concurrency UI/API traffic per instance.
