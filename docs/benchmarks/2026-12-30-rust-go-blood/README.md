# minicrond — Rust Port, Learnings & 3-Way Benchmark (Go vs Rust vs Blood)

> **Status:** Complete behavioral port at Go baseline `701a203` (`v0.10.4`), built with **Rust `1.101.0`** (`2026-12-30`).  
> **Assessment:** **Strongest runtime & efficiency profile of all three implementations**, with full SQLite/zstd/TLS parity, zero C shims, and **all three production-graduation checks passing** (`scripts/storage-faults/run.sh`, real-disk multi-subsystem soak test, and true `static-pie` `x86_64-unknown-linux-musl` build with zero `PT_INTERP`).

This directory contains a complete, zero-warning Rust port of `minicrond` (scheduler, executor, supervisor, SQLite metadata & log archive stores, hybrid zstd logstore, 36-route HTTP/SSE API, embedded Web UI, Telegram alerts, CLI, crontab migrator, systemd service installer, and PID 1 init) that preserves all public HTTP API, CLI, SQLite schema, `spec_hash`, and binary zstd log contracts with zero behavioral divergence.

---

## 1. Port Summary & Architecture Mapping

- **Go baseline commit:** `701a203` (`v0.10.4`, Go `1.27.5`, `CGO_ENABLED=0`)
- **Rust toolchain:** `rustc 1.101.0` / `cargo 1.101.0`, release profile (`opt-level = 3`, `lto = "thin"`, `codegen-units = 1`, `strip = "symbols"`, `panic = "unwind"` for ADR-16 panic isolation)
- **Key Rust crates:** `tokio 1.55`, `axum 0.8`, `hyper 1.13`, `rusqlite 0.44` (bundled upstream C SQLite), `zstd 0.14` (bundled native `libzstd 1.6.0`), `chrono 0.4` + `chrono-tz 0.10`, `ureq 3.6` (`rustls` + `aws-lc-rs`), `toml 1.2`, `serde_json 1.0`, `sha2 0.11`, `subtle 2.6`, `uuid 1.30` (v7), `libc 0.2`.
- **Size:** 26 `.rs` files (~44.6K LOC including tests), zero custom C helper shims, zero generated asset wrapper files (`include_bytes!`/`include_str!` embed checked-in Go UI/OpenAPI/schema assets directly).
- **Validation at port completion:**
  - `cargo test`: **304/304 passed**, 0 warnings
  - `taskset -c 0 cargo test --lib daemon`: **15/15 passed** on single CPU
  - Live Go-vs-Rust API, CLI, SSE & cross-binary storage interop (`Go → Rust → Go` on the same data directory) passed with bit-identical `spec_hash`, shared Bearer token hash, and transparent zstd log reads in both directions.

### Go → Rust Module Map

| Go package / file | Rust file(s) | Notes & architectural highlights |
|---|---|---|
| `internal/fault` | `src/fault.rs` | `catch_unwind` + `Backtrace` panic boundaries (`panic = "unwind"`). |
| `internal/model` | `src/model.rs` | Exact 41-field `Definition` & 26-field `Run` order, `omitempty`/`omitzero`, `BTreeMap` key sorting, custom `GoJsonFormatter` (`<`/`>`/`&`/U+2028/U+2029 escaping) for bit-identical `spec_hash`. |
| `internal/config` | `src/config.rs` | Strict `#[serde(deny_unknown_fields)]` TOML/JSON, presence-aware `DefinitionInput` (`timeout = 0` / `retries = 0` / `disk_min_free = 0`), import/export round-trips, `restart_required_diff`. |
| `internal/trustedpath` | `src/trustedpath.rs` | ADR-15 root-owned, non-`0022`-writable, 40-symlink-capped resolver via `symlink_metadata`/`read_link`. |
| `internal/procstats` | `src/procstats.rs` | Linux `/proc/<pid>/stat` parser (last `')'` split, 4096 B cap, `USER_HZ=100`, `rss × pagesize`). |
| `internal/sqlite` | `src/sqlite.rs` | Bundled `rusqlite` `WriterPool` (single conn, discard-on-bad-restore, `BEGIN IMMEDIATE`, `prepare_cached`) + 4-conn `ReaderPool` (`query_only=1`) + `open_immutable` RO fallback. |
| `internal/store` | `src/store.rs` | Full `minicrond.db` schema (`MCRN`, v1), expression & partial indexes, ADR-18/23 relaxed commits & lazy Condvar 2 s deferred history sync, durable queue (ADR-9/25), alert channels (ADR-13), worker exhaustion (ADR-14), retention, metrics p50/p95. |
| `internal/logdb` | `src/logdb.rs` | Full `minicrond-logs.db` schema (`MCRL`, v1), `PRAGMA auto_vacuum=INCREMENTAL`, ADR-25 stepped `incremental_vacuum(1024)` releasing writer between steps, ADR-20 inline blobs vs `log-archive/` files, `idx_log_chunks_seq` single-row cursor seeks. |
| `internal/logstore` | `src/logstore.rs` | 24 B BE binary frames, flat `logs/<run>.{json,NNNNNN.zst}` (ADR-24), zero-encoder plain raw-zstd-block → 16 KiB zstd promotion (ADR-21), `PipeParser` incremental write-through, lazy Condvar group sync & archive-on-group-sync (ADR-20/22), 8 MiB in-memory handoff, salvage/quarantine, ADR-10 disk budget. |
| `internal/executor` | `src/executor.rs` | **Zero per-child OS threads:** `CommandExt::process_group(0)` (`posix_spawn`/`vfork`, falling back to `pre_exec` only for `run_as`), Tokio `AsyncFd` non-blocking pipes + Linux `pidfd_open` + `wait4` (`rusage`), all log file I/O of a run in one `RunLogTask` on the `src/logio.rs` threads (ADR-27), ADR-16 finalizer (1024), ADR-19 `on_history_unavailable="skip"`, ADR-9/25 durable queue, bounded retries (500). |
| `internal/scheduler` | `src/cron.rs`, `src/tz.rs`, `src/scheduler.rs` | 5-field cron + descriptors + `@every`, zone rules from the system's zoneinfo (compiled-in `chrono-tz` only as fallback, as Go's `time.LoadLocation`), exact `zone_bounds` DST fold suppression & spring-forward coalescing, lightweight Tokio tasks (zero per-job threads), ADR-16 in-memory fallback. |
| `internal/supervisor` | `src/supervisor.rs` | Zero-poll Tokio tasks awaiting `exec.wait(&run_id)` `watch` channel, restart policies, backoff vs ADR-14 durable exhaustion + epoch guard, ADR-25 `Reload` vs `Reconcile`. |
| `internal/alerts` | `src/alerts.rs` | Bounded async dispatcher (queue 256, drop ring 256, 3500 B splitting), **0 idle OS threads** when unused (lazy batcher/worker spawn), `ureq` + `rustls` Telegram HTTPS POST with strict credential redaction. |
| `internal/api` + `assets/*` | `src/api/{mod,handlers,assets,readlimit}.rs` | Dual TCP + Unix (`SO_PEERCRED`) `hyper`/`axum` server, all 36 routes, ADR-11 `ReadGate`, 3 s `/monitor` & `/metrics/runs` coalescing, backpressured 64-stream SSE (`mpsc(1)`, 64 KiB flush chunks, 4-slot concurrent page read semaphore), lazy-gzipped SPA + `openapi.json`. |
| `internal/daemon` | `src/daemon.rs` | CPU-affinity Tokio runtime (`current_thread` on 1 CPU, bounded multi-thread on ≥2 CPUs), dual `flock` + RO fallback, `[[init]]`, `AlertPark`, hot reload, 4 supervised maintenance loops, 12-step staged shutdown. |
| `cmd/minicrond` | `src/cli/{mod,pid1,crontab,service}.rs` | All 20+ CLI subcommands, persistent Unix keep-alive & `ureq` HTTP/HTTPS client, 503 retries, interactive `crontab` migrator, descriptor-relative `openat`/`O_NOFOLLOW` systemd installer, `sigwaitinfo` PID 1 reaper. |

---

## 2. 3-Way Benchmark Results: Go `0.10.4` vs Rust `0.10.4` vs Blood `0.7.1-blood` (2026-12-30)

### Environment & Methodology

- **Host:** Linux x86-64 (8 vCPUs, 11 GiB RAM, btrfs `/dev/sda2`, real disk under `~/.cache/mcb-3way/`).
- **Real-disk zero-viewer suite (`scripts/bench-5a/run-profile.sh`):** Symmetric ABC-CBA interleaved (`Go r1 → Rust r1 → Blood r1 → Blood r2 → Rust r2 → Go r2`), `2` reps/scenario, `30s` window + `10s` warmup, `DAEMON_CPU=0` (`idle-*`, `active`), `TIER_DAEMON_CPU=0-1` (`tier-large`), `CHILD_CPUS=2-6`, `SAMPLER_CPU=7`, default durability (`synchronous = "full"`, ADR-23 deferred history sync, batched log fsync).
- **Zero errors:** All three binaries emitted `0` `WARN`/`ERROR` lines across all 24 runs.

### Real-Disk Zero-Viewer Profiles (`bench-5a`, median of 2 reps)

#### Idle Scenarios (`1 CPU`, `taskset -c 0`)

| Metric | `idle-empty` Go | `idle-empty` Rust | `idle-empty` Blood | `idle-sleepers` Go | `idle-sleepers` Rust | `idle-sleepers` Blood |
|---|---:|---:|---:|---:|---:|---:|
| **CPU total (`schedstat`, ms/s)** | `0.024` | **`0.000`** | `0.159` | `0.028` | **`0.000`** | `1.32` |
| **1s CPU p95 / max (ms)** | `0.13 / 0.47` | **`0.00 / 0.08`** | `0.32 / 0.38` | `0.11 / 0.63` | **`0.02 / 0.15`** | `1.83 / 2.47` |
| **Context switches/s** | `2.0` | **`0.0`** | `5.6` | `2.0` | **`0.0`** | `30.1` |
| **RSS median / max (MiB)** | `15.6 / 15.6` | **`12.9 / 12.9`** | `14.9 / 14.9` | `18.3 / 18.3` | **`14.7 / 14.7`** | `16.0 / 16.0` |
| **Threads max** | `7` | **`4`** | `14` | `10.5` | **`6`** | `14` |
| **Shutdown (s)** | `0.005` | **`0.005`** | `0.008` | `0.014` | `0.014` | **`0.013`** |
| **Daemon `WARN`/`ERROR`** | `0` | `0` | `0` | `0` | `0` | `0` |

*(Negative raw `schedstat`/`ctxsw` deltas of `-0.001` to `-0.04` on Rust idle runs reflect an idle blocking thread exiting between start/end `/proc` task scans; per-second `p95` was `0.00–0.02 ms`.)*

#### Active (`active`, 5A 1 CPU) & Large (`tier-large`, 100w/300j, 2 CPUs)

| Metric | `active` Go | `active` Rust | `active` Blood | `tier-large` Go | `tier-large` Rust | `tier-large` Blood |
|---|---:|---:|---:|---:|---:|---:|
| **CPU total (`schedstat`, ms/s)** | `10.2` | **`7.44` (−27% vs Go)** | `10.2` | `74.2` | **`56.2` (−24% vs Go, −29% vs Blood)** | `79.4` |
| **User CPU (ms/s)** | `5.33` | **`3.33` (−38%)** | `4.67` | `37.5` | **`23.7` (−37%)** | `35.2` |
| **Sys CPU (ms/s)** | `5.00` | **`4.67`** | `5.33` | **`36.8`** | `39.2` | `44.2` |
| **1s CPU p95 / max (ms)** | `15.7 / 16.8` | **`15.0`** / `17.7` | `15.3 / 17.0` | `134 / 175` | **`107` (−20%)** / `175` | `183 / 258` |
| **Context switches/s** | `286` | `246` | **`121`** | `1,836` | `1,937` | **`703`** |
| **RSS median / max (MiB)** | `24.0 / 24.7` | **`17.7 / 18.0` (−26%)** | `19.3 / 20.0` | `66.5 / 71.3` | `43.3` / **`45.3` (−36% peak)** | **`42.5`** / `47.0` |
| **Threads max** | `13.5` | **`11`** | `14` | `16.5` | `15` | **`14`** |
| **Write bytes (KiB/s)** | `388` | **`362`** | `456` | `4,266` | **`3,917`** | `5,873` |
| **Block flushes/s (system-wide)** | `13.2` | **`12.9`** | `15.2` | `31.0` | **`25.4` (−18% vs Go, −62% vs Blood)** | `66.9` |
| **Data dir after shutdown (MiB)** | `0.50` | `0.52` | **`0.48`** | `3.61` | `3.51` | **`3.29`** |
| **Runs started in window** | `88` | `88` | `88` | `824` | `802` | `826` |
| **`fire→child` p50 / p95 (ms)** | `12.3 / 22.3` | **`9.61 / 18.0`** | `11.6 / 19.4` | `97.3` / **`261`** | **`87.5`** / `276` | `165 / 424` |
| **`exit→ended` p50 (ms)** | `0.56` | **`0.49`** | `0.57` | **`0.77`** | `0.86` | `52.2` |
| **Shutdown (s)** | `0.046` | **`0.022`** | `0.027` | `0.163` | **`0.158`** | `0.277` |
| **Daemon `WARN`/`ERROR`** | `0` | `0` | `0` | `0` | `0` | `0` |

### HTTP API, Concurrency & SSE (Unix Socket)

| Benchmark | Go (`0.10.4`) | Rust (`0.10.4`) | Blood (`0.7.1-blood`) |
|---|---:|---:|---:|
| **Binary size** | `15.21 MiB` | `14.94 MiB` | **`9.68 MiB`** |
| **Cold start to `/readyz` (median of 5)** | `17.7–26.2 ms` | **`15.0`–`28.1 ms`** | `23.4–29.6 ms` |
| **Loaded API (`8×16` `?wait=true`, 32 KiB/run + concurrent `/runs` & `/metrics`)** | `333–510 runs/s` (`251–385 ms`) | **`704–980 runs/s` (`131–182 ms`)** | `573–812 runs/s` (`158–224 ms`) |
| — `trigger?wait=true` p50 / p95 | `14.6–22.3 ms / 23.0–34.5 ms` | **`7.7–10.2 ms / 10.8–21.4 ms`** | `9.2–12.4 ms / 13.9–24.7 ms` |
| — Loaded peak HWM / RSS | `27.7–28.5 / 24.4–24.6 MiB` | `21.1–22.2 / 21.1–22.2 MiB` | **`21.2–21.4 / 21.2–21.4 MiB`** |
| **32 concurrent SSE clients × 1 MiB (524,320 events)** | **`281–313 ms`** | `357–368 ms` | `493–524 ms` |
| — SSE peak HWM / RSS | `81.4–83.1 / 56.4–65.2 MiB` | `43.2–44.1 / 33.2–34.0 MiB` *(−47% HWM vs Go)* | **`18.7–19.3 / 18.7–19.3 MiB`** |

*(Loaded API and Cold Start show ranges across both measurement passes; Rust had the highest sustained trigger throughput and lowest latency in both passes while keeping HWM near 22 MiB.)*

---

## 3. Decision & Graduation Criteria (Go vs Rust vs Blood)

Under `minicrond`'s priority order (`../AGENTS.md`: *correctness/security → continuous execution → recoverable history → bounded resources & low background cost → simplicity/maintainability → diagnostic speed*):

- **Benchmark winner:** **Rust.** It beats Go by **24–27% total CPU** (**37–38% user CPU**), **26–36% peak RSS**, **18% fewer disk flushes**, **1.5–2.9× loaded API throughput**, and **−47% SSE peak HWM**, while avoiding every single gap that disqualified Blood (`idle-sleepers` polling, `bsqlite` flush rate & missing `incremental_vacuum`, unaudited TLS/crypto, and C POSIX shims).
- **Why Go still ships today:** Go is already production-soaked with `go test -race`, `scripts/storage-faults/run.sh`, `tygo` + `openapi-gen`, and 2 s `CGO_ENABLED=0` static builds (ADR-26), and on a 1 CPU / 512 MiB VPS Go already stays at ~1% CPU and ~4.7% RAM.
- **Checklist before graduating `./rust` to production:**
  - [x] Run `scripts/storage-faults/run.sh` (ENOSPC, locked DB, boot-on-full-disk, `EXT4_IOC_SHUTDOWN` EIO, boot-on-dead-fs) against `./rust/bin/minicrond` — **all phases passed** (details in Section 4 below).
  - [x] Run a comprehensive real-workload soak test on real disk (`active` + crashloop/retiring workers + durable queue bursts + API/SIGHUP reloads + CRUD/Reconcile + concurrent log/SSE readers + ADR-10 disk budget/compaction) — **passed with 0 daemon errors, 0 FD leaks, 0 zombies, and `PRAGMA integrity_check = ok`** (Section 4 below).
  - [x] Verify static musl build (`x86_64-unknown-linux-musl`) for minimal / `FROM scratch` container images — **passed (`15.08 MiB`, `static-pie linked`, zero `PT_INTERP`, 0 warnings, live smoke test passed)** (Section 4 below; `aarch64-unknown-linux-musl` cross-build remains optional if ARM64 images are needed).
  - [ ] Wire CI parity test against `cmd/minicrond/openapi.json` and `schema/minicrond.schema.json`.
  - [ ] Note ADR-26 trade-off explicitly: Rust bundles native C `sqlite3` (`rusqlite`) and C `libzstd` (`zstd-sys`); if pure-Rust memory-safe decompression of untrusted child logs is ever preferred over `libzstd`, `ruzstd` can replace decoding while keeping `zstd` or pure-Rust encoding.

---

## 4. Production-Graduation Verification Results (2026-12-30)

### 4.1 Real-Filesystem Storage-Fault Suite (`scripts/storage-faults/run.sh`)

Executed against `./rust/bin/minicrond` on a real 96 MiB ext4 loop mount (`-m 0`, 20 s per phase, `@every 1s` `tick` job + crash-looping `flaky` worker writing liveness markers outside the faulted image):

| Phase | Duration | `tick` runs | `flaky` starts | Daemon | `run_history` diagnostics |
|---|---:|---:|---:|---|---|
| `healthy` | 20 s | `20` | `7` | `alive` | `deferred=0 dropped=0 pending=0 read_only=False storage_degraded=False` |
| `disk-full` (`86,016 B` free) | 20 s | `20` | `7` | `alive` | `deferred=26 dropped=0 pending=26 read_only=False storage_degraded=True` |
| `space-freed` | 20 s | `20` | `7` | `alive` | `deferred=27 dropped=0 pending=0 read_only=False storage_degraded=False` |
| `db-write-locked` (`BEGIN EXCLUSIVE`) | 20 s | `19` | `5` | `alive` | `deferred=51 dropped=0 pending=25 read_only=False storage_degraded=True` |
| `lock-released` | 20 s | `20` | `7` | `alive` | `deferred=52 dropped=0 pending=0 read_only=False storage_degraded=False` |
| `boot-on-full-disk` (`run.sh`) | 20 s | `20` | `7` | `alive` | `deferred=20 dropped=0 pending=22 read_only=False storage_degraded=True` |
| `fs-shutdown` (`EXT4_IOC_SHUTDOWN` / EIO) | 20 s | `20` | `7` | `alive` | `deferred=47 dropped=0 pending=49 read_only=False storage_degraded=True` |

- **Recovery rows verified in `minicrond.db` after `space-freed`:** `flaky:22 tick:63` (`pending=0`, `dropped=0`).
- **Shutdown times:** `0.01 s` (healthy) and `0.01 s` (dead fs after `EXT4_IOC_SHUTDOWN`).
- **Boot on dead fs:** exited `1` cleanly (`Input/output error (os error 5)`, expected).
- **Additional `0 B` free boot-on-full-disk verification** (64 MiB ext4 filled to exact `0 B` available via `dd` before startup): booted cleanly in immutable read-only fallback (`read_only=True, storage_degraded=True, deferred=12, dropped=0, pending=12`), executed `8` `tick` runs and `3` `flaky` starts over 8 s, answered `minicrond status` over Unix socket, and shut down cleanly on `SIGTERM`.

### 4.2 Real-Workload Soak Test (`210 s`, Real Disk under `~/.cache/mc-soak-rust/`)

Ran `./rust/bin/minicrond` for `210 s` on real btrfs storage exercising all daemon subsystems concurrently:

- **Workload:** 6 workers (`w-sleeper`, `w-periodic`, `w-bursty`, `w-chatty`, `w-crashloop` with `restart_backoff_max = 4`, `w-retiring` hitting ADR-14 durable exhaustion at `max_restart_attempts = 2`), 7 jobs (`j-fast` `@every 1s`, `j-burst` `@every 2s` 30 KiB output, `j-skip` `on_overlap = "skip"`, `j-retry` `retries = 1`, `j-timeout` `timeout = 1`, API-managed `j-queue` burst-triggered 12× concurrently against `max_concurrent_runs = 6`, plus reload-toggled `j-config-toggle`), `disk_budget = 3 MiB` / `db_max_size = 2 MiB`.
- **Operations completed:**
  - `788` retained runs (`575` succeeded, `111` failed, `52` skipped, `41` timeout, `7` stopped, `2` missed); `132/132` `j-queue` runs completed (`76` overflowed into durable queue and drained cleanly).
  - `3` API reloads (`POST /api/v1/daemon/reload`) + `2` `SIGHUP` reloads, `11` API job CRUD + `?wait=true` cycles, `11` alert-channel CRUD cycles (redacted token preserved on edit), `3` CLI `export` / `import` round-trips.
  - **ADR-14 / ADR-25 verified live:** `w-retiring` stayed down across API `Reconcile` edits while exhausted and recovered immediately via `POST /api/v1/workers/w-retiring/start`; stopped `w-sleeper` likewise stayed down across `Reconcile` edits.
  - **Concurrent readers:** `140` `/api/v1/monitor`, `140` `/api/v1/metrics/runs`, `315` `/log`, `315` `/log/raw`, and `130` SSE `/log/stream` sessions (`1,560` events).
  - **ADR-10 disk budget & compaction:** 4 budget-pressure archive prunes (`136`, `104`, `143`, `185` runs removed); `minicrond-logs.db` compacted `608 KiB → 348 KiB` mid-soak; final `logs/` buffer dir `0.0 KiB` after shutdown (`166` archived runs, `207` chunks, `996 KiB` `logs.db` + `366 KiB` `log-archive`).
- **Stability & integrity:**
  - **RSS (post-warmup min / med / max / end):** `21.99 / 26.05 / 27.74 / 27.30 MiB` (plateaued; dropped after compaction).
  - **Open FDs (post-warmup min / med / max / end):** `39 / 43 / 51 / 43` (**0 FD leaks**).
  - **Threads:** constant `17` (`min=17, max=17`).
  - **Zombie children:** `0` across all 42 samples.
  - **Daemon `ERROR`s / panics:** `0`.
  - **Clean `SIGTERM` shutdown:** `0.026 s` (exit `0`).
  - **Post-shutdown SQLite `PRAGMA integrity_check`:** `minicrond.db` = `ok`, `minicrond-logs.db` = `ok`.

### 4.3 Static `musl` Build (`x86_64-unknown-linux-musl`)

- **Command (0 warnings on both glibc and musl):**
  ```sh
  rustup target add x86_64-unknown-linux-musl
  CC_x86_64_unknown_linux_musl=musl-gcc cargo build --release --target x86_64-unknown-linux-musl
  ```
- **Portability fix applied:** replaced deprecated `libc::time_t` cast in `src/cli/pid1.rs` (`timespec.tv_sec`) with `remaining.as_secs().min(i64::MAX as u64) as _`, eliminating the sole musl 1.2 deprecation warning.
- **Artifact verification:**
  - Size: **`15.08 MiB`** (`15,815,472 B`, stripped; comparable to `14.94 MiB` glibc Rust and `15.21 MiB` Go `CGO_ENABLED=0`).
  - `file`: `ELF 64-bit LSB pie executable, x86-64, version 1 (SYSV), static-pie linked, stripped`.
  - `ldd`: `statically linked`.
  - `readelf -l`: **no `PT_INTERP` segment** (true static binary; zero libc/libstdc++/`ld-musl` runtime dependency; runnable in `FROM scratch`).
- **Live end-to-end smoke test (static musl binary):** `version`, `schema`, Unix socket + TCP Bearer auth (`401` unauth → `200` `initial-token` → `200` `token --rotate`), >24 KiB job triggering plain→zstd promotion + archival (`425` frames, `32,477 B` raw, byte-identical pre/post archive read), `/api/v1/monitor`, `/api/v1/daemon`, clean `SIGTERM` shutdown in `0.011 s`, `PRAGMA integrity_check = ok` on both SQLite DBs, `0` daemon `ERROR`s.

---

## 5. Key Engineering & Performance Learnings

These concrete traps and measured wins from building and benchmarking `./rust` are recorded so future work preserves them:

1. **NEVER use `CommandExt::pre_exec` on the normal spawn path (`executor.rs`).**
   - Registering `pre_exec` forces Rust's stdlib on Linux to fall back from `posix_spawn` (`vfork`) to full `fork()`, copying page tables across every thread's VMA and hitting `mmap_lock` + COW faults.
   - Using `cmd.process_group(0)` when `run_as` is unset (reserving `pre_exec` strictly for `run_as` `setgroups`/`setgid`/`setuid`) dropped `tier-large` **sys CPU from `76.0 → 36.7–39.2 ms/s` (−52%)**, **total CPU from `93.2 → 54.7–56.2 ms/s` (−41%)**, `fire→child` p50 from `149 → 87.5 ms`, and 1 s CPU max from `487 → 153 ms`.
2. **Bound SSE per-stream backpressure & concurrent page reads (`api/handlers.rs`, `api/mod.rs`).**
   - Initial `mpsc::channel(16)` + full-page SSE string formatting caused 32 concurrent SSE clients × 1 MiB to spike to **`147.7 MiB` HWM**.
   - Changing to `mpsc::channel(1)`, streaming `64 KiB` formatted chunks (dropping `Vec<Frame>` immediately), and gating `read_stream_page` with a 4-slot `sse_read_slots` semaphore cut peak HWM by **−70% (`147.7 → 43.2–44.1 MiB`, half of Go's `81–83 MiB`)** and removes viewer-OOM risk even at the 64-stream limit.
3. **Size the Tokio runtime and blocking pool to CPU affinity (`daemon.rs`).**
   - Under `taskset -c 0` (1 CPU), `Builder::new_current_thread()` (`max_blocking_threads(6)`, 2 MiB stacks, 10 s keep-alive) gives `0 ms/s` CPU, `0 ctxsw/s`, and `4–6` max threads on idle profiles.
   - Under `taskset -c 0-1` (2 CPUs), capping `max_blocking_threads(8)` (instead of 16) prevented 16-thread thundering herd behind SQLite's single writer mutex and reduced involuntary context switches.
   - **Never do log file I/O on this runtime, and never take `logstore::Writer::mu` there** ([ADR-27](../docs/adr/0027-log-io-threads.md)). One worker blocked in `write(2)` on a hung disk stops every timer and socket of the daemon. Use the run's `RunLogTask` or `logs.io()`, and bound the wait.
4. **Keep zero-viewer idle paths strictly lazy & event-driven.**
   - `alerts::Dispatcher` spawns **0 OS threads** until the first alert or drop arrives.
   - `api/assets.rs` computes SHA-256 ETags and gzip bytes lazily via `OnceLock` on first `/assets/*` request, keeping zero-viewer cold start fast (`15 ms` best-case median) with 0 B heap spent on SPA compression.
   - `store` deferred history sync (ADR-23) and `logstore` group sync (ADR-20/22) use lazy `Condvar` sleeper threads; `supervisor` awaits `exec.wait(&run_id)` `watch` channels directly (eliminating Blood's `idle-sleepers` polling).
   - Keep `panic = "unwind"` in `[profile.release]` so `fault::call` (`catch_unwind`) preserves ADR-16 panic isolation in release builds.
5. **Bit-identical Go JSON & `spec_hash` parity (`model.rs`).**
   - Standard `serde_json` does not escape `<`, `>`, `&`, U+2028, or U+2029; Go's `encoding/json` (`SetEscapeHTML(true)`) does. `GoJsonFormatter` replicates those exact escapes, combined with exact 41-field `Definition` declaration order, `BTreeMap` sorted keys, `Option<bool>` preserving `Some(false)`, and `Option<Vec/BTreeMap>` separating omitted (`None`, inherits defaults) from explicit empty (`Some(empty)`) while still omitting empty collections on JSON output.
6. **Suppress `ExecutorError::Shutdown` in `scheduler::run_pass`.**
   - During staged shutdown, `exec.begin_shutdown()` runs before `sched.stop()`. Treating `ExecutorError::Shutdown` as a clean loop exit eliminates spurious `level=ERROR` bursts when 100+ jobs fire concurrently with `SIGTERM`.
7. **Linux PID 1 `SIGNAL_UNKILLABLE` nuance (`cli/pid1.rs`).**
   - On Linux, PID 1 silently drops unhandled `SIG_DFL` signals even if blocked. Installing no-op `sigaction` dispositions before `sigprocmask` + `sigwaitinfo` (and resetting them in child `pre_exec`) ensures `SIGTERM`/`SIGINT`/`SIGHUP`/`SIGQUIT` are reliably received and forwarded.
8. **Monitor `heap_bytes` measurement (`api/handlers.rs`).**
   - `/proc/self/statm` field 5 counts virtual `data + stack` (inflated by thread stack reservations); reading `RssAnon` from `/proc/self/status` reflects real resident heap memory.
9. **Use Rust's default `rust-lld` linker for static `musl` builds (do NOT set `CARGO_TARGET_..._LINKER=musl-gcc`).**
   - Setting `CC_x86_64_unknown_linux_musl=musl-gcc` compiles the bundled C crates (`rusqlite`, `zstd-sys`, `aws-lc-sys`) against musl headers, while letting `rustc` link via its built-in `rust-lld` emits a true `static-pie linked` binary with **no `PT_INTERP`** (`FROM scratch`-ready).
   - Overriding `CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=musl-gcc` silently injects `PT_INTERP /lib/ld-musl-x86_64.so.1`, which breaks in `FROM scratch` containers even when `-C target-feature=+crt-static` is passed.
10. **Known future optimization opportunities (if needed later):**
   - `tier-large` context switches (`1,937/s` vs Blood's `703/s`) come from per-call `spawn_blocking` handoffs for `store` relaxed writes (`create_run`, `start_run`, `finish_run`, `set_schedule_state`). A dedicated single-writer channel batching multiple relaxed SQLite writes per wakeup would cut both `ctxsw/s` and lock contention further.
   - A shared single-task SSE pump (like Blood's) could bring 32-client SSE HWM from `44 MiB` down toward `20 MiB` if heavy live viewing ever becomes a goal (not currently prioritized under `AGENTS.md`).

---

## 6. Playbook: Keeping `./rust` Synced With Future Go Changes

When updating `./rust` after Go moves past baseline `701a203`:

### Step 1: Audit Go Changes Since Last Sync

```sh
git log 701a203..HEAD --oneline -- docs/adr/ AGENTS.md docs/http-api.md docs/configuration.md
git diff --stat 701a203..HEAD -- internal/ cmd/ schema/ web/
```

Read any new ADRs **before** reading Go diffs so invariants and trade-offs stay intact.

### Step 2: Change-Mapping Cheat Sheet (Go → Rust)

| If Go changed... | Update in `./rust` | Watch out for |
|---|---|---|
| `internal/model/*.go` | `src/model.rs` | Preserve exact struct field order, `omitempty`/`omitzero`, and `GoJsonFormatter` escaping for `spec_hash`. |
| `internal/config/*.go` | `src/config.rs` | Keep `#[serde(deny_unknown_fields)]`, `ExplicitFlags` (`timeout = 0`/`retries = 0`), `disk_min_free: Option<i64>`, and `restart_required_diff`. |
| `internal/store/*.go` | `src/sqlite.rs`, `src/store.rs` | Keep `BEGIN IMMEDIATE`, `discard_on_bad` on `PRAGMA synchronous` restore failure, ADR-23 2 s deferred sync, and RO `open_immutable` fallback. |
| `internal/logdb/*.go` / `internal/logstore/*.go` | `src/logdb.rs`, `src/logstore.rs` | Preserve 24 B BE frame header, flat `logs/<run>.*` layout, plain→zstd 16 KiB promotion, commit-before-rename for `>= 64 KiB` chunks, and stepped `incremental_vacuum(1024)`. |
| `internal/executor/*.go` | `src/executor.rs` | Keep `cmd.process_group(0)` (`posix_spawn`/`vfork`) for normal spawns, zero-thread `AsyncFd` pipes + `pidfd_open`, 2 s admission DB timeout, and log file I/O only in `RunLogTask` (ADR-27; Go's inline `logs.Open`/`sealLogs` must not be ported as inline calls). |
| `internal/scheduler/*.go` | `src/cron.rs`, `src/tz.rs`, `src/scheduler.rs` | Keep `zone_bounds` DST fold/gap tests and `ExecutorError::Shutdown` suppression. |
| `internal/supervisor/*.go` | `src/supervisor.rs` | Preserve ADR-14 epoch fencing, ADR-25 `reload` vs `reconcile`, and zero-poll `exec.wait` awaiting. |
| `internal/alerts/*.go` | `src/alerts.rs` | Keep lazy zero-idle-thread spawning and never leak `bot_token`/URLs in errors. |
| `internal/api/*.go` | `src/api/{mod,handlers,readlimit,assets}.rs` | Keep `/api/v1/*` media-type allowlist, `mpsc::channel(1)` + `sse_read_slots` SSE bounds, and `SO_PEERCRED` auth. |
| `internal/daemon/*.go` | `src/daemon.rs` | Keep CPU-affinity Tokio runtime sizing and 12-step staged shutdown (`maintenance_stuck` DB-close guard). |
| `cmd/minicrond/*.go` | `src/cli/{mod,pid1,crontab,service}.rs` | Keep `MINICROND_*` precedence, 503 busy retries, descriptor-relative `openat`/`O_NOFOLLOW` service ops, and PID 1 `sigaction` + `sigwaitinfo`. |
| `web/`, `schema/`, `openapi.json` | Update hashed filenames in `src/api/assets.rs` & `build.rs` if `app-*.js`/`style-*.css` changed | Bytes are embedded automatically via `include_bytes!`; no codegen step needed. |

### Step 3: Build, Verify & Re-Benchmark

```sh
# 1. Test & build Rust (verify 0 warnings)
cd rust
cargo test
taskset -c 0 cargo test --lib daemon
cargo build --release
mkdir -p bin && cp --remove-destination target/release/minicrond bin/minicrond

# 2. Rebuild Go from HEAD
cd ..
make build

# 3. 3-way real-disk bench-5a comparison (on real disk, NOT /tmp)
SCENARIOS="idle-empty idle-sleepers active tier-large" REPS=2 DURATION=30 WARMUP=10 \
  STRACE=0 DAEMON_CPU=0 TIER_DAEMON_CPU=0-1 CHILD_CPUS=2-6 SAMPLER_CPU=7 \
  scripts/bench-5a/run-profile.sh ./bin/minicrond ~/.cache/mcb-go
SCENARIOS="idle-empty idle-sleepers active tier-large" REPS=2 DURATION=30 WARMUP=10 \
  STRACE=0 DAEMON_CPU=0 TIER_DAEMON_CPU=0-1 CHILD_CPUS=2-6 SAMPLER_CPU=7 \
  scripts/bench-5a/run-profile.sh ./rust/bin/minicrond ~/.cache/mcb-rust
SCENARIOS="idle-empty idle-sleepers active tier-large" REPS=2 DURATION=30 WARMUP=10 \
  STRACE=0 DAEMON_CPU=0 TIER_DAEMON_CPU=0-1 CHILD_CPUS=2-6 SAMPLER_CPU=7 \
  scripts/bench-5a/run-profile.sh ./blood/bin/minicrond ~/.cache/mcb-blood
python3 scripts/bench-5a/summarize.py ~/.cache/mcb-go ~/.cache/mcb-rust
python3 scripts/bench-5a/summarize.py ~/.cache/mcb-rust ~/.cache/mcb-blood
```

After verifying parity and benchmarks, update the **Go baseline commit** and **Benchmark Results** sections at the top of this file and commit.
