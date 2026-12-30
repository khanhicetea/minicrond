# minicrond — Blood Port (Experiment & Reference)

> **Status:** Complete behavioral port at Go baseline `701a203` (`v0.10.4`), built with **Blood `v0.0.26`** (`2026-12-30`).  
> **Decision:** **Keep Go as the production implementation.** Hold switching to Blood until Blood reaches `1.0` and meets the readiness criteria below.

This directory contains a full port of `minicrond` (scheduler, executor, supervisor, SQLite metadata & log archive stores, hybrid zstd logstore, 36-route HTTP/SSE API, embedded Web UI, Telegram alerts, CLI, and PID 1 init) written in [Blood](https://github.com/anomalyco/blood). It was built to evaluate Blood's ergonomics, binary footprint, memory usage, and real-disk runtime performance against the Go implementation without changing any public API, CLI, or storage contracts.

---

## 1. Port Summary & Architecture Mapping

- **Go baseline commit:** `701a203` (`v0.10.4`, Go `1.27.5`, `CGO_ENABLED=0`)
- **Blood toolchain:** `blood 0.0.26 (#9278c48e, store vintage #33f2e756)` + `Clang 23.1.5`
- **Blood packages used:** `bsqlite` (pure-Blood SQLite 3), `toml`, `time` (IANA tz + DST `LocalResolve`), `http`, `http.tls`, plus `std.compress.{zstd,gzip}`, `std.json`, `std.crypto`, `std.enc`.
- **Size:** 35 `.blood` files + 1 Linux POSIX helper (`c/posix_helper.c`, 855 lines) + generated `.rodata` asset bundle (`c/assets_data.c`), ~38K lines total (including tests).
- **Validation at port completion:**
  - `blood check`: `ok: check`
  - `blood test`: **118/118 passed** (including `daemon_tests.blood` under `taskset -c 0`)
  - Live Go-vs-Blood API & CLI parity script passed identically on both binaries.

### Go → Blood Module Map

| Go package / file | Blood file(s) | Notes & architectural changes |
|---|---|---|
| `internal/model` | `src/model.blood` | Exact Go `encoding/json` field order, `omitempty`/`omitzero`, HTML `<`/`>`/`&` escaping, sorted map keys for identical `spec_hash`. |
| `internal/config` | `src/config.blood` | Strict TOML via `toml`, explicit-zero `timeout`/`retries` preservation, `EditableInput`, import/export. |
| `internal/trustedpath` | `src/trustedpath.blood` | ADR-15 root-owned, non-`0022`-writable, 40-symlink-capped resolver via `lstat`/`readlink`. |
| `internal/procstats` | `src/procstats.blood` | Linux `/proc/<pid>/stat` parser (last `)` split, `USER_HZ=100`, `rss × pagesize`). |
| `internal/sqlite` | `src/sqlite.blood` | Pure-Blood `bsqlite` writer + reader handles, `application_id`/`user_version` checks, RO fallback. |
| `internal/store` | `src/store.blood` | `minicrond.db` schema, guarded run transitions, 24h idempotency, durable queue (ADR-9/25), alert channels (ADR-13), worker exhaustion (ADR-14), retention, metrics p50/p95, deferred history sync (ADR-23). |
| `internal/logdb` | `src/logdb.blood` | `minicrond-logs.db` schema, inline blobs vs external `log-archive/` files (ADR-20), cursor reads, pruning. |
| `internal/logstore` | `src/logstore.blood` | 24B BE binary frames, flat `logs/<run>.{json,NNNNNN.zst}` (ADR-24), plain→zstd 16 KiB adaptive capture (ADR-21), group-sync & archive-on-group-sync (ADR-20/22), orphan salvage/quarantine, ADR-10 disk budget. |
| `internal/executor` | `src/executor.blood` | **Single-thread `epoll` + `pidfd` reactor** (zero per-child threads) + 1 background thread for ADR-16 finalizer, ADR-9/25 queue drain, retries, and ADR-23 sync. |
| `internal/scheduler` | `src/cron.blood`, `src/scheduler.blood` | 5-field cron + descriptors + `@every`, DST fold/gap via `time.TimeZone.resolve_local`, single-thread event loop (zero per-job threads). |
| `internal/supervisor` | `src/supervisor.blood` | Single-thread state machine, restart policies, backoff vs retire exhaustion (ADR-14), `Reload` vs `Reconcile` (ADR-25). |
| `internal/alerts` + `daemon/alert_park.go` | `src/alerts.blood` | Bounded async dispatcher (queue 256, drop ring 256, 3500B batch splitting), native `http.tls` Telegram POST with credential redaction, ADR-16 alert parking. |
| `internal/api` + `assets/*` | `src/http_wire.blood`, `src/api.blood`, `c/assets_data.c` | Dual TCP + Unix (`SO_PEERCRED`) HTTP/1.1 server, all 36 routes, ADR-11 `ReadGate`, **single-thread 64-stream SSE pump**, pre-gzipped embedded SPA + `openapi.json`. |
| `internal/daemon` | `src/daemon.blood` | Composition root, dual `flock` + RO-volume fallback, `[[init]]`, hot reload, maintenance loops, staged shutdown. Uses `std.sys.Thread.spawn` (~14 named OS threads) instead of `PoolTasks` so 1-CPU pinning (`taskset -c 0`) never starves. |
| `cmd/minicrond` | `src/cli.blood`, `src/main.blood` | All 20+ CLI subcommands, Unix/TCP client, crontab importer, systemd service generator, PID 1 init reaper. |
| Linux syscalls not in `std` | `c/posix_helper.c`, `src/posix.blood` | `fork`/`setpgid`/`setuid`/`setgid`/`execve`, `pidfd_open`, `wait4` (`rusage`), `epoll`, `eventfd`, `statvfs`, `flock`, `lstat`, `SO_PEERCRED`, signal self-pipe. |

### Known Deliberate Divergences in Blood `0.0.26`

1. **`bsqlite` SQLite feature gaps:**
   - `PRAGMA journal_size_limit` is unsupported (skipped).
   - `PRAGMA auto_vacuum=INCREMENTAL` / `incremental_vacuum` is unsupported — `logdb.compact()` falls back to full `VACUUM` (blocking the log DB writer, regressing ADR-25).
   - Expression indexes in `CREATE INDEX` are unsupported — `idx_runs_retention` indexes `(definition_id, ended_us DESC, run_id DESC)` instead of `COALESCE(ended_us, queued_us) DESC`.
2. **Linux C shim & generated assets:**
   - `c/posix_helper.c` handles Linux process/signal/epoll/statvfs syscalls not yet in Blood `std`.
   - `c/assets_data.c` embeds `minicrond.schema.json`, `openapi.json`, `index.html`, `app-*.js`, and `style-*.css` as C `.rodata` arrays to avoid slow compiler parsing of 700 KiB of static blobs.

---

## 2. Benchmark Results: Go `0.10.4` vs Blood `0.7.1-blood` (2026-12-30)

### Environment & Methodology

- **Host:** Linux x86-64 (8 vCPUs, btrfs `/dev/sda2`, real disk under `~/.cache/mcb-final/`).
- **Real-disk suite (`scripts/bench-5a/run-profile.sh` + `summarize.py`):** ABBA-interleaved (`Go r1 → Blood r1 → Blood r2 → Go r2`), `2` reps/scenario, `30s` window + `10s` warmup, `DAEMON_CPU=0` (`idle-*`, `active`), `TIER_DAEMON_CPU=0-1` (`tier-large`), `CHILD_CPUS=2-6`, `SAMPLER_CPU=7`, default durability (`synchronous = "full"`, ADR-23 deferred history sync, batched log fsync).
- **Zero errors:** Both Go and Blood emitted `0` `WARN`/`ERROR` lines across every run.

### Real-Disk Zero-Viewer Profiles (`bench-5a`)

| Metric | `idle-empty` Go | `idle-empty` Blood | `idle-sleepers` Go | `idle-sleepers` Blood | `active` (5A) Go | `active` (5A) Blood | `tier-large` (100w/300j) Go | `tier-large` (100w/300j) Blood |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **CPU total (`schedstat`, ms/s)** | `0.018` | `0.179` | `0.014` | `1.51` | `9.84` | `10.2` (+3.7%) | `71.8` | `78.3` (+9.1%) |
| **User CPU (ms/s)** | `0` | `0.17` | `0` | `1.00` | `5.50` | **`4.67` (−15%)** | `36.0` | **`34.2` (−5%)** |
| **Sys CPU (ms/s)** | `0` | `0.17` | `0` | `0.83` | `4.33` | `5.50` (+27%) | `35.7` | `44.2` (+24%) |
| **1s CPU p95 / max (ms)** | `0.04 / 0.46` | `0.37 / 0.63` | `0.10 / 0.26` | `2.41 / 2.95` | `15.1 / 19.8` | **`14.7 / 15.8`** | `132 / 170` | `168 / 208` |
| **Context switches/s** | `1.45` | `5.6` | `1.15` | `29.9` | `282` | **`126` (−55%)** | `1,750` | **`694` (−60%)** |
| **RSS median / max (MiB)** | `15.4 / 15.6` | **`15.0 / 15.0`** | `18.4 / 18.4` | **`16.2 / 16.2`** | `24.0 / 24.7` | **`19.3 / 19.9` (−20%)** | `67.2 / 71.5` | **`42.5 / 46.6` (−37%)** |
| **Threads max (Go goroutines)** | `7` (`22`) | `14` | `12.5` (`72`) | `14` | `14` (`90`) | `14` | `15.5` (`1,095`) | **`14`** |
| **Write / Read syscalls/s** | `0 / 0` | `0 / 0.3` | `0 / 0` | `0 / 20.2` | `274 / 323` | `263 / 471` | `3,246 / 3,550` | **`2,031 / 2,979` (−37% / −16%)** |
| **Block flushes/s (system-wide)** | `10.8` | `10.4` | `10.7` | `10.4` | `13.2` | `14.5` | `29.2` | `66.7` |
| **Data dir after shutdown (MiB)** | `0.16` | `0.16` | `0.19` | `0.18` | `0.50` | **`0.48`** | `3.62` | **`3.26` (−10%)** |
| **Runs started in window** | `0` | `0` | `0` | `0` | `88` | `88` | `830` | `828` |
| **`fire→child` p50 / p95 (ms)** | – | – | – | – | `12.0 / 23.6` | **`10.3 / 18.9` (−20% p95)** | `96.9 / 244` | `164 / 365` |
| **`exit→ended` p50 (ms)** | – | – | – | – | `0.61` | **`0.51`** | `0.84` | **`0.73`** |
| **Shutdown (s)*** | `0.008` | `0.012` | `0.018` | – | `0.039` | **`0.030`** | `0.210` | – |
| **Daemon `WARN`/`ERROR`** | `0` | `0` | `0` | `0` | `0` | `0` | `0` | `0` |

*\*Blood shutdown was verified after fixing the post-`stop` wakeup signal in `daemon.blood` (`0.012s` on `idle-empty`, `0.030s` on `active`, with `active` at `9.34 ms/s` CPU, `118 ctxsw/s`, `18.7 MiB` RSS).*

### HTTP API, Concurrency & SSE (Unix Socket)

| Benchmark | Go (`0.10.4`) | Blood (`0.7.1-blood`) | Delta (Blood vs Go) |
|---|---:|---:|---:|
| **Binary size** | `15.2 MiB` | **`9.7 MiB`** | **−36%** |
| **Cold start to `/readyz` (median of 5)** | **`26.6 ms`** | `36.8 ms` | +38% (eager SPA pre-gzip) |
| **Loaded API (`8×16` `?wait=true`, 32 KiB/run + concurrent `/runs` & `/metrics`)** | `375–400 runs/s` (`320–341 ms`) | **`509–581 runs/s` (`220–251 ms`)** | **+41% throughput** |
| — `trigger?wait=true` p50 / p95 | `18.1 ms / 30.8–32.3 ms` | **`12.9 ms / 17.1–27.0 ms`** | **−29% p50 latency** |
| — Loaded peak RSS | `24.1–24.5 MiB` | **`20.3–21.2 MiB`** | **−15% RSS** |
| **32 concurrent SSE clients × 1 MiB (524,320 events)** | `1,603 ms` | **`1,048 ms`** | **−35% wall time** |
| — SSE peak RSS | `39.0 MiB` | **`20.6 MiB`** | **−47% RSS** |

---

## 3. Decision: Why We Keep Go and Wait for Blood 1.0

Even if Blood passed 100% of Go's test suite, **Go remained the right production choice at the time of this experiment** under `minicrond`'s priority order (`../../AGENTS.md`) (Rust has since graduated to the primary implementation at the repo root; Go lives in `../go/`):

1. **Correctness & security come first.** Blood `0.0.26` is explicitly pre-alpha: no backward compatibility before 1.0, known ownership-checker gaps, **unaudited cryptography and TLS** (`std.crypto`, `tls`, `http.tls`), and a Clang 23.1.5 `-O2/-O3` loop-vectorization miscompile warning. For a PID-1 unattended daemon managing credentials and Telegram HTTPS alerts, unaudited crypto/TLS and a moving compiler are disqualifying.
2. **Modest real-world upside on the target 5A server.** On a 1 CPU / 512 MiB VPS running `active`, Go already uses only `24.0 MiB` RSS (4.7% of RAM) and `9.84 ms/s` CPU (~1% of 1 CPU). Saving `~4.7 MiB` of RAM does not justify taking on pre-1.0 risk.
3. **Storage & syscall gaps offset user-CPU wins at high load.** On `tier-large`, Blood's user CPU is 5% lower and RSS is 37% lower, but `bsqlite` triggers ~2× as many block flushes (`66.7/s` vs `29.2/s`) and lacks `auto_vacuum=INCREMENTAL` (reintroducing blocking `VACUUM` compaction that ADR-25 explicitly eliminated).
4. **Build & portability simplicity (ADR-26).** Go builds a pure `CGO_ENABLED=0` static binary with zero C code. The Blood port currently requires `c/posix_helper.c` (Linux-only POSIX/epoll/pidfd glue) and `c/assets_data.c`.

### What We Are Waiting For in Blood 1.0 (Revisit Criteria)

Re-evaluate replacing or shipping Blood alongside Go when **all** of the following hold:

- [ ] **Blood `1.0` stability:** Stable language/stdlib API, closed ownership-checker soundness gaps, and clean native builds without Clang vectorization workarounds.
- [ ] **Audited crypto & TLS:** `std.crypto`, `tls`, and `http.tls` security-audited for production use.
- [ ] **`bsqlite` SQLite parity:** `PRAGMA auto_vacuum=INCREMENTAL` + `incremental_vacuum`, `PRAGMA journal_size_limit`, expression indexes, and WAL flush rates matching `modernc.org/sqlite` on `tier-large`.
- [ ] **Eliminate the C shim:** Blood `std.sys` exposes `setpgid`, `setuid`/`setgid`, `wait4` with `rusage`, `pidfd`/process exit polling, `statvfs`, `flock`, `lstat` UID/mode, and compile-time asset embedding (`@embed_bytes`), allowing deletion of `c/posix_helper.c` and `c/assets_data.c`.
- [ ] **Zero-poll worker supervision:** Wire `executor` run-exit notifications directly into `supervisor`'s wake `eventfd` so `idle-sleepers` drops from `29.9` ctxsw/s (`1.51 ms/s`) to Go's `~1` ctxsw/s (`0.014 ms/s`).

---

## 4. Playbook: Keeping `./blood` Synced With Future Go Changes

When resuming work on `./blood` after Go has moved ahead of `701a203`, follow this exact workflow so updates stay fast, incremental, and faithful to every ADR.

### Step 1: Audit What Changed on Go Since the Last Sync

Always diff from the **Go baseline commit** recorded at the top of this file (update that hash after each sync!):

```sh
# 1. Inspect new ADRs and behavioral contract changes FIRST
git log 701a203..HEAD --oneline -- docs/adr/ AGENTS.md docs/http-api.md docs/configuration.md

# 2. See every touched Go package & contract file
git diff --stat 701a203..HEAD -- internal/ cmd/ schema/ web/

# 3. Inspect changes per subsystem
git log -p 701a203..HEAD -- internal/store/
```

Read any new ADRs **before** reading Go diffs — ADRs explain *why* an invariant or trade-off exists (e.g. "never pace live queue items", "never add a full `log_runs` scan to a prune batch").

### Step 2: Upgrade Blood Toolchain (If Needed)

```sh
blood update
blood --version
cd blood
blood rewrite --to <NEW_VER>          # preview syntax migrations
blood rewrite --to <NEW_VER> --apply  # apply migrations
blood pkg update                      # align toml/time/bsqlite/http to new release tag
blood check && blood test
```

Check `~/.blood/default/share/skill/SKILL.md` and `blood guide upgrading` before editing code if the compiler major/minor version changed.

### Step 3: Change-Mapping Cheat Sheet (Go → Blood)

| If Go changed... | Update in `./blood` | Watch out for |
|---|---|---|
| `internal/model/*.go` | `src/model.blood`, `src/model_tests.blood` | Keep `encode_definition_json` exact field order, omission rules, and `<`/`>`/`&` escaping so `spec_hash` stays bit-identical to Go. |
| `internal/config/*.go` | `src/config.blood`, `src/config_tests.blood` | Preserve explicit-zero `timeout`/`retries` (`ExplicitFlags`) and strict unknown-field rejection. |
| `internal/store/*.go` | `src/sqlite.blood`, `src/store.blood`, `src/store_tests.blood` | Check if new SQL uses features `bsqlite` rejects (expression indexes, certain CTEs). Test Python `sqlite3` interop if schema changes. |
| `internal/logdb/*.go` / `internal/logstore/*.go` | `src/logdb.blood`, `src/logstore.blood`, `src/logstore_tests.blood` | Preserve 24B BE frame header, flat `logs/<run>.*` layout, plain→zstd 16 KiB promotion, commit-before-rename for `>= 64 KiB` chunks. |
| `internal/executor/*.go` | `src/executor.blood`, `src/executor_tests.blood` | Keep zero-per-child-thread `epoll` + `pidfd` reactor; never spawn OS threads per run or per pipe. |
| `internal/scheduler/*.go` | `src/cron.blood`, `src/scheduler.blood`, `src/scheduler_tests.blood` | Keep single-thread loop and DST fold/gap tests (`America/New_York`, `Europe/Berlin`, `Australia/Lord_Howe`). |
| `internal/supervisor/*.go` | `src/supervisor.blood`, `src/supervisor_tests.blood` | Preserve ADR-14 durable exhaustion epoch guard and ADR-25 `Reload` vs `Reconcile` split. |
| `internal/alerts/*.go` | `src/alerts.blood`, `src/alerts_tests.blood` | Never leak `bot_token` or raw Telegram URLs in errors or audit logs. |
| `internal/api/*.go` | `src/http_wire.blood`, `src/api.blood`, `src/api_tests.blood` | Keep all `/api/v1/*` responses within the 4 allowed media types; keep SSE on the single SSE pump thread. |
| `internal/daemon/*.go` | `src/daemon.blood`, `src/daemon_tests.blood` | Keep `std.sys.Thread.spawn` (NOT `PoolTasks`) for daemon loops; re-signal wake fds after setting `stop = true`. |
| `cmd/minicrond/*.go` | `src/cli.blood`, `src/main.blood`, `src/cli_tests.blood` | Keep `MINICROND_*` env precedence, `503 read_busy` retries, and PID 1 signal forwarding/reaping. |
| `web/`, `schema/minicrond.schema.json`, `cmd/minicrond/openapi.json` | Regenerate `c/assets_data.c` | Run the regeneration snippet below whenever UI assets, JSON Schema, or OpenAPI change. |

### Step 4: Regenerate Embedded Assets (`ports/blood/c/assets_data.c`)

Whenever `web/` is rebuilt (updating `web/dist/*`) or `schema/{minicrond.schema.json,openapi.json}` changes, check the exact hashed `.js`/`.css` filenames in `web/dist/`, update `src/http_wire.blood` if asset filenames changed, and regenerate `c/assets_data.c`:

```sh
python3 - <<'EOF'
import pathlib

root = pathlib.Path("/home/kit/Code/minicrond")
out = root / "ports/blood/c/assets_data.c"
assets_dir = root / "web/dist"
app_js = next(assets_dir.glob("app-*.js"))
style_css = next(assets_dir.glob("style-*.css"))

files = [
    ("schema_json", root / "schema/minicrond.schema.json"),
    ("openapi_json", root / "schema/openapi.json"),
    ("index_html", assets_dir / "index.html"),
    ("app_js", app_js),
    ("style_css", style_css),
]

lines = ["#include <stdint.h>", "#include <stddef.h>", "#include <string.h>", ""]
for name, path in files:
    data = path.read_bytes()
    lines.append(f"static const uint8_t asset_{name}[] = {{")
    for i in range(0, len(data), 16):
        lines.append("  " + ",".join(str(b) for b in data[i:i+16]) + ",")
    lines.append("};")
    lines.append(f"uint64_t mc_asset_{name}_len(void) {{ return (uint64_t){len(data)}; }}")
    lines.append(f"uint64_t mc_asset_{name}_copy(uint8_t *dst, size_t cap) {{ size_t n = {len(data)} < cap ? {len(data)} : cap; memcpy(dst, asset_{name}, n); return (uint64_t)n; }}")
    lines.append("")

out.write_text("\n".join(lines))
print(f"Wrote {out} ({app_js.name}, {style_css.name})")
EOF
```

### Step 5: Blood-Specific Traps Learned During This Port

Save yourself hours by remembering these hard-won lessons:

1. **Never put long-lived blocking daemon loops in `std.tasks.PoolTasks`.** Under `taskset -c 0` (used by `bench-5a`), `PoolTasks.width()` is `1` and C `epoll_wait`/`poll_readable` calls do not lend pool slots — multiple `fork`s will starve. Use `std.sys.Thread.spawn` for daemon loops.
2. **Event-driven idle wakeups + post-`stop` wake signals.** Every background loop must block on its `eventfd` or `Channel` with long idle timeouts (`10s`), AND shutdown must signal every wake `eventfd` **after** storing `stop = true` (otherwise a thread that raced between `begin_shutdown()` and `stop = true` sleeps the full 10s before joining).
3. **`linear` handles (`Store`, `LogDb`, `LogStore`, `Executor`, `Scheduler`, `Supervisor`, `Dispatcher`, `api.Server`).** Always consume them on every path (`defer ...release(move x)` or `close(move x)`). `std.sys.Thread.spawn(move arg, ...)` moves `linear` structs directly without wrapper channels; inside `std.tasks` `fork`, pass them via a 1-slot `Channel<T>`.
4. **Keep `run_loop` service rows `Shareable`-only.** Do not require `std.sys.Env` inside spawned threads — snapshot env vars in `DaemonEnv` on the main thread (or read `/proc/self/environ` as `executor.blood` does).
5. **Parallel agent / test isolation.** When running multiple `blood test` processes concurrently, pass distinct `BLOOD_DB=/home/kit/.cache/blood-<tag>` directories so they never contend on the default store cache.

### Step 6: Verify & Re-Benchmark

```sh
# 1. Build & test Blood
cd ports/blood
blood check
blood test
blood build -o bin/minicrond
taskset -c 0 blood test src/daemon_tests.blood

# 2. Rebuild main Rust binary from HEAD
cd ../..
make build

# 3. Quick real-disk 5A comparison (short path on real disk, NOT /tmp)
SCENARIOS="idle-empty idle-sleepers active tier-large" REPS=2 DURATION=30 WARMUP=10 \
  STRACE=0 DAEMON_CPU=0 TIER_DAEMON_CPU=0-1 CHILD_CPUS=2-6 SAMPLER_CPU=7 \
  scripts/bench-5a/run-profile.sh ./bin/minicrond ~/.cache/mcb-rust
SCENARIOS="idle-empty idle-sleepers active tier-large" REPS=2 DURATION=30 WARMUP=10 \
  STRACE=0 DAEMON_CPU=0 TIER_DAEMON_CPU=0-1 CHILD_CPUS=2-6 SAMPLER_CPU=7 \
  scripts/bench-5a/run-profile.sh ./ports/blood/bin/minicrond ~/.cache/mcb-blood
python3 scripts/bench-5a/summarize.py ~/.cache/mcb-rust ~/.cache/mcb-blood
```

After verifying parity and benchmarks, update the **Go baseline commit** and **Benchmark Results** sections at the top of this file and commit.
