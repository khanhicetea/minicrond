# ADR-26: Keep pure-Go SQLite and zstd (reject CGo SQLite + libzstd)

- Status: accepted (owner decision 2026-12-23, after the measurements below; the
  experimental CGo branch was deleted)
- Date: 2026-12-23
- Related: [ADR-5](0005-v01-foundations.md) (stack and single-binary build),
  [ADR-8](0008-background-first-trade-offs.md) 5A (small-server tuning),
  [ADR-21](0021-adaptive-log-capture.md) (adaptive log capture),
  [ADR-23](0023-deferred-history-sync.md) (deferred history sync)

## Context

After ADR-17 through ADR-25, CPU profiles of loaded benchmarks and large-tier
workloads showed `modernc.org/sqlite` (C-to-Go transpiled SQLite with emulated
libc locking and TLS) and `github.com/klauspost/compress/zstd` as the largest
remaining user-space CPU consumers. Replacing both with native C libraries via
CGo (`github.com/mattn/go-sqlite3` and system `libzstd`) was tested to see
whether it delivered a step-change speedup on the primary zero-viewer
background workload or justified giving up `CGO_ENABLED=0` static builds.

## Decision

Keep `CGO_ENABLED=0` with `modernc.org/sqlite` and
`github.com/klauspost/compress/zstd`. Do **not** adopt CGo SQLite or `libzstd`.

The experimental branch (`exp/cgo-native-sqlite-zstd`, deleted after
measurement) implemented and tested the full CGo alternative before rejecting
it:

1. **SQLite:** replaced `modernc.org/sqlite` with
   `github.com/mattn/go-sqlite3 v1.14.55` (also verified against system
   `libsqlite3 3.54.1` via `-tags libsqlite3`), using role-specific
   `ConnectHook` drivers to preserve every writer/reader/immutable PRAGMA
   invariant (`synchronous`, `foreign_keys=ON`, `busy_timeout=5000`,
   `journal_size_limit=64MiB`, `query_only=1`, `_txlock=immediate`, `mode=ro`,
   `immutable=1`).
   - **Driver quirk observed:** `mattn/go-sqlite3` spawns a goroutine and
     channel on every `ExecContext`/`BeginTx` whenever `ctx.Done() != nil`,
     which took >50% CPU on write microbenchmarks. Wrapping `ExecContext`,
     `BeginTx`, and `PrepareContext` to check `ctx.Err()` and run synchronously
     on the calling goroutine (while keeping `QueryContext`'s `context.AfterFunc`
     cancellation and `logdb.writeConn`'s 100 ms busy slices) removed that
     overhead (`PutChunks/chunks_16` fell from 168.9 to 88.1 µs;
     `RunTransitionIndexCost` from 170–252 to 87–111 µs, or 64–74 µs with
     `-tags libsqlite3`). Keep this note in mind if CGo SQLite is ever
     revisited.
2. **zstd:** replaced `github.com/klauspost/compress/zstd` with an internal CGo
   wrapper (`internal/zstdcgo`, ~570 lines) linking system `libzstd 1.6.0` via
   `#cgo pkg-config: libzstd`, using pooled `ZSTD_CCtx`/`ZSTD_DCtx`, 64 KiB
   Go-side staging buffers to amortize CGo crossings, `windowLog=17` (128 KiB),
   decoder `windowLogMax=24` (16 MiB), fast level `-1`, `runtime.AddCleanup`
   plus explicit `Release()` on close/checkpoint, and streaming `Flush` /
   plain-block / torn-frame salvage semantics.

## Why CGo was rejected

- **Negligible real-disk zero-viewer gain:** on the 5A small-server profile
  (`active`, btrfs), total daemon CPU moved from 11.1 to 10.9 ms/s (−1.8%) and
  median RSS from 23.8 to 23.1 MiB (−0.7 MiB)—effectively noise. Even on the
  300-job / 100-worker `tier-large` stress profile, total daemon CPU dropped
  only 3.7% (91.8 → 88.4 ms/s): user CPU fell 17.7% (45.3 → 37.3 ms/s), but
  kernel syscall time (`fork`/`exec`, pipes, filesystem I/O at ~51 ms/s)
  dominates total runtime either way.
- **Build, release, and packaging cost:** giving up `CGO_ENABLED=0` turns
  single-command cross-arch builds (`linux/amd64`, `linux/arm64`) in the
  `Makefile`, `Dockerfile`, and GitHub Actions release workflow into C
  toolchain + `libzstd` + static musl/Zig (or glibc-pinned) builds, and
  introduces bundled-vs-system library ABI variance.
- **Security and maintainability:** `libzstd` adds ~570 lines of `unsafe`/CGo
  binding and manual C context lifetime management directly on untrusted child
  output and archived log blobs, trading Go memory safety for 1.4×–2.1× gains
  that mostly benefit secondary viewer/download paths or synthetic bursts.

## Guarantees, bounds, and accepted downsides

- **Kept:** `CGO_ENABLED=0` static builds for Linux `amd64`/`arm64`, memory-safe
  Go parsing/decompression of child logs and archives, zero C toolchain
  dependencies, and all existing execution/durability guarantees.
- **Accepted downside:** pure SQLite queries/deletes and archived log
  reads/downloads remain 1.3×–2.1× slower than CGo equivalents, `BenchmarkDaemonLoaded`
  runs ~22% slower with ~2× heap allocations (mostly burst zstd/pipe churn),
  and the 300-job stress tier uses ~12 MiB more median RSS (~71.5 vs 59.3 MiB)
  and ~18% more user CPU. Under [AGENTS.md](../../AGENTS.md) priorities,
  simplicity, security, and static single-binary delivery outweigh those
  differences given the 2–4% total real-disk CPU delta.

## Measurements

Serial before (`main` `08e5f73`, `CGO_ENABLED=0`) vs after
(`exp/cgo-native-sqlite-zstd`, `CGO_ENABLED=1`, `mattn/go-sqlite3 v1.14.55` +
system `libzstd 1.6.0`), on Linux 7.2.15 amd64, AMD Ryzen AI 9 HX 370 (8 vCPU),
Go 1.27.5.

### Real disk (`btrfs` `/dev/sda2`, zero viewers)

`scripts/bench-5a/run-profile.sh`, `REPS=1`, `DURATION=45`, `WARMUP=10`,
`STRACE=0`. Both builds completed the same runs with zero warnings or errors.

| metric | `active` main | `active` cgo | Δ | `tier-large` main | `tier-large` cgo | Δ |
|---|---:|---:|---:|---:|---:|---:|
| CPU total (ms/s) | 11.1 | 10.9 | −1.8% | 91.8 | 88.4 | −3.7% |
| user CPU (ms/s) | 5.78 | 5.11 | −11.6% | 45.3 | 37.3 | −17.7% |
| sys CPU (ms/s) | 5.33 | 5.78 | +8.4% | 46.4 | 51.1 | +10.1% |
| CPU p95 / 1 s (ms) | 17.2 | 16.6 | −3.5% | 192 | 168 | −12.5% |
| RSS median (MiB) | 23.8 | 23.1 | −2.9% | 71.5 | 59.3 | −17.1% |
| RSS max / VmHWM (MiB) | 24.6 / 24.6 | 23.6 / 23.6 | −4.1% | 74.8 / 74.8 | 62.7 / 62.9 | −16.2% |
| Go heap objects, end (MiB) | 4.69 | 2.05 | −56.3% | 32.8 | 22.6 | −31.1% |
| durable disk growth (KiB/min) | 576 | 553 | −4.0% | 4,339 | 4,130 | −4.8% |
| live log buffers (KiB/min) | 278 | 255 | −8.3% | 2,350 | 2,173 | −7.5% |
| `fire→child` p95 (ms) | 24.6 | 21.8 | −11.4% | 422 | 401 | −5.0% |
| runs started in window | 132 | 132 | 0% | 1,250 | 1,250 | 0% |

### End-to-end daemon benchmarks (tmpfs `/tmp`, `-benchtime=1x`, median of `n=3`)

| benchmark | metric | main | cgo | Δ |
|---|---|---:|---:|---:|
| `BenchmarkDaemonLoaded` | wall / runs/s | 162.2 ms / 789 | 126.0 ms / 1,015 | −22.3% / +28.6% |
| | `run-p95` / `list-p95` / `B/op` | 13.94 ms / 2.89 ms / 126 MB | 10.08 ms / 1.93 ms / 65.9 MB | −28% / −33% / −48% |
| `BenchmarkDaemonLoadedHistory` | wall / runs/s / `B/op` | 148.7 ms / 860 / 128 MB | 139.7 ms / 916 / 66.4 MB | −6.1% / +6.4% / −48% |
| `BenchmarkDaemonArchivedSSE64` | wall / MiB/s / CPU | 132.1 ms / 1,937 / 7,105 ms/s | 127.2 ms / 2,011 / 6,388 ms/s | −3.7% / +3.8% / −10.1% |
| `BenchmarkSweepRetentionArchived` | wall | 926.3 ms | 1,097.6 ms | +18.5% (noisy: 855–1,249 ms) |

### Microbenchmarks (tmpfs `/tmp`, median of `n=5`)

| benchmark | main | cgo | speedup | `B/op` Δ |
|---|---:|---:|---:|---:|
| `store/RunTransitionIndexCost/with_end_index` | 75.8 µs | 108.9 µs* | 0.70× | −31.4% (*64–74 µs w/ `-tags libsqlite3`) |
| `store/RunMetricsHistory` | 595.9 µs | 404.2 µs | 1.47× | +0.3% |
| `store/RunMetricsWindow` | 34.19 ms | 23.39 ms | 1.46× | 0% |
| `store/DeleteRunsPage/batch` | 904.7 µs | 453.8 µs | 1.99× | −16.3% |
| `logdb/PutChunks/chunks_1/blob_128` | 33.8 µs | 21.7 µs | 1.56× | −29.0% |
| `logdb/PutChunks/chunks_16/blob_128` | 116.1 µs | 88.1 µs | 1.32× | −33.0% |
| `logdb/EachChunkCursor/chunks_1000/final_page` | 25.6 µs | 22.2 µs | 1.15× | +8.7% |
| `logstore/FrameEncoding` | 2,018 ns | 1,224 ns | 1.65× | 0 allocs (507 → 837 MB/s, −17.7% disk bytes) |
| `logstore/FrameEncodingRandom` | 1,901 ns | 2,118 ns | 0.90× | 0 allocs (incompressible) |
| `logstore/PipeThroughput/batch` | 1.60 ms | 1.17 ms | 1.37× | −89.9% (3.12M → 4.28M lines/s) |
| `logstore/ArchivedBacklogPage` | 7.73 ms | 3.67 ms | 2.11× | −24.2% |
| `logstore/ArchivedRawDownload` | 10.14 ms | 5.53 ms | 1.83× | −21.0% |
| `logstore/ArchivedRawDownloadIncompressible` | 24.93 ms | 28.23 ms | 0.88× | −7.0% |

### Caveats and validation

- Real-disk runs used `n=1` over 45 s windows (sufficient to rule out a large
  win, too short to establish small single-digit percentages as significant).
- Microbenchmarks and `BenchmarkDaemon*` ran on `/tmp` (tmpfs), isolating CPU
  and allocation costs rather than disk flush latency.
- On the CGo branch, `CGO_ENABLED=1 go vet ./...`, `go test ./...`, and
  `go test -race ./...` passed across all functional packages (zero data races;
  only the 6 host/sandbox-dependent `TrustedPath` tests failed due to root-uid
  and `/usr/sbin → bin` host checks, matching `main`).

## Revisit when

- Workloads shift to sustained high-volume chatty output or heavy concurrent
  dashboard/log-download traffic where user-space SQLite or zstd CPU becomes
  the dominant real-disk bottleneck rather than kernel process/file syscalls.
- A pure-Go SQLite or zstd regression materially increases 5A RSS or CPU.
- Static multi-arch CGo distribution (for example native `ubuntu-24.04-arm` +
  `musl-tools`, or `zig cc`) is already required for another feature.
