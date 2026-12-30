# minicrond

A small, trustworthy local job scheduler and process supervisor in a single static Linux binary: durable cron jobs, supervised workers, crash-safe compressed logs, a REST + SSE API, an embedded web UI, and a built-in PID 1 init.

```sh
cargo build --locked --release
./target/release/minicrond init
./target/release/minicrond daemon
```

Or run in a container with built-in PID 1 signal forwarding and zombie reaping:

```sh
docker compose -f examples/docker/compose.yaml up -d --build
```

See [release notes](docs/releases/) and [getting started](docs/getting-started.md) for prebuilt static Linux binaries (`amd64` / `arm64`, musl, zero runtime dependencies).

## Why minicrond

- **Single static binary, zero runtime dependencies.** Scheduler, supervisor, SQLite storage, zstd log archive, HTTP/SSE API, and web UI ship in ~15 MiB.
- **Execution first.** Schedules and workers keep running even when the metadata database or log storage fails (full disk, read-only mount, lock contention, or storage stall) — history writes defer in a bounded buffer and log I/O runs on isolated threads ([ADR-16](docs/adr/0016-execution-first.md), [ADR-27](docs/adr/0027-log-io-threads.md)).
- **Built for unattended servers.** Designed for 99.9999% zero-viewer background operation: ~0 ms/s idle CPU, ~13–18 MiB RSS on the 1-CPU / 512 MiB target profile, and zero idle alert or polling threads ([3-way benchmark](docs/benchmarks/2026-12-30-rust-go-blood/README.md)).
- **Crash-safe, adaptive logs.** Live runs write flat, group-fsynced files, promoting from plain blocks to zstd past 16 KiB; finished runs archive into a separate SQLite log database (`minicrond-logs.db`) and `log-archive/`. Orphaned buffers are salvaged on boot.
- **Clear definition ownership.** Editable jobs and workers live in SQLite and are managed via the UI, API, or explicit hash-checked TOML `import`/`export`. Bootstrap `[[init]]`, `[[job]]`, and `[[worker]]` entries in `minicrond.toml` remain file-owned and read-only in the UI.
- **Practical security defaults.** Loopback-only TCP by default with a one-time Bearer token, token-free mode-0600 Unix socket for the local CLI (`SO_PEERCRED`), optional Unix-only mode (`server.tcp_enabled = false`), and `env:`/`file:` secret references — never inline secrets.

## Features

| Area | Highlights |
|---|---|
| **Scheduling** | 5-field cron + descriptors, `@every 1s…`, per-job IANA timezones, DST-safe wall-clock firing, `catch_up = none\|latest`, `on_overlap = skip\|parallel`, `retries` + `retry_delay`, global concurrency gate + bounded durable queue |
| **Execution** | `command` (shell) or `argv` (direct exec), clean/inherit env, `env`/`secret_env`/`env_file`, `working_dir`, `run_as` (root daemon), `timeout` + `grace` + `stop_signal`, process-group control, `success_codes`, built-in PID 1 init |
| **Workers** | `autostart`, `restart = always\|on-failure\|never`, `restart_delay`, `max_restart_attempts` with durable exhaustion, `healthy_after`; start/stop/restart via CLI, API, or UI |
| **Logs** | stdout/stderr tagged binary frames, per-run `log_max` (`drop_old`/`drop_new`), disk-budget reclamation before retention age, live SSE streaming, ANSI-aware web viewer, raw download |
| **Storage** | `minicrond.db` (definitions, runs, queue, alerts, audit) + `minicrond-logs.db` (archive) in WAL mode; per-definition `keep_runs`/`keep_for` and global retention/compaction |
| **API & Web UI** | REST `/api/v1/*` + SSE log stream, OpenAPI 3.1 at `/openapi.json`, `/healthz` + `/readyz`; embedded React UI with schema-validated editor, run history, live logs, metrics (15m–30d), and diagnostics |
| **Alerts** | DB-backed Telegram channels configured in the UI/API; jobs/workers opt in with `alerts`; per-channel `notify_on` filters (`failed`, `timeout`, `skipped`, `missed`, `succeeded`, `worker_exhausted`), async delivery with retries |
| **CLI** | `init`, `validate`, `daemon`, `list`, `run --wait`, `start`/`stop`/`restart`, `runs`, `logs -f`, `delete`, `status`, `reload`, `import`, `export`, `crontab` (interactive migration), `token --rotate`, `schema`, `healthcheck`, `service install/uninstall` (systemd) |

## Quick start

### 1. Start the daemon

```sh
make build                   # builds ./bin/minicrond (release)
./bin/minicrond init         # creates ./minicrond.toml (mode 0600)
./bin/minicrond validate     # verify bootstrap settings
./bin/minicrond daemon       # foreground; defaults to ~/.local/share/minicrond
```

Override paths with `MINICROND_CONFIG` and `MINICROND_DATA`. To serve the UI and API under a URL prefix (including health and OpenAPI routes), set `MINICROND_BASE_PATH=/tools/minicrond`.

On first boot, read and remove the one-time web/API token:

```sh
cat ~/.local/share/minicrond/initial-token
rm ~/.local/share/minicrond/initial-token
```

Open <http://127.0.0.1:7423> and sign in with the token. The local CLI talks over the private Unix socket and needs no token. Lost the token? Rotate it locally with `./bin/minicrond token --rotate`.

- **Unix-only mode:** set `server.tcp_enabled = false` in `minicrond.toml` and restart. No TCP port or initial bearer token is created; see [proxy and Unix-only operations](docs/operations.md#unix-only-and-proxied-operation).
- **Systemd service:** install the binary to a permanent path and run `sudo minicrond service install` (config `/etc/minicrond/config.toml`, data `/var/lib/minicrond`) or `sudo minicrond service install --user alice --port 7424`. See [systemd installation](docs/operations.md#systemd-installation).

### 2. Define jobs and workers

Create definitions in the web UI, via the API, or by importing a TOML bundle (`bundle.toml`):

```toml
[[job]]
name = "backup"
argv = ["/usr/local/sbin/backup.sh"]
schedule = "0 2 * * *"
timezone = "Europe/Berlin"
catch_up = "latest"       # run the most recent missed fire after downtime
on_overlap = "skip"       # prevent overlapping backups

[[worker]]
name = "bridge"
argv = ["/usr/local/bin/bridge", "--config", "/etc/bridge.conf"]
restart = "on-failure"
```

```sh
./bin/minicrond import bundle.toml    # preview, validate, and apply
./bin/minicrond list                  # definitions and next fire times (JSON)
./bin/minicrond export --format toml  # snapshot portable definitions
```

> **Note on units:** numeric time and size settings use fixed units (not quoted duration strings): `timeout`, `grace`, `retry_delay`, `restart_delay`, `healthy_after`, and alert `batch_window` are **seconds**; `logs.worker_flush_interval` is **minutes**; `keep_for`, `storage.keep_for_default`, and `logs.db_keep_for` are **days**; `log_max` is **MiB**; `logs.max_line` is **KiB**. String exceptions are schedules (`"@every 1m"`) and `logs.db_prune_at = "03:30"`.

For container startup, place `[[init]]` tasks and `[[worker]]` services directly in `minicrond.toml` — init tasks run in order before the daemon serves requests.

To receive failure alerts, configure a Telegram channel in **Settings → Alert channels** (stored in SQLite, loaded live without restart, tokens never returned by the API) and reference it with `alerts = ["ops"]` on your jobs or workers.

### 3. Operate and inspect

```sh
./bin/minicrond status                 # uptime, schema, diagnostics
./bin/minicrond run backup --wait      # manual trigger; prints run JSON
./bin/minicrond logs RUN_ID            # tagged stdout/stderr
./bin/minicrond logs RUN_ID -f         # follow a live run or worker
```

### 4. Migrate an existing crontab

`minicrond crontab` previews entries, waits for confirmation, imports them into the targeted daemon, and only then comments out the migrated lines:

```sh
minicrond crontab                                                            # current user -> user daemon
sudo env MINICROND_DATA=/var/lib/minicrond minicrond crontab --user alice    # alice -> root service (run_as=alice)
```

See the [CLI reference](docs/cli.md#crontab--migrate-your-user-crontab) for unsupported syntax and recovery steps.

## Operations notes

- Keep the data directory private (mode `0700`) and never write to the SQLite databases directly.
- Back up and restore the **entire** data directory together with the daemon stopped (`minicrond.db`, `minicrond-logs.db`, WAL files, `log-archive/`, `logs/`).
- TCP is plaintext HTTP bound to loopback by default; non-loopback binds require `allow_insecure_remote = true` and should sit behind TLS.
- minicrond is a trusted-workload supervisor, not a sandbox: it signals process groups, but deliberately daemonized descendants can escape.

## Repository layout

| Path | Description |
|---|---|
| `src/`, `Cargo.toml`, `build.rs` | Primary Rust implementation of `minicrond` |
| `web/` | Embedded React/TypeScript web UI (`web/dist/` is checked in and embedded via `include_bytes!`) |
| `schema/` | Machine-readable contracts (`minicrond.schema.json`, `openapi.json`) |
| `docs/` | User/operator documentation, [ADRs](docs/adr/), release notes, and benchmarks |
| `examples/` | Docker setup (`examples/docker/`) and self-contained local sandbox (`examples/local-test/`) |
| `scripts/` | Real-disk 5A benchmarks (`bench-5a/`), storage-fault suite (`storage-faults/`), and timezone generator |
| `ports/` | Alternative implementations: [`ports/go/`](ports/go/README.md) (original Go reference) and [`ports/blood/`](ports/blood/README.md) (experimental Blood port) |

## Development

```sh
cargo test --locked                           # unit + integration tests
taskset -c 0 cargo test --locked --lib daemon # single-CPU daemon tests
make build                                    # release binary -> bin/minicrond
make check                                    # Rust tests + web typecheck/tests + contract diff
make contracts                                # validate JSON Schema & OpenAPI contracts
```

Static Linux musl release build (used by CI):

```sh
rustup target add x86_64-unknown-linux-musl
CC_x86_64_unknown_linux_musl=musl-gcc \
  cargo build --locked --release --target x86_64-unknown-linux-musl
```

To rebuild the embedded web UI:

```sh
make build-web    # emits web/dist/*
make build        # embeds updated assets into bin/minicrond
```

A self-contained sandbox with real jobs, `start.sh`, and `smoke.sh` lives in [`examples/local-test`](examples/local-test/README.md).

## Documentation

- [Getting started](docs/getting-started.md) — install or build to first scheduled job
- [Configuration reference](docs/configuration.md) — every daemon and definition option
- [CLI reference](docs/cli.md) — commands, flags, environment variables
- [HTTP API](docs/http-api.md) — endpoints, authentication, SSE streaming
- [Operations runbook](docs/operations.md) — storage, backup/restore, tokens, security, systemd, containers, troubleshooting
- [Architecture](docs/architecture.md) — components, run lifecycle, storage design
- [ADRs](docs/adr/) — accepted design decisions and trade-offs

Licensed under Apache-2.0.
