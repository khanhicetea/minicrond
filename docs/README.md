# minicrond documentation

minicrond is a small, single-binary cron scheduler and process supervisor
with durable run history, tagged compressed logs, a REST + SSE API, and an
embedded web UI. Linux is the supported platform.

| Doc | Contents |
|---|---|
| [getting-started.md](getting-started.md) | Build, first daemon, first job, web UI login, systemd install |
| [configuration.md](configuration.md) | Bootstrap TOML reference + full job/worker definition reference |
| [cli.md](cli.md) | Every CLI command, flags, and environment variable |
| [http-api.md](http-api.md) | HTTP API surface, auth model, SSE log streaming, OpenAPI |
| [embedding-ui.md](embedding-ui.md) | Vendoring the UI behind a gateway: bundle contract, BASE_PATH rewrites, media types, untrusted API data |
| [operations.md](operations.md) | Runbook: data layout, hybrid log storage, backup/restore, retention, tokens, security, troubleshooting |
| [architecture.md](architecture.md) | Components, run lifecycle, storage design, design decisions |
| [adr/](adr/) | Accepted architecture decision records (ADR-5 to ADR-27). Key ones: [ADR-8](adr/0008-background-first-trade-offs.md) background-first trade-offs, [ADR-9](adr/0009-durable-execution-queue.md) durable execution queue, [ADR-10](adr/0010-log-disk-budget.md) log disk budget, [ADR-16](adr/0016-execution-first.md) execution first, [ADR-20](adr/0020-log-archive-write-path.md) log archive write path, [ADR-21](adr/0021-adaptive-log-capture.md) adaptive log capture, [ADR-26](adr/0026-keep-pure-go-sqlite-and-zstd.md) keep pure-Go SQLite and zstd, [ADR-27](adr/0027-log-io-threads.md) log I/O threads (Rust) |
| [benchmarks/](benchmarks/) | Measured results; start with [workload tiers](benchmarks/2026-10-25-workload-tiers/README.md) (CPU, memory and I/O for tiny, small, normal and large setups) and [memory and commit costs](benchmarks/2026-10-25-memory-and-commits/README.md) |
| [releases/](releases/) | Release notes, starting with [0.6.0](releases/v0.6.0.md) |

Older design drafts and audits were retired; they remain in git history.

The machine-readable contracts are checked in and CI-verified:

- [`schema/minicrond.schema.json`](../schema/minicrond.schema.json) — JSON
  Schema for the bootstrap config (also served by `minicrond schema` and
  embedded in the binary for the UI editor).
- [`cmd/minicrond/openapi.json`](../cmd/minicrond/openapi.json) — OpenAPI
  3.1 contract for the HTTP API (also served at `/openapi.json`).

A hands-on sandbox with real jobs, start/stop scripts, and an end-to-end
smoke test lives in [`examples/local-test`](../examples/local-test/README.md).
