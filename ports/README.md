# minicrond Ports

The primary production implementation of `minicrond` is the Rust codebase at the repository root (`Cargo.toml`, `src/`).

This directory preserves the other full implementations of `minicrond` that share the same HTTP/SSE API, CLI, SQLite schema, `spec_hash`, and binary zstd log contracts:

| Directory | Language | Role |
|---|---|---|
| [`go/`](go/README.md) | Go (`CGO_ENABLED=0`) | Original reference implementation (baseline `v0.10.4` / `701a203`), plus `tygo` and `openapi-gen` contract generators |
| [`blood/`](blood/README.md) | Blood (`0.0.26`) | Experimental behavioral port evaluating Blood's ergonomics and runtime footprint |

For the 3-way real-disk benchmark comparison (Rust vs Go vs Blood) and the graduation criteria that promoted Rust to the main codebase, see [`docs/benchmarks/2026-12-30-rust-go-blood/README.md`](../docs/benchmarks/2026-12-30-rust-go-blood/README.md).
