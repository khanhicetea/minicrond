This is the Rust port of `minicrond` (`Cargo.toml` + `src/*.rs`).
- Build & test: `cargo test` and `taskset -c 0 cargo test --lib daemon` (keep zero compiler warnings).
- Release binary: `cargo build --release` (keep `panic = "unwind"` in `Cargo.toml` so `fault::call` panic boundaries work per ADR-16).
- Preserve bit-identical Go API/CLI/SQLite/zstd contracts (`GoJsonFormatter` HTML escaping for `spec_hash`, `CommandExt::process_group(0)` instead of `pre_exec` when `run_as` is unset, `mpsc::channel(1)` SSE backpressure).
- See `README.md` for architecture mapping, 3-way Go/Rust/Blood benchmarks, learnings, and the Go sync playbook.
