# minicrond — Go Reference Implementation

This directory contains the original Go implementation of `minicrond` (pure-Go `CGO_ENABLED=0` using `modernc.org/sqlite` and `klauspost/compress/zstd`, baseline `v0.10.4`).

The primary implementation of `minicrond` is now the Rust codebase at the repository root. This directory is kept as a reference implementation and for its `tygo` TypeScript model generator and `openapi-gen` contract generator.

## Build & test

```sh
cd ports/go
go test ./...
go vet ./...
CGO_ENABLED=1 go test -race ./...
CGO_ENABLED=0 go build -trimpath -o bin/minicrond ./cmd/minicrond
```

## Regenerating TypeScript models / OpenAPI

```sh
cd ports/go
go tool tygo generate --config tygo.yaml
go run ./cmd/openapi-gen > cmd/minicrond/openapi.json
cp cmd/minicrond/openapi.json ../../schema/openapi.json
```
