![RustFlux — Serverless streaming for logs and events](docs/assets/rustflux.svg)

[![CI](https://github.com/SamuelSupe/RustFlux/actions/workflows/ci.yml/badge.svg)](https://github.com/SamuelSupe/RustFlux/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/SamuelSupe/RustFlux?display_name=tag&color=27685b)](https://github.com/SamuelSupe/RustFlux/releases/latest)

**English** · [简体中文](README.zh-CN.md) · [Operator guide](docs/operations.md) · [Releases](https://github.com/SamuelSupe/RustFlux/releases)

RustFlux accepts batches over HTTP and writes each batch to an S3-compatible write-ahead log. The control plane commits sequences and receipts using PostgreSQL or the built-in native metadata backend. Independent workers deliver the original data and run SQL through Apache DataFusion.

## RustFlux v0.5.1

[v0.5.1](https://github.com/SamuelSupe/RustFlux/releases/tag/v0.5.1) protects native WAL recovery from silent truncation, fixes Raft catch-up for highly compressible entries, and preserves open windows across suspension and restore. PostgreSQL status queries use per-shard queue summaries, and workers read independent window inputs concurrently.

Deployments on v0.5.0 can keep their PostgreSQL database or native v2 metadata directories. **Before exporting an existing suspended stream**, check whether its raw route changed while a window was open. The [upgrade guide](docs/operations.md#upgrading-from-v050-to-v051) explains when to refresh the final manifest.

## How it works

```mermaid
flowchart LR
    Client["HTTP clients"] --> Ingest["Ingest · group commit"]
    Ingest -->|Conditional PUT| WAL["S3 · WAL and checkpoints"]
    Ingest -->|Commit sequence and receipt| Control["Control API"]
    Control <-->|Transactions| PG["PostgreSQL · metadata and cursors"]
    Control <-->|CRC32C WAL & Raft quorum| Native["Native coordination · Raft"]
    Control -.->|Leases| Raw["Raw worker"]
    Control -.->|Leases| SQL["DataFusion worker"]
    WAL -->|Range GET| Raw
    WAL -->|Range GET| SQL
    Raw --> Out["Object storage · HTTP · Inbox"]
    SQL --> Out
    Raw -->|Optional relay| Stream["Another RustFlux stream"]
```

| Capability | What RustFlux supports |
| --- | --- |
| Durable batch intake | NDJSON, Arrow IPC streams, and [Protobuf](proto/ingest.proto), with identity, Zstd, or LZ4 Frame encoding. Each receipt covers an inclusive sequence range. |
| Independent delivery | Raw and compute lanes advance their own cursors. Both can write to S3, HTTP, or the built-in persistent Inbox. Raw delivery can also relay to another stream. |
| Streaming compute | Per-batch SQL and [real-time DQL](docs/reference.md#real-time-dql), processing-time and explicit-watermark tumbling windows, incremental aggregation, named inputs, and bounded joins across shards. |
| Recovery and scaling | Renewable leases, retry or quarantine for SQL failures, rerouting of supported pending deliveries, and worker scale-to-zero with KEDA. |
| Management console | Built-in bilingual (EN / 中文) web UI at `/console` (in `all` mode or via the dedicated `rustflux console` role) for pipeline editing, SQL/DQL validation, monitoring, native cluster coordination, recovery, rerouting, and manifest restore. |

A `202 Accepted` requires the WAL write and a durable metadata commit. Retry uncertain requests with the original `X-Idempotency-Key`. Within the one-hour receipt window, the same request returns the original receipt and changed data returns `409 Conflict`. External HTTP receivers need persistent deduplication for single-visible delivery.

## Quickstart

Run from the repository root. The pinned toolchain is Rust **1.100.1**. You also need a dedicated UTF-8 PostgreSQL database and an existing S3-compatible bucket that supports conditional PUT and Range GET. The sample uses local PostgreSQL and RustFS. Replace the connection and storage credentials with your development values.

```sh
export RUSTFLUX_POSTGRES_URL='postgresql://rustflux@127.0.0.1/rustflux?sslmode=disable'
export RUSTFLUX_PG_ALLOW_STANDALONE=1
export RUSTFLUX_S3_BUCKET=rustflux
export RUSTFLUX_S3_ROOT=dev
export RUSTFLUX_S3_ENDPOINT=http://127.0.0.1:9000
export AWS_REGION=us-east-1
export AWS_ACCESS_KEY_ID='<access-key>'
export AWS_SECRET_ACCESS_KEY='<secret-key>'
export RUSTFLUX_TOKEN="$(openssl rand -hex 24)"
export RUSTFLUX_ADMIN_TOKEN="$(openssl rand -hex 24)"
export RUSTFLUX_INTERNAL_TOKEN="$(openssl rand -hex 24)"

cargo run --release --locked -- all
```

In another terminal with the same ingest and admin tokens, create the pipeline and submit two records.

```sh
curl --fail-with-body -X PUT http://127.0.0.1:8080/v1/pipelines/logs \
  -H "Authorization: Bearer $RUSTFLUX_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @examples/logs.json

printf '{"value":7}\n{"value":11}\n' | curl --fail-with-body \
  -H "Authorization: Bearer $RUSTFLUX_TOKEN" \
  -H 'Content-Type: application/x-ndjson' \
  -H 'X-Partition-Key: service-a' \
  -H 'X-Idempotency-Key: demo-001' \
  --data-binary @- http://127.0.0.1:8080/v1/streams/logs/ingest

curl --fail-with-body \
  -H "Authorization: Bearer $RUSTFLUX_ADMIN_TOKEN" \
  http://127.0.0.1:8080/v1/streams/logs/status
```

On a fresh stream, the receipt covers sequences **1–2**. After the raw and compute cursors both reach **2**, the bucket contains the original records under `dev/sink/raw/logs/` and a result equivalent to `{"events":2,"total":18}` under `dev/sink/aggregates/logs/`. Resending the batch with `demo-001` returns the same receipt during its retention window.

To run with the built-in native Raft coordination backend on the same S3 setup, select `RUSTFLUX_META_BACKEND=native`, set `RUSTFLUX_META_DIR` to a dedicated writable directory, and use a fresh S3 root. Existing `all` deployments with `RUSTFLUX_POSTGRES_URL` still use PostgreSQL by default. See the [native coordination deployment and operations guide](docs/operations.md#native-coordination) for dynamic membership, graceful leader transfer, inter-node mTLS, and migration.

Native v0.3 and v0.4 deployments require a [manifest cutover to fresh v2 metadata directories](docs/operations.md#upgrading-native-v1-metadata-to-v2).

## Management console

To embed the console, build the web assets with Node.js 24 before compiling RustFlux. The Dockerfile builds and embeds the assets automatically. Backend-only builds can omit `console/dist`. Cargo detects when the directory is subsequently created.

```sh
(cd console && npm ci && npm run build)
cargo build --release --locked
```

Start `rustflux all`, open `http://127.0.0.1:8080/console/`, and sign in with `RUSTFLUX_ADMIN_TOKEN`. Use **Streams & Pipelines** to inspect cursors and edit pipelines. **Validate** checks the pipeline and previews SQL before **Save & Deploy** applies the configuration. See the [operator guide](docs/operations.md#management-console) for the dedicated console role and cross-origin access.

## Operations

- [Operator guide](docs/operations.md) covers synchronous PostgreSQL, native metadata, KEDA, recovery, and migration.
- [HTTP and SQL reference](docs/reference.md) covers the API, sink behavior, idempotency, and window semantics.
- [Kubernetes examples](deploy/kustomization.yaml) deploy two stateless control replicas and separate ingest, raw, and compute workloads.
- [简体中文手册](README.zh-CN.md) covers setup, API, SQL, deployment, and recovery.

## Development

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

```sh
(cd console && npm ci && npm run typecheck && npm test && npm run build)
```

The PostgreSQL and object-storage integration tests use an isolated database and bucket prefix per test. See the [integration test setup](docs/operations.md#integration-tests) for environment variables and required privileges.
