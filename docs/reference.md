# HTTP and SQL reference

[English README](../README.md) · [中文手册](../README.zh-CN.md) · [Operations](operations.md)

Use the ingest bearer token for public writes and the admin bearer token for configuration, status, and recovery. For Internet-facing deployments, terminate TLS at a gateway. Keep internal routes and control credentials on the private network.

## Endpoints

| Method and path | Purpose |
| --- | --- |
| `GET /v1/overview` | Read cluster version, restore/storage flags, metadata backend status (PostgreSQL or Native Raft with per-peer telemetry), worker demand, warm pool capacity, and all stream statuses. |
| `GET /v1/cluster` | Read detailed coordination cluster status including quorum health, per-peer replication lag, lease remaining time, and metadata disk usage. |
| `POST /v1/cluster/transfer-leader` | (Native) Gracefully transfer Raft leadership via `TimeoutNow` to optional `{"target_node_id":2}` or the most up-to-date healthy voter. |
| `POST /v1/cluster/snapshot` | (Native) Request a snapshot and local WAL compaction on the active leader. Returns the completed snapshot's index, term, and size. Concurrent requests can share a snapshot. |
| `POST /v1/cluster/members` | (Native) Apply a single-server Raft membership change (`add_learner`, `promote_voter`, `demote_learner`, `remove_node`, or `update_peer_url`). |
| `GET /v1/streams` | List all configured streams and their current status snapshots. |
| `GET /v1/pipelines/{id}` | Read the active pipeline configuration and revision for a stream. |
| `POST /v1/pipelines/{id}/validate` | Validate a SQL or DQL pipeline configuration (shape, sinks, Arrow schemas, DataFusion plan) without mutating state; returns `compiled_sql` when compute is enabled. |
| `PUT /v1/pipelines/{id}` | Create or update a pipeline and its same-named stream. Set `shards` to 1–1024 when creating the pipeline. Pending inputs retain their original compute and delivery settings. |
| `POST /v1/streams/{id}/ingest` | Submit a batch. Supply `X-Partition-Key` for stable routing and `X-Idempotency-Key` for retries. |
| `GET /v1/streams/{id}/status` | Read the high watermark, independent raw and compute cursors, lag, job and window state, failures, and latest checkpoint. |
| `POST /v1/pipelines/{id}/rescale` | Submit a new `parallelism`. Read `compute_parallelism` to see the effective compute parallelism after in-flight leases finish. |
| `POST /v1/streams/{id}/watermark` | Advance the stream's explicit event-time frontier with `{"event_time_ms":1000}`. |
| `POST /v1/streams/{id}/compute-failures/{shard}/{failure_id}` | Retry a failed batch or window with a compatible configuration, or quarantine it. |
| `GET /v1/streams/{id}/quarantine` | List all quarantined compute inputs for a stream. |
| `GET /v1/streams/{id}/quarantine/{failure_id}` | Inspect the preserved input references and failure metadata. |
| `DELETE /v1/streams/{id}/quarantine/{failure_id}` | Delete a quarantined input and release GC pinning on its unreferenced objects. |
| `POST /v1/streams/{id}/delivery-failures/{lane}/{shard}/{failure_id}/reroute` | Redirect supported pending deliveries. |
| `POST /v1/streams/{id}/restore` | In restore mode, import a final suspension manifest using its `epoch` and `sha256` byte array. |

`GET /v1/overview` returns an `ETag` that clients can send in `If-None-Match` to receive `304` for an unchanged response. Ordinary reads on the same API replica share a refresh and reuse a successful snapshot for up to 200 ms. A successful pipeline edit on that replica invalidates the snapshot, including any refresh already in flight. Send `Cache-Control: no-cache` to start a fresh HTTP snapshot before comparing the tag. The cluster clock is part of the response, so a refresh can change the tag even if the pipeline configuration is unchanged. Management APIs require the admin token, including when called from a separately hosted console.

If a native cluster operation returns `503` or loses its response, check the leader, membership, or snapshot index with `GET /v1/cluster` before retrying. See [native coordination operations](operations.md#native-coordination) for the membership and recovery procedures.

## Intake and delivery guarantees

- Intake supports `application/x-ndjson`, Arrow IPC Stream, and [Protobuf Batch](../proto/ingest.proto). Both encoded and decoded requests are capped at 16 MiB, with at most 100,000 records per batch. Apply Arrow compression to the HTTP body with `Content-Encoding`.
- Each ingest replica budgets 64 MiB for decoded request bodies retained during validation, queuing, upload, commit and configuration retries. Each body is charged once, rounded up to a KiB, until its last reference is released. Budget pressure returns `429`. HTTP receive buffers, decompression scratch space and encoded WAL objects use additional memory.
- `202` means RustFlux has written the WAL object and committed the batch, its sequence range, and its receipt. Sequence numbers start at 1, and `seq_end` includes the last record. Consumption follows commit order within each shard.
- Each stream retains up to 262,144 idempotency keys for one hour. Replays keep the original expiry. A changed request under a retained key returns `409`. At capacity, new keys return `429` until entries expire. Admission and backlog limits also return `429` with `Retry-After: 1`. `413` indicates an oversized request. Reuse the original key when retrying a connection failure or `503`.
- Configuration updates apply to incoming batches. `X-Schema-Version` is a forwarded label. The pipeline revision at commit determines the compute schema. If a cached configuration rejects a keyless batch, ingress checks the current revision before returning the validation error.

| Sink | Configuration | Semantics |
| --- | --- | --- |
| S3-compatible object storage | `{"type":"object","prefix":"results"}` | Conditional PUT at a stable key reuses the same output object on retry. |
| External HTTP | `{"type":"http","url":"https://receiver.example/ingest"}` | Retries use a stable `Idempotency-Key`. Computed results reuse bytes from a durable S3 outbox. Return 2xx after persisting and deduplicating the delivery. |
| Built-in Inbox | `{"type":"inbox","name":"results"}` | Writes to `inbox/results/<sha256(Idempotency-Key)>`. An identical replay returns 204, a conflicting payload returns 409. Visibility is defined by the object stored in the Inbox. Configure `RUSTFLUX_INGEST_URL` for split deployments. |
| Stream relay | `{"type":"stream","stream":"join","input":"labels"}` | Raw lane only. Configure the target and its named input first. The source advances after the target's durable 202 and must supply `X-Partition-Key`. |

## Real-time DQL

Set `compute.dql` in `PUT /v1/pipelines/{id}` as an alternative to `compute.sql`. Use `L::<stream>` for the pipeline's own log stream. Backtick-quote identifiers with punctuation. The current subset supports field projection, `*` on its own, aliases, comparisons to strings, numbers, booleans and `nil`, `AND`, `OR`, `NOT`, parentheses, and comma-separated AND filters. Use `BY` with field names and `count(*)`, `count(field)`, `sum`, `avg`, `min`, or `max`. RustFlux includes each grouping field in the result, adding it to the projection if omitted. A query can contain up to 16 KiB and 512 tokens excluding whitespace. Filter expressions allow up to 64 levels of parentheses and unary `NOT`.

RustFlux validates the query against the declared Arrow schema at configuration time. Numeric fields require numeric literals and text fields require quoted strings when comparing to a value. Integer and decimal comparisons keep decimal literals exact up to the supported precision of 76 digits. Floating-point comparisons use binary64. A comparison that exceeds the supported precision or range returns HTTP 400. The response contains the active revision and generated `compute.sql`. Keep the DQL text in your configuration file. Existing batches and windows retain the SQL resolved when they were accepted.

Use `window_ms` and `event_time` to schedule a window. Without `window_ms`, RustFlux executes the DQL once per batch. Unsupported syntax such as historical time clauses, `SHIFT`, or `p99` returns HTTP 400. The DQL configuration accepts a single input and rejects named inputs, SQL stages, and incremental aggregation. SQL remains available for those features.

From the repository root, with the server and tokens from the [quickstart](../README.md#quickstart), create a one-minute event-time aggregation using [the DQL pipeline](../examples/logs-dql.json).

```sh
curl --fail-with-body -X PUT http://127.0.0.1:8080/v1/pipelines/dql_logs \
  -H "Authorization: Bearer $RUSTFLUX_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' --data-binary @examples/logs-dql.json

printf '{"service":"api","status":503,"latency_ms":20}\n{"service":"api","status":500,"latency_ms":40}\n{"service":"api","status":200,"latency_ms":70}\n' |
  curl --fail-with-body http://127.0.0.1:8080/v1/streams/dql_logs/ingest \
    -H "Authorization: Bearer $RUSTFLUX_TOKEN" -H 'Content-Type: application/x-ndjson' \
    -H 'X-Event-Time-Ms: 65000' -H 'X-Idempotency-Key: dql-demo-001' --data-binary @-

curl --fail-with-body http://127.0.0.1:8080/v1/streams/dql_logs/watermark \
  -H "Authorization: Bearer $RUSTFLUX_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"event_time_ms":120000}'
```

The raw sink stores all three records. Once the window closes, the compute sink writes a row equivalent to `{"errors":2,"avg_ms":30.0,"service":"api"}` under `sink/aggregates/dql_logs/` in the configured object namespace.

## SQL and windows

Set `compute.schema` to an Arrow Schema serialized as JSON. The [example pipeline](../examples/logs.json) runs SQL per batch. With `window_ms` set to 100 ms–24 h, SQL runs when a tumbling window is ready. An acknowledged compute cursor can coexist with open windows because RustFlux checkpoints their inputs before advancing the cursor.

- `event_time: true` uses `X-Event-Time-Ms` for each batch. The upstream producer advances the watermark after accounting for all inputs and shards. Windows close when the watermark reaches the window end and staged input is complete. New writes behind the watermark receive `409`. A valid replay of an accepted batch still returns its receipt.
- `inputs` registers up to eight named inputs. Send `X-Input-Source` to choose one. Co-locate related inputs by partition key for shard-local joins. `global_window: true` gathers inputs from all shards at close under a single lease. A global window shares a limit of 32 MiB of input, 100,000 records, and 512 batches. Event-time targets receive direct ingestion.
- `stages` registers up to 16 ordered read-only SQL views. For a shard-local single-input window, `incremental.partial_sql` and `incremental.merge_sql` maintain Arrow state. Keep their output columns and types aligned. The final SQL then reads the merged state as `input`.
- `window_budget` limits open windows and retained input bytes across the whole stream. The defaults are 1,024 windows and 256 MiB. A window retains its budget through input checkpointing until output acknowledgement or quarantine. `max_state_bytes` independently limits each incremental state generation, including intermediate generations when a lease groups several input batches. Check `window_usage`, `compute_blocked`, and `open_windows` in the status API.
- Window state and manifests are persisted in the object store. The metadata backend binds references to published state and maintains the latest acknowledged cursors. For a window task, workers coalesce contiguous frames and read up to eight independent ranges concurrently, preserving input order. A final suspension manifest records the compute revision separately when it differs from the pipeline revision. See [backup and recovery](operations.md#backups-and-recovery) when upgrading an existing stream.

## Repair or reroute a delivery

For a SQL failure, read `compute_failures` from status. Update the pipeline, then submit `{"action":"retry","revision":2}` with the resulting revision for the failure ID. Schema, window mode, and sink must remain compatible. Incremental retries must preserve state shape and aggregation semantics. Submit `{"action":"isolate"}` to preserve the bad input and unblock its compute shard. Quarantine is inspectable through the API and retains referenced data beyond routine garbage collection.

To replace a failed sink, update the pipeline for incoming batches first and then use the reroute endpoint with the lane, shard, and failure ID from `delivery_failures`.

```json
{
  "scope": {"type": "batches", "seq_start": 101, "seq_end": 150},
  "sink": {"type": "http", "url": "https://receiver.example/ingest"},
  "accept_duplicate_risk": true
}
```

For a window use `{"type":"window","key":"<window-key>"}`. Active leases cause `409` until they finish or expire. Computed deliveries can be rerouted when the original sink uses the outbox. The same delivery may already be visible at the old receiver. Cross-destination deduplication requires shared state across receivers.
