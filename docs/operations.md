# Operator guide

[English README](../README.md) · [中文手册](../README.zh-CN.md) · [HTTP and SQL reference](reference.md)

## Production topology

Run `control`, `ingest`, `raw`, and `compute` separately for a multi-process deployment. For local development, `all` runs all four together. With the PostgreSQL backend, each installation uses a dedicated UTF-8 database and S3 namespace. Data-plane apps use `RUSTFLUX_CONTROL_URLS` to reach one or more control endpoints. Only control apps need the PostgreSQL credentials.

| Component | Deployment requirements |
| --- | --- |
| PostgreSQL | Point `RUSTFLUX_POSTGRES_URL` at a writable primary with `fsync=on` and synchronous replicas. Use `sslmode=require` with trusted CA certificates. Provision database and schema ownership for the catalog, indexes, and sequences. Size the server for each control replica’s connection pool. `RUSTFLUX_PG_MAX_CONNS` defaults to 32 connections per replica and accepts integers from 4 to 128. |
| Connection routing | Connect directly or through a session-preserving proxy. A PostgreSQL session lock elects the replica that runs timers, manifest publication, and garbage collection. |
| Object storage | Use a bucket with strong read/write consistency, conditional PUT, and Range GET. Lifecycle rules must retain referenced WAL, checkpoints, outbox, and quarantine objects. Give all roles the required access to the dedicated prefix. |
| Network and secrets | Terminate public TLS at the gateway. Keep the admin and internal routes private. Use distinct ingest, admin, and internal tokens. Provide a dedicated metrics token if scraping is delegated. |
| Availability | Configure PostgreSQL replication, primary fencing, promotion, and backups outside RustFlux. Promote a server that contains every acknowledged transaction. A blocked synchronous commit can delay intake. Use `RUSTFLUX_PG_ALLOW_STANDALONE=1` only for single-node development. |

Use [the Kubernetes manifests](../deploy/kustomization.yaml) as a starting point. Replace the example image with a build from the [Dockerfile](../Dockerfile), and create namespace Secrets before running `kubectl apply -k deploy`.

| Secret | Keys |
| --- | --- |
| `rustflux-storage` | `RUSTFLUX_S3_BUCKET`, `RUSTFLUX_S3_ROOT`, and the S3 endpoint, region, and credentials for your deployment |
| `rustflux-internal` | `RUSTFLUX_INTERNAL_TOKEN` |
| `rustflux-api` | `RUSTFLUX_TOKEN`, `RUSTFLUX_ADMIN_TOKEN` |
| `rustflux-postgres` | `url` |
| `rustflux-metrics` | `token` |

## Management console

- `all` serves `/console/` by default. Set `RUSTFLUX_CONSOLE=0` to disable the UI on `all`, or set `RUSTFLUX_CONSOLE=1` to enable it on `ingest`. Build the embedded assets with Node.js 24 before compiling RustFlux. For an external asset build, point `RUSTFLUX_CONSOLE_DIR` to its `dist` directory.
- On a split installation, upgrade `control` replicas before starting `rustflux console`. Set `RUSTFLUX_CONTROL_URLS`, `RUSTFLUX_INTERNAL_TOKEN`, and `RUSTFLUX_ADMIN_TOKEN`. The dedicated listener serves the UI and management API on a private network. The [Kubernetes console example](../deploy/console.yaml) can be applied after the control and data plane manifests in the same namespace.
- Use the admin token to sign in. The UI stores it in the current tab's session storage. For a separate management API origin, enter its scheme, host, and port at sign-in. On that API listener, set `RUSTFLUX_CONSOLE_CORS_ORIGIN` to a comma-separated list of exact browser origins, such as `https://console.example.com`. Serve both origins over TLS for remote access.
- To restore through the console, configure S3 access to the manifest's namespace and set `RUSTFLUX_RESTORE_MODE=1` on the console and destination control processes. After verifying the restore, restart in normal mode before reopening ingress.

## Scaling and observability

The `/healthz` endpoint reports process health. On PostgreSQL control replicas, `/readyz` checks the database connection and durability configuration. Native replicas report ready when they have an active leader or have heard from a leader recently. Scrape `/_metrics` with `RUSTFLUX_METRICS_TOKEN` or the internal token when the dedicated token is absent. `rustflux_maintenance_leader` identifies the control replica running maintenance.

Apply the [KEDA examples](../deploy/keda.yaml) to scale raw and compute pools independently. Set the Prometheus address and scrape label used by the scaler query. Each pool follows `rustflux_worker_demand` for its lane and can reach zero. A `warm` deployment optionally retains ready DataFusion slots. When using the [Warm Pool example](../deploy/warm.yaml), its replicas share capacity across streams.

Set `idle_suspend_ms` to let an inactive job suspend after draining both lanes and publishing a final manifest. New writes, ready processing-time timers, and newly eligible event-time windows can wake a job. The status API reports both cursors, pending batches, window usage, recent wake events, and target slots. Use the [Prometheus window rules](../deploy/window-alerts.yaml) to track window quotas and watermark stalls.

Batch admission and routine garbage collection use indexed receipt counts, deadlines, and references. Garbage collection checks protected references in one lookup per page. The first upgrade from an older PG catalog backfills those fields and the pending-batch indexes under the exclusive catalog lock. Plan for write stalls and extra database and replica WAL space during that migration.

Ingest coalesces closely spaced requests into a shared WAL upload and commit for each stream. Isolated requests keep a 20 ms idle cutoff. Successive arrivals within 70 ms use a 70 ms cutoff and the same 200 ms collection deadline. Each request keeps its own batch identity and receives a durable acknowledgement after the group commits. `RUSTFLUX_INGEST_UPLOADS` limits concurrent WAL upload groups per ingest replica. It defaults to 16 and accepts integers from 1 to 64.

Watermark updates use the stream's transaction lock. When staged event-time windows are waiting for a watermark and the compute lane is idle, claims return from a catalog hint before taking the database-wide transaction lock. Workers renew their leases through the acknowledgement request. When an internal relay finishes, the same transaction advances the source cursor and starts the expiry countdown for the matching destination receipt.

Worker claims lock the streams with pending work or a replayable lease in the requested lane. Acknowledgements lock the affected stream and any WAL or outbox objects they update. These transactions share the catalog gate with admission. A changed claim candidate set, an object-lock conflict, or a cross-stream relay acknowledgement uses the exclusive gate. PostgreSQL indexes pending batches by stream, shard, lane, and sequence. Raw claims inspect queue heads to choose a shard and read the lease only for that shard. Acknowledgements read the lease and its successor in the affected shard. Checkpoint polling uses persisted due times to keep idle polls outside the exclusive gate. Each due checkpoint includes every pending compute input. Lease renewal checks the deadline under the stream lock and records the database time floor even when it rejects a stale lease.

Pipeline updates validate configured and pending routes together. Rescale, delivery reroute, and compute retry read the affected stream's operational state. These paths leave receipt retention to the indexed admission and collection paths. A hot stream with deep backlog can extend the lock hold, and taking a final suspension checkpoint reads that stream's live receipts.

## Backups and recovery

Back up PostgreSQL and the corresponding object data. Control process restarts read the latest committed PostgreSQL metadata and continue from its leases, WAL references, and cursors. Regular computation manifests describe a consistent checkpoint. To recover a whole stream into a fresh database, use a **final suspension manifest** with both lanes drained.

1. Freeze ingress and configuration changes, and allow outstanding deliveries and internal relays to finish. Enable `idle_suspend_ms` for the streams being exported. Verify each stream is `suspended`, its raw and compute cursors match its high watermark, and its published checkpoint epoch matches the suspended epoch. Save the checkpoint SHA-256 and all objects it references.
2. Stop the original installation before reusing its S3 namespace, or copy the recovery artifacts into an isolated prefix. Start the destination with a fresh PostgreSQL database or native metadata directory and `RUSTFLUX_RESTORE_MODE=1`. This disables orphan sweeping during restoration.
3. Restore relay targets before their sources. On `POST /v1/streams/{id}/restore`, send the manifest `epoch` and `sha256` as a 32-element array of integers. Repeat the same request to resume an interrupted upload or recheck a completed restore.
4. Confirm the high watermark, both cursors, window and watermark state, and retained idempotency receipts. Restart in normal mode and then reopen ingress.

## Native metadata preview

Native metadata uses a local WAL and snapshots. In a replicated cluster, a majority must persist an entry before the leader acknowledges it. Data WAL, checkpoints, and outputs still use S3-compatible storage. Give each control replica an independent persistent volume and retain a majority of the metadata volumes for recovery.

- `rustflux all` uses native metadata when no PostgreSQL URL or explicit backend is configured. Set `RUSTFLUX_META_BACKEND` to `native` or `postgres` to choose explicitly. Native `all` stores metadata in `RUSTFLUX_META_DIR`, defaulting to `.rustflux/meta`. Keep the bind port stable when reopening this directory. For disposable local development, unset PostgreSQL settings and use `RUSTFLUX_STORAGE=memory`. Both object data and the temporary metadata directory start fresh on each process launch.
- Replicated `control` requires the same `RUSTFLUX_META_PEERS` value on each replica, such as `1=http://control-0:8080,2=http://control-1:8080,3=http://control-2:8080`. Set a unique `RUSTFLUX_META_NODE_ID` and persistent `RUSTFLUX_META_DIR` per replica. The roster and advertised URLs are part of the on-disk cluster identity. For standalone `control`, set `RUSTFLUX_META_SINGLE_NODE=1` and omit the peer roster. When both PostgreSQL and native settings are present, set `RUSTFLUX_META_BACKEND` explicitly.
- List the control peer URLs in `RUSTFLUX_CONTROL_URLS` for ingest and workers. Followers proxy a control request once to the leader. The client follows a leader hint only when the URL is already configured. Native metadata replication uses the private internal API and token.
- For Kubernetes, use [the three-replica StatefulSet](../deploy/native-control.yaml) together with [the data plane](../deploy/core.yaml) in one namespace. Provision the same Secrets as for the PostgreSQL manifests, with the exception of `rustflux-postgres`. Replace the example image, then run `kubectl apply -f deploy/native-control.yaml -f deploy/core.yaml`.
- For a backend migration or a different roster, export and restore a **final suspension manifest** for each stream as described above. Keep the original metadata and object backups together. Start accepting writes on the new backend after checking the restored streams, cursors, and retained receipts.

### Migrating from OpenRaft

The last OpenRaft version is preserved under `archive/openraft-final`. Follow the final suspension manifest procedure above. Keep the old local databases, snapshots, and object namespace backup together for old-version recovery. When migrating the old Kubernetes example, disable autoscaling and scale the old StatefulSet and data plane to zero, retain its PVCs, and replace the old headless Service with the PG deployment's Service. The old backups represent the pre-cutover point. Once PG accepts new input, those commits must be accounted for before attempting a rollback.

## Integration tests

Tests use isolated UTF-8 databases, randomized S3 prefixes, and local child processes. Both metadata backends are exercised with separate control, ingest, and worker processes. Use a dedicated test bucket and a PostgreSQL role with `CREATEDB`. Ensure `psql` is on `PATH`. A local standalone PostgreSQL server needs `RUSTFLUX_PG_ALLOW_STANDALONE=1`. For a durability check, use PostgreSQL with a synchronous standby and leave the standalone flag unset.

```sh
RUSTFLUX_TEST_PG_URL='postgresql://test@127.0.0.1/postgres?sslmode=disable' \
RUSTFLUX_PG_ALLOW_STANDALONE=1 \
RUSTFLUX_TEST_S3_ENDPOINT=http://127.0.0.1:9000 \
RUSTFLUX_TEST_S3_BUCKET=rustflux-test \
RUSTFLUX_TEST_S3_ACCESS_KEY='<access-key>' \
RUSTFLUX_TEST_S3_SECRET_KEY='<secret-key>' \
cargo test --release --locked --test cluster -- --ignored --test-threads=1
```

Run the cluster scenarios serially on a shared development VM to reduce port collisions and contention between timed recovery scenarios. Set `RUSTFLUX_TEST_BINARY` to an absolute path to pin the executable under test. GitHub Actions runs formatting, Clippy, the storage-free Rust tests, and the console typecheck, tests, and production build.
