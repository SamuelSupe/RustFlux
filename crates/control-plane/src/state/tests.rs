use super::*;

#[test]
fn pending_suspension_manifest_cannot_suspend_a_newly_woken_job() {
    let mut catalog = Catalog::default();
    let stream = "events".to_owned();
    catalog
        .configure(
            stream.clone(),
            Pipeline {
                shards: 1,
                parallelism: 1,
                autoscale: false,
                idle_suspend_ms: Some(1),
                max_backlog_bytes: 1024,
                window_budget: Default::default(),
                max_state_bytes: default_state_bytes(),
                raw: Some(Sink::Object {
                    prefix: "raw".to_owned(),
                }),
                compute: None,
            },
            Some(1),
            1,
            true,
        )
        .unwrap();
    catalog.reconcile(2, 2);
    assert_eq!(catalog.status(&stream, 2).unwrap().state, "idle");
    catalog.reconcile(3, 3);
    catalog.checkpoint_barrier(3, 4, true);
    assert_eq!(catalog.status(&stream, 3).unwrap().state, "draining");
    assert_eq!(
        catalog.pending_manifest(&stream).unwrap().raw_cursor,
        Some(0)
    );
    let object = "wal/next".to_owned();
    catalog.prepare(object.clone(), 4).unwrap();
    let receipts = catalog
        .commit(
            object,
            vec![Part {
                stream: stream.clone(),
                revision: 1,
                shard: 0,
                batch_id: "next".to_owned(),
                idem: None,
                digest: [0; 32],
                records: 1,
                content_type: NDJSON.to_owned(),
                schema_version: None,
                event_time_ms: None,
                source: None,
                partition: None,
                relay: None,
                frame: Frame {
                    offset: 0,
                    length: 4,
                    original_len: 4,
                    sha256: [0; 32],
                },
            }],
            4,
            6,
            CommitLimits::default(),
        )
        .unwrap();
    assert!(receipts[0].is_ok());
    catalog.publish_manifest(&stream, 4, [0; 32]).unwrap();
    let state = catalog.status(&stream, 4).unwrap();
    assert_eq!(
        (state.high_watermark, state.raw_cursor, state.compute_cursor),
        (1, 0, 1)
    );
    assert_eq!(state.state, "waking");
    assert_eq!(
        state.job.unwrap().last_wake.unwrap().source,
        WakeSource::Input
    );
    assert!(
        catalog
            .claim(Lane::Raw, "raw".to_owned(), 5, 8, false, false)
            .is_some()
    );
}
use wal_format::{Frame, NDJSON};

#[test]
fn final_manifest_tracks_metadata_changes_without_an_input_wake() -> anyhow::Result<()> {
    let mut catalog = Catalog::default();
    let mut pipeline: Pipeline = serde_json::from_value(serde_json::json!({
        "shards": 2, "parallelism": 1, "idle_suspend_ms": 1,
        "raw": { "type": "object", "prefix": "before" }
    }))?;
    catalog
        .configure("events".into(), pipeline.clone(), Some(1), 1, true)
        .unwrap();
    catalog.reconcile(2, 2);
    catalog.reconcile(3, 3);
    catalog.checkpoint_barrier(4, 4, true);
    pipeline.raw = Some(Sink::Object {
        prefix: "after".into(),
    });
    catalog
        .configure("events".into(), pipeline.clone(), Some(5), 5, true)
        .unwrap();
    catalog.publish_manifest("events", 4, [4; 32]).unwrap();
    assert_eq!(catalog.status("events", 6).unwrap().state, "draining");
    catalog.checkpoint_barrier(7, 7, true);
    catalog.publish_manifest("events", 7, [7; 32]).unwrap();
    assert_eq!(catalog.status("events", 7).unwrap().state, "suspended");

    catalog.advance_watermark("events", 50, 8, 8).unwrap();
    catalog.checkpoint_barrier(9, 9, true);
    assert_eq!(
        catalog
            .pending_manifest("events")
            .unwrap()
            .recovery
            .as_ref()
            .unwrap()
            .event_watermark_ms,
        Some(50)
    );
    catalog.rescale("events", 2, Some(10), 10).unwrap();
    catalog.publish_manifest("events", 9, [9; 32]).unwrap();
    catalog.checkpoint_barrier(11, 11, true);
    let cut = catalog.pending_manifest("events").unwrap();
    let mut restored = Catalog::default();
    restored
        .restore_stream(crate::Manifest::decode(&cut.encode()?)?, [11; 32])
        .unwrap();
    pipeline.parallelism = 2;
    let state = restored.status("events", 12).unwrap();
    assert_eq!(restored.streams["events"].config.pipeline, pipeline);
    assert_eq!(state.event_watermark_ms, Some(50));
    assert_eq!(state.state, "suspended");
    assert!(state.job.unwrap().last_wake.is_none());
    Ok(())
}

#[test]
fn cross_stream_group_keeps_wal_until_each_lane_confirms() -> anyhow::Result<()> {
    let mut catalog = Catalog::default();
    let object = "wal/group".to_owned();
    let sink = Sink::Object {
        prefix: "test".to_owned(),
    };
    let mut pipeline = Pipeline {
        shards: 4,
        parallelism: 1,
        autoscale: false,
        idle_suspend_ms: None,
        max_backlog_bytes: 128,
        window_budget: Default::default(),
        max_state_bytes: default_state_bytes(),
        raw: Some(sink.clone()),
        compute: Some(Compute {
            sink,
            sql: "SELECT count(*) FROM input".to_owned(),
            schema: serde_json::Value::Null,
            window_ms: None,
            event_time: false,
            global_window: false,
            stages: Vec::new(),
            inputs: Default::default(),
            incremental: None,
        }),
    };
    catalog
        .configure("a".to_owned(), pipeline.clone(), Some(1), 1, true)
        .unwrap();
    pipeline.compute = None;
    catalog
        .configure("b".to_owned(), pipeline, Some(1), 1, true)
        .unwrap();

    let part = |stream: &str| Part {
        stream: stream.to_owned(),
        revision: 1,
        shard: 0,
        batch_id: format!("batch-{stream}"),
        idem: Some("idempotency-key".to_owned()),
        digest: [1; 32],
        records: 5,
        content_type: NDJSON.to_owned(),
        schema_version: None,
        event_time_ms: None,
        source: None,
        partition: None,
        relay: None,
        frame: Frame {
            offset: 8,
            length: 64,
            original_len: 64,
            sha256: [0; 32],
        },
    };

    let now = 1;
    catalog.prepare(object.clone(), now).unwrap();
    let receipts = catalog
        .commit(
            object.clone(),
            vec![part("a"), part("b")],
            now,
            0,
            CommitLimits::default(),
        )
        .unwrap();
    assert!(
        receipts
            .iter()
            .all(|receipt| receipt.as_ref().unwrap().seq_end == 5)
    );
    let mut updated = catalog.streams["a"].config.pipeline.clone();
    updated.compute.as_mut().unwrap().sql = "SELECT count(*) + 1 FROM input".to_owned();
    catalog
        .configure("a".to_owned(), updated, Some(now), 1, true)
        .unwrap();

    let old = catalog
        .claim(Lane::Compute, "expired".to_owned(), now, 1, false, false)
        .unwrap();
    assert!(
        matches!(&old.task, Task::Compute { config, .. } if config.sql == "SELECT count(*) FROM input")
    );
    let later = now + LEASE_MS + 1;
    let fresh = catalog
        .claim(Lane::Compute, "fresh".to_owned(), later, 2, false, false)
        .unwrap();
    assert_eq!(fresh.stream, "a");
    assert_eq!(
        catalog.complete((&old).into(), later, true, None, None, None),
        Err(Problem::Expired)
    );
    catalog
        .complete((&fresh).into(), later, true, None, None, None)
        .unwrap();
    assert_eq!(catalog.status("a", later).unwrap().compute_cursor, 5);
    assert_eq!(catalog.status("a", later).unwrap().raw_cursor, 0);
    assert!(catalog.collect(later).is_empty());

    let raw_a = catalog
        .claim(Lane::Raw, "raw-a".to_owned(), later, 3, false, false)
        .unwrap();
    assert_eq!(raw_a.stream, "a");
    catalog
        .complete((&raw_a).into(), later, true, None, None, None)
        .unwrap();
    assert!(catalog.collect(later).is_empty());
    let raw_b = catalog
        .claim(Lane::Raw, "raw-b".to_owned(), later, 4, false, false)
        .unwrap();
    assert_eq!(raw_b.stream, "b");
    catalog
        .complete((&raw_b).into(), later, true, None, None, None)
        .unwrap();
    assert_eq!(catalog.collect(later), [object]);

    let renewed_at = now + DEDUP_MS;
    let mut renewal = part("a");
    renewal.revision = 2;
    renewal.batch_id = "new-batch-a".to_owned();
    renewal.digest = [2; 32];
    let object = "wal/renewal".to_owned();
    catalog.prepare(object.clone(), renewed_at).unwrap();
    let result = catalog
        .commit(
            object,
            vec![renewal],
            renewed_at,
            0,
            CommitLimits::default(),
        )
        .unwrap();
    assert_eq!(result[0].as_ref().unwrap().seq_start, 6);
    let mut restored: Catalog = serde_json::from_slice(&serde_json::to_vec(&catalog)?)?;
    restored.rebuild_indexes();
    restored.collect(renewed_at);
    let status = restored.status("a", renewed_at).unwrap();
    assert_eq!((status.raw_cursor, status.compute_cursor), (5, 5));
    assert_eq!((status.raw_lag_bytes, status.compute_lag_bytes), (64, 64));
    assert!(matches!(
        restored.admit("a", Some("idempotency-key"), [2; 32], renewed_at),
        Ok(Admission::Duplicate(receipt)) if receipt.seq_start == 6
    ));
    let next = restored
        .claim(
            Lane::Compute,
            "next-plan".to_owned(),
            renewed_at,
            9,
            false,
            false,
        )
        .unwrap();
    assert!(
        matches!(&next.task, Task::Compute { config, .. } if config.sql == "SELECT count(*) + 1 FROM input")
    );
    Ok(())
}

#[test]
fn abandoned_upload_expires_and_cannot_commit_after_collection() {
    let mut catalog = Catalog::default();
    let object = "wal/abandoned".to_owned();
    catalog.prepare(object.clone(), 10).unwrap();
    assert!(catalog.collect(9 + UPLOAD_MS).is_empty());
    assert_eq!(
        catalog.collect(10 + UPLOAD_MS),
        std::slice::from_ref(&object)
    );
    assert_eq!(
        catalog.commit(
            object,
            Vec::new(),
            10 + UPLOAD_MS,
            0,
            CommitLimits::default()
        ),
        Err(Problem::Expired)
    );
}

#[test]
fn stream_relay_is_pinned_until_source_confirms_and_rejects_cycles() {
    let mut catalog = Catalog::default();
    let compute = Compute {
        sink: Sink::Object {
            prefix: "output".to_owned(),
        },
        sql: "SELECT count(*) FROM input".to_owned(),
        schema: serde_json::Value::Null,
        window_ms: Some(1_000),
        event_time: false,
        global_window: false,
        stages: Vec::new(),
        inputs: Default::default(),
        incremental: None,
    };
    let mut pipeline = Pipeline {
        shards: 1,
        parallelism: 1,
        autoscale: false,
        idle_suspend_ms: None,
        max_backlog_bytes: 1_000,
        window_budget: Default::default(),
        max_state_bytes: default_state_bytes(),
        raw: None,
        compute: Some(compute),
    };
    catalog
        .configure("target".to_owned(), pipeline.clone(), Some(1), 1, true)
        .unwrap();
    pipeline.raw = Some(Sink::Stream {
        stream: "target".to_owned(),
        input: "input".to_owned(),
    });
    catalog
        .configure("source".to_owned(), pipeline.clone(), Some(1), 1, true)
        .unwrap();
    pipeline.raw = Some(Sink::Stream {
        stream: "source".to_owned(),
        input: "input".to_owned(),
    });
    assert!(matches!(
        catalog.configure("target".to_owned(), pipeline.clone(), Some(1), 1, true),
        Err(Problem::InvalidRoute)
    ));

    let source = Part {
        stream: "source".to_owned(),
        revision: 1,
        shard: 0,
        batch_id: "original".to_owned(),
        idem: None,
        digest: [1; 32],
        records: 2,
        content_type: NDJSON.to_owned(),
        schema_version: None,
        event_time_ms: None,
        source: None,
        partition: Some("key".to_owned()),
        relay: None,
        frame: Frame {
            offset: 8,
            length: 50,
            original_len: 60,
            sha256: [9; 32],
        },
    };
    catalog.prepare("wal/source".to_owned(), 1).unwrap();
    catalog
        .commit(
            "wal/source".to_owned(),
            vec![source.clone()],
            1,
            0,
            CommitLimits::default(),
        )
        .unwrap()[0]
        .as_ref()
        .unwrap();
    let mut source_config = pipeline.clone();
    source_config.raw = Some(Sink::Object {
        prefix: "raw".to_owned(),
    });
    catalog
        .configure("source".to_owned(), source_config, Some(2), 2, true)
        .unwrap();
    let mut catalog: Catalog =
        serde_json::from_slice(&serde_json::to_vec(&catalog).unwrap()).unwrap();
    catalog.rebuild_indexes();
    assert!(matches!(
        catalog.configure("target".to_owned(), pipeline.clone(), Some(2), 3, true),
        Err(Problem::InvalidRoute)
    ));
    let mut replay: Catalog =
        serde_json::from_slice(&serde_json::to_vec(&catalog).unwrap()).unwrap();
    replay.rebuild_indexes();
    assert!(
        replay
            .configure("target".to_owned(), pipeline.clone(), Some(2), 3, false)
            .is_ok()
    );
    let key = relay_key(&source.batch_id);
    let mut forwarded = source.clone();
    forwarded.stream = "target".to_owned();
    forwarded.batch_id = "forwarded".to_owned();
    forwarded.idem = Some(key.clone());
    forwarded.relay = Some(RelayOrigin {
        stream: source.stream,
        shard: 0,
        seq_start: 1,
        batch_id: source.batch_id,
    });
    catalog.prepare("wal/target".to_owned(), 2).unwrap();
    catalog
        .commit(
            "wal/target".to_owned(),
            vec![forwarded.clone()],
            2,
            0,
            CommitLimits::default(),
        )
        .unwrap()[0]
        .as_ref()
        .unwrap();

    let later = DEDUP_MS + 10;
    catalog.collect(later);
    assert!(matches!(
        catalog.admit("target", Some(&key), [1; 32], later),
        Ok(Admission::Duplicate(_))
    ));
    let work = catalog
        .claim(Lane::Raw, "raw-worker".to_owned(), later, 5, false, false)
        .unwrap();
    catalog
        .complete((&work).into(), later, true, None, None, None)
        .unwrap();
    // The retained source route no longer participates once its last batch is acknowledged.
    assert!(
        catalog
            .configure("target".to_owned(), pipeline, Some(later), 7, true)
            .is_ok()
    );

    let expired = later + DEDUP_MS + 1;
    catalog.collect(expired);
    assert!(matches!(
        catalog.admit("target", Some(&key), [1; 32], expired),
        Ok(Admission::Pipeline(_))
    ));
    catalog.prepare("wal/retry".to_owned(), expired).unwrap();
    assert_eq!(
        catalog
            .commit(
                "wal/retry".to_owned(),
                vec![forwarded],
                expired,
                0,
                CommitLimits::default()
            )
            .unwrap(),
        [Err(Problem::Expired)]
    );
    assert_eq!(catalog.status("target", expired).unwrap().high_watermark, 2);
}

#[test]
fn checkpoint_publication_fences_stale_attempts_and_reclaims_only_unreferenced_objects() {
    let mut catalog = Catalog::default();
    let size = 2 * LEASE_MS;
    let pipeline = Pipeline {
        shards: 2,
        parallelism: 1,
        autoscale: false,
        idle_suspend_ms: None,
        max_backlog_bytes: 1_000,
        window_budget: Default::default(),
        max_state_bytes: default_state_bytes(),
        raw: Some(Sink::Object {
            prefix: "raw".to_owned(),
        }),
        compute: Some(Compute {
            sink: Sink::Object {
                prefix: "output".to_owned(),
            },
            sql: "SELECT * FROM input".to_owned(),
            schema: serde_json::Value::Null,
            window_ms: Some(size),
            event_time: false,
            global_window: false,
            stages: Vec::new(),
            inputs: Default::default(),
            incremental: Some(Incremental {
                partial_sql: String::new(),
                merge_sql: String::new(),
            }),
        }),
    };
    catalog
        .configure("events".to_owned(), pipeline, Some(1), 1, true)
        .unwrap();
    let part = |name: &str| Part {
        stream: "events".to_owned(),
        revision: 1,
        shard: 0,
        batch_id: name.to_owned(),
        idem: None,
        digest: [0; 32],
        records: 1,
        content_type: NDJSON.to_owned(),
        schema_version: None,
        event_time_ms: None,
        source: None,
        partition: None,
        relay: None,
        frame: Frame {
            offset: 8,
            length: 8,
            original_len: 8,
            sha256: [0; 32],
        },
    };
    catalog.prepare("wal/group".to_owned(), 1).unwrap();
    let accepted = catalog
        .commit(
            "wal/group".to_owned(),
            vec![part("one"), part("two")],
            1,
            0,
            CommitLimits::default(),
        )
        .unwrap();
    assert!(accepted.iter().all(Result::is_ok));

    let update = |work: &Work| {
        let Task::Incremental {
            object, previous, ..
        } = &work.task
        else {
            panic!("expected checkpoint work");
        };
        CheckpointUpdate {
            previous: previous
                .as_ref()
                .map(|checkpoint| checkpoint.object.clone()),
            next: AggregateCheckpoint {
                object: object.clone(),
                bytes: 8,
                sha256: [0; 32],
            },
        }
    };
    let first = catalog
        .claim(Lane::Compute, "retry".to_owned(), 1, 5, true, false)
        .unwrap();
    let initial = update(&first).next.object;
    assert_eq!(
        catalog
            .claim(Lane::Compute, "retry".to_owned(), 2, 6, true, false)
            .unwrap()
            .lease_id,
        first.lease_id
    );
    catalog.rescale("events", 2, Some(2), 7).unwrap();
    let draining = catalog.status("events", 2).unwrap();
    assert_eq!(draining.state, "rescaling");
    assert_eq!(draining.parallelism, 2);
    assert_eq!(draining.compute_parallelism, 1);
    assert!(
        catalog
            .claim(Lane::Compute, "idle".to_owned(), 2, 8, false, false)
            .is_none()
    );

    let mut catalog: Catalog =
        serde_json::from_slice(&serde_json::to_vec(&catalog).unwrap()).unwrap();
    catalog.rebuild_indexes();

    let recovered = catalog
        .claim(Lane::Compute, "retry".to_owned(), 2, 8, true, false)
        .unwrap();
    assert_eq!(recovered.lease_id, first.lease_id);
    let later = COMPUTE_LEASE_MS + 2;
    assert!(catalog.checkpoint_orphans(vec![initial.clone()]).is_empty());
    assert!(!catalog.needs_reconcile(COMPUTE_LEASE_MS));
    assert_eq!(catalog.renew((&first).into(), later), Err(Problem::Expired));
    assert!(catalog.needs_reconcile(later));
    let raw = catalog
        .claim(Lane::Raw, "raw".to_owned(), later, 9, false, false)
        .unwrap();
    catalog.reconcile(later, 10);
    let scaled = catalog.status("events", later).unwrap();
    assert_eq!(scaled.compute_parallelism, 2);
    assert_eq!(scaled.rescale_epoch, 10);
    assert_eq!(scaled.compute_cursor, 0);
    catalog
        .complete((&raw).into(), later, true, None, None, None)
        .unwrap();
    assert_eq!(catalog.status("events", later).unwrap().raw_cursor, 1);
    let owner = catalog
        .claim(Lane::Compute, "retry".to_owned(), later, 11, false, false)
        .unwrap();
    let checkpoint = update(&owner).next.object;
    assert_ne!(initial, checkpoint);
    assert_eq!(
        catalog.checkpoint_orphans(vec![initial.clone(), checkpoint.clone()]),
        vec![initial.clone()]
    );
    assert_eq!(
        catalog.complete((&first).into(), 2, true, Some(update(&first)), None, None),
        Err(Problem::Expired)
    );
    assert_eq!(
        catalog.complete(
            (&owner).into(),
            later,
            true,
            Some(update(&first)),
            None,
            None
        ),
        Err(Problem::Invalid)
    );
    catalog
        .complete(
            (&owner).into(),
            later,
            true,
            Some(update(&owner)),
            None,
            None,
        )
        .unwrap();

    catalog.checkpoint_barrier(later, 12, true);
    let cut = catalog.pending_manifest("events").unwrap();
    assert_eq!(
        (cut.high_watermark, cut.compute_cursor, cut.next_fire_ts),
        (2, 1, Some(size))
    );
    assert_eq!(cut.shards[&0].pending_inputs[0].data.receipt.seq_start, 2);
    catalog.publish_manifest("events", 12, [1; 32]).unwrap();

    let next = catalog
        .claim(Lane::Compute, "second".to_owned(), later, 13, true, false)
        .unwrap();
    catalog.rescale("events", 1, Some(later), 14).unwrap();
    assert!(!catalog.needs_reconcile(later));
    assert_eq!(
        catalog
            .claim(Lane::Compute, "second".to_owned(), later, 15, true, false)
            .unwrap()
            .lease_id,
        next.lease_id
    );
    let proposal = update(&next);
    assert_eq!(proposal.previous.as_deref(), Some(checkpoint.as_str()));
    let mut stale = proposal.clone();
    stale.previous = None;
    assert_eq!(
        catalog.complete((&next).into(), later, true, Some(stale), None, None),
        Err(Problem::Invalid)
    );
    assert_eq!(catalog.status("events", later).unwrap().compute_cursor, 1);
    assert!(
        catalog
            .checkpoint_orphans(vec![proposal.next.object.clone(), checkpoint.clone()])
            .is_empty()
    );

    catalog
        .complete(
            (&next).into(),
            later,
            true,
            Some(proposal.clone()),
            None,
            None,
        )
        .unwrap();
    assert!(catalog.needs_reconcile(later));
    catalog.reconcile(later, 16);
    assert_eq!(catalog.status("events", later).unwrap().compute_cursor, 2);
    assert_eq!(catalog.status("events", later).unwrap().rescale_epoch, 16);
    let raw = catalog
        .claim(Lane::Raw, "second-raw".to_owned(), later, 17, false, false)
        .unwrap();
    catalog
        .complete((&raw).into(), later, true, None, None, None)
        .unwrap();
    let retired = catalog.collect(later);
    assert!(retired.contains(&initial));
    assert!(!retired.contains(&checkpoint));
    assert!(!retired.contains(&"wal/group".to_owned()));
    assert!(
        catalog
            .checkpoint_orphans(vec![proposal.next.object.clone(), checkpoint.clone()])
            .is_empty()
    );

    let mut other = part("other-shard");
    other.shard = 1;
    catalog.prepare("wal/other".to_owned(), later).unwrap();
    assert!(
        catalog
            .commit(
                "wal/other".to_owned(),
                vec![other],
                later,
                0,
                CommitLimits::default()
            )
            .unwrap()[0]
            .is_ok()
    );
    catalog.checkpoint_barrier(later + 5_000, 18, true);
    let cut = catalog.pending_manifest("events").unwrap();
    assert_eq!(cut.shards.len(), 2);
    assert_eq!((cut.high_watermark, cut.compute_cursor), (3, 2));
    assert_eq!(cut.shards[&0].compute_cursor, 3);
    assert_eq!(cut.shards[&1].compute_cursor, 2);
    assert_eq!(cut.shards[&1].pending_inputs[0].data.receipt.seq_start, 3);
    let frozen = serde_json::to_vec(cut).unwrap();
    let old_manifest = crate::manifest_key("events", 12);
    let rejected_manifest = crate::manifest_key("events", 18);
    let mut catalog: Catalog =
        serde_json::from_slice(&serde_json::to_vec(&catalog).unwrap()).unwrap();
    catalog.rebuild_indexes();
    assert_eq!(
        serde_json::to_vec(catalog.pending_manifest("events").unwrap()).unwrap(),
        frozen
    );
    assert!(
        catalog
            .checkpoint_orphans(vec![
                old_manifest.clone(),
                rejected_manifest.clone(),
                checkpoint.clone()
            ])
            .is_empty()
    );
    assert_eq!(
        catalog.publish_manifest("events", 12, [2; 32]),
        Err(Problem::Conflict)
    );
    assert_eq!(catalog.reject_manifest("events", 12), Err(Problem::Expired));
    catalog.reject_manifest("events", 18).unwrap();
    assert_eq!(
        catalog
            .status("events", later + 5_000)
            .unwrap()
            .checkpoint
            .unwrap()
            .epoch,
        12
    );
    assert_eq!(
        catalog.checkpoint_orphans(vec![
            old_manifest.clone(),
            rejected_manifest.clone(),
            checkpoint.clone()
        ]),
        [rejected_manifest]
    );
    catalog.checkpoint_barrier(later + 5_000, 19, true);
    assert_eq!(
        catalog.publish_manifest("events", 18, [2; 32]),
        Err(Problem::Expired)
    );
    catalog.publish_manifest("events", 19, [2; 32]).unwrap();
    let next_manifest = crate::manifest_key("events", 19);
    assert_eq!(
        catalog.publish_manifest("events", 12, [1; 32]),
        Err(Problem::Expired)
    );
    assert_eq!(
        catalog.checkpoint_orphans(vec![
            old_manifest.clone(),
            next_manifest,
            checkpoint.clone()
        ]),
        vec![old_manifest, checkpoint]
    );
    assert!(
        catalog
            .collect(later + 5_000)
            .contains(&"wal/group".to_owned())
    );

    let other = catalog
        .claim(
            Lane::Compute,
            "other".to_owned(),
            later + 5_000,
            20,
            true,
            false,
        )
        .unwrap();
    assert_eq!(other.shard, 1);
    let shared = update(&other);
    catalog
        .complete(
            (&other).into(),
            later + 5_001,
            true,
            Some(shared),
            None,
            None,
        )
        .unwrap();
    let window = catalog
        .claim(Lane::Compute, "window".to_owned(), size, 21, false, false)
        .unwrap();
    assert!(matches!(window.task, Task::Window { .. }));
    catalog
        .complete((&window).into(), size, true, None, None, None)
        .unwrap();
    assert!(!catalog.collect(size).contains(&proposal.next.object));
    catalog.checkpoint_barrier(size, 22, true);
    catalog.publish_manifest("events", 22, [3; 32]).unwrap();
    assert!(catalog.collect(size).contains(&proposal.next.object));
    assert_eq!(
        catalog.checkpoint_orphans(vec![proposal.next.object.clone()]),
        vec![proposal.next.object]
    );
}

#[test]
fn window_timer_waits_for_all_input_and_recovers_without_a_worker() {
    let mut catalog = Catalog::default();
    let sink = Sink::Http {
        url: "http://original.example/output".to_owned(),
    };
    catalog
        .configure(
            "events".to_owned(),
            Pipeline {
                shards: 1,
                parallelism: 1,
                autoscale: false,
                idle_suspend_ms: None,
                max_backlog_bytes: 1_000,
                window_budget: Default::default(),
                max_state_bytes: default_state_bytes(),
                raw: None,
                compute: Some(Compute {
                    sink,
                    sql: "SELECT count(*) FROM input".to_owned(),
                    schema: serde_json::Value::Null,
                    window_ms: Some(100),
                    event_time: false,
                    global_window: false,
                    stages: Vec::new(),
                    inputs: Default::default(),
                    incremental: None,
                }),
            },
            Some(1),
            1,
            true,
        )
        .unwrap();
    let enqueue = |catalog: &mut Catalog, name: &str, now: u64| {
        let object = format!("wal/{name}");
        catalog.prepare(object.clone(), now).unwrap();
        assert!(
            catalog
                .commit(
                    object,
                    vec![Part {
                        stream: "events".to_owned(),
                        revision: 1,
                        shard: 0,
                        batch_id: name.to_owned(),
                        idem: None,
                        digest: [0; 32],
                        records: 1,
                        content_type: NDJSON.to_owned(),
                        schema_version: None,
                        event_time_ms: None,
                        source: None,
                        partition: None,
                        relay: None,
                        frame: Frame {
                            offset: 8,
                            length: 8,
                            original_len: 8,
                            sha256: [0; 32]
                        },
                    }],
                    now,
                    0,
                    CommitLimits::default(),
                )
                .unwrap()[0]
                .is_ok()
        );
    };

    enqueue(&mut catalog, "first", 1);
    let first = catalog
        .claim(Lane::Compute, "first".to_owned(), 2, 3, false, false)
        .unwrap();
    catalog
        .complete((&first).into(), 3, true, None, None, None)
        .unwrap();
    assert!(!catalog.needs_reconcile(99));

    enqueue(&mut catalog, "more-before-deadline", 99);
    assert!(!catalog.needs_reconcile(100));
    let second = catalog
        .claim(Lane::Compute, "second".to_owned(), 100, 6, false, false)
        .unwrap();
    assert!(matches!(second.task, Task::Compute { .. }));
    catalog
        .complete((&second).into(), 101, true, None, None, None)
        .unwrap();

    let restore = |catalog: &Catalog| {
        let mut restored: Catalog =
            serde_json::from_slice(&serde_json::to_vec(catalog).unwrap()).unwrap();
        restored.rebuild_indexes();
        restored
    };
    let mut catalog = restore(&catalog);
    assert!(catalog.needs_reconcile(101));
    let mut polling = restore(&catalog);
    assert!(polling.can_claim(Lane::Compute, "poll", 101));
    let due = polling
        .claim(Lane::Compute, "poll".into(), 101, 8, false, false)
        .unwrap();
    assert!(matches!(due.task, Task::Window { .. }));
    assert_eq!(
        catalog.status("events", 101).unwrap().compute_target_slots,
        0
    );
    catalog.reconcile(101, 8);
    let state = catalog.status("events", 101).unwrap();
    assert_eq!(state.last_window_wake_ts, Some(101));
    assert_eq!(state.compute_cursor, 2);
    assert_eq!(state.compute_target_slots, 1);
    assert_eq!(state.state, "waking");

    let mut catalog = restore(&catalog);
    assert!(!catalog.needs_reconcile(102));
    let window = catalog
        .claim(Lane::Compute, "ready".to_owned(), 102, 9, false, false)
        .unwrap();
    assert!(matches!(window.task, Task::Window { .. }));

    let mut isolated = restore(&catalog);
    isolated
        .complete(
            (&window).into(),
            103,
            false,
            None,
            None,
            Some(FailureReport {
                delivery: None,
                reason: "window query failed".to_owned(),
                requires_action: true,
            }),
        )
        .unwrap();
    isolated
        .recover_compute(
            "events".to_owned(),
            0,
            window.lease_id,
            ComputeRecovery::Isolate,
            104,
        )
        .unwrap();
    let mut snapshot = Vec::new();
    crate::snapshot_codec::write(&mut snapshot, &isolated).unwrap();
    let mut isolated: Catalog = crate::snapshot_codec::read(snapshot.as_slice()).unwrap();
    isolated.rebuild_indexes();
    let entry = isolated.isolation("events", window.lease_id).unwrap();
    let IsolatedInput::Window { window: input } = &entry.input else {
        panic!("expected isolated window")
    };
    assert_eq!(input.batches.len(), 2);
    assert!(
        input
            .batches
            .iter()
            .all(|batch| isolated.object_pinned(&batch.object))
    );
    let state = isolated.status("events", 104).unwrap();
    assert_eq!(
        (
            state.compute_cursor,
            state.open_windows,
            state.isolated_compute_count
        ),
        (2, 0, 1)
    );

    let Task::Window { key, .. } = &window.task else {
        panic!("expected window delivery")
    };
    let mut rerouted = restore(&catalog);
    rerouted
        .complete(
            (&window).into(),
            103,
            false,
            None,
            None,
            Some(FailureReport {
                reason: "sink returned HTTP 410".to_owned(),
                requires_action: false,
                delivery: Some(DeliveryReport {
                    phase: DeliveryPhase::Sending,
                    http_status: Some(410),
                }),
            }),
        )
        .unwrap();
    let id = rerouted.status("events", 103).unwrap().delivery_failures[0].id;
    let pending = rerouted
        .claim(Lane::Compute, "old-retry".to_owned(), 603, 10, false, false)
        .unwrap();
    let sink = Sink::Object {
        prefix: "new".to_owned(),
    };
    let request = DeliveryReroute {
        scope: DeliveryScope::Window { key: key.clone() },
        sink: sink.clone(),
        accept_duplicate_risk: true,
    };
    let now = 603 + LEASE_MS;
    assert_eq!(
        rerouted.reroute_delivery("events", 0, Lane::Compute, id, request.clone(), now),
        Ok(1)
    );
    assert_eq!(
        rerouted.complete((&pending).into(), 604, true, None, None, None),
        Err(Problem::Expired)
    );
    let mut snapshot = Vec::new();
    crate::snapshot_codec::write(&mut snapshot, &rerouted).unwrap();
    let mut rerouted: Catalog = crate::snapshot_codec::read(snapshot.as_slice()).unwrap();
    rerouted.rebuild_indexes();
    assert_eq!(
        rerouted.reroute_delivery("events", 0, Lane::Compute, id, request, now),
        Ok(1)
    );
    let outbox = outbox_key(&window_id("events", 0, key));
    assert!(rerouted.checkpoint_orphans(vec![outbox.clone()]).is_empty());
    let work = rerouted
        .claim(Lane::Compute, "new-retry".to_owned(), now, 12, false, false)
        .unwrap();
    assert!(matches!(
        &work.task,
        Task::Window { key: actual, window } if actual == key && window.delivery_sink == Some(sink)
    ));
    rerouted
        .complete((&work).into(), now, true, None, None, None)
        .unwrap();
    assert!(rerouted.collect(now).contains(&outbox));

    catalog
        .complete((&window).into(), 103, true, None, None, None)
        .unwrap();
    let state = catalog.status("events", 103).unwrap();
    assert_eq!(state.last_window_wake_ts, Some(101));
    assert_eq!(state.next_fire_ts, None);
    assert_eq!(state.compute_target_slots, 0);
}

#[test]
fn restored_group_lease_fences_stale_and_out_of_range_acknowledgements() -> anyhow::Result<()> {
    let mut catalog = Catalog::default();
    let sink = Sink::Object {
        prefix: "results".into(),
    };
    let pipeline: Pipeline = serde_json::from_value(serde_json::json!({
        "shards": 1, "parallelism": 1, "raw": sink,
        "compute": { "sql": "SELECT value FROM input", "schema": null, "sink": sink }
    }))?;
    catalog
        .configure("events".into(), pipeline, Some(1), 1, true)
        .unwrap();
    let enqueue = |c: &mut Catalog, range: std::ops::RangeInclusive<u64>| {
        let object = format!("wal/{}", range.start());
        c.prepare(object.clone(), 1).unwrap();
        let parts = range
            .map(|n| Part {
                stream: "events".into(),
                revision: c.streams["events"].config.revision,
                shard: 0,
                batch_id: format!("batch-{n}"),
                idem: Some(n.to_string()),
                digest: [1; 32],
                records: 1,
                content_type: NDJSON.into(),
                schema_version: None,
                event_time_ms: None,
                source: None,
                partition: None,
                relay: None,
                frame: Frame {
                    offset: n * 32,
                    length: 32,
                    original_len: 128,
                    sha256: [0; 32],
                },
            })
            .collect();
        assert!(
            c.commit(object, parts, 1, 2, CommitLimits::default())
                .unwrap()
                .iter()
                .all(Result::is_ok)
        );
    };
    enqueue(&mut catalog, 1..=4);
    let first = catalog
        .claim(Lane::Compute, "first".into(), 2, 3, true, true)
        .unwrap();
    let mut bytes = Vec::new();
    crate::snapshot_codec::write(&mut bytes, &catalog)?;
    let mut restored: Catalog = crate::snapshot_codec::read(bytes.as_slice())?;
    restored.rebuild_indexes();
    enqueue(&mut restored, 5..=5);
    let mut revised = restored.streams["events"].config.pipeline.clone();
    revised.compute.as_mut().unwrap().sql = "SELECT value + 1 FROM input".into();
    restored
        .configure("events".into(), revised, Some(3), 4, true)
        .unwrap();
    enqueue(&mut restored, 6..=6);
    let again = restored
        .claim(Lane::Compute, "first".into(), 3, 4, true, true)
        .unwrap();
    assert_eq!(first.lease_id, again.lease_id);
    assert_eq!(
        again
            .following
            .iter()
            .map(|data| data.receipt.seq_start)
            .collect::<Vec<_>>(),
        [2, 3, 4]
    );
    for count in [0, 5, usize::MAX] {
        assert_eq!(
            restored.complete_prefix(
                (&first).into(),
                count,
                None,
                3,
                None,
                None,
                None,
                Vec::new()
            ),
            Err(Problem::Invalid)
        );
    }
    assert_eq!(
        restored.complete((&first).into(), 3, true, None, None, None),
        Err(Problem::Invalid)
    );
    assert_eq!(restored.status("events", 3).unwrap().compute_cursor, 0);
    let later = 3 + COMPUTE_LEASE_MS;
    let next = restored
        .claim(Lane::Compute, "replacement".into(), later, 5, true, true)
        .unwrap();
    assert_ne!(next.lease_id, first.lease_id);
    assert!(!next.fresh);
    assert_eq!(next.following.last().unwrap().receipt.seq_start, 5);
    assert_eq!(
        restored.complete_prefix((&first).into(), 4, None, 3, None, None, None, Vec::new()),
        Err(Problem::Expired)
    );
    let failure = FailureReport {
        reason: "bad input".into(),
        requires_action: true,
        delivery: None,
    };
    restored
        .complete_prefix(
            (&next).into(),
            1,
            Some(failure),
            later,
            None,
            None,
            None,
            Vec::new(),
        )
        .unwrap();
    let state = restored.status("events", later).unwrap();
    assert_eq!(
        (state.raw_cursor, state.compute_cursor, state.high_watermark),
        (0, 1, 6)
    );
    assert_eq!(state.compute_failures[0].target, Target::Batch(2));
    assert_eq!(state.compute_lag_bytes, 5 * 32);
    assert_eq!(
        restored.complete_prefix((&next).into(), 5, None, later, None, None, None, Vec::new()),
        Err(Problem::Expired)
    );
    Ok(())
}

#[test]
fn incremental_window_releases_folded_input_quota_beyond_batch_and_row_limits() {
    let mut catalog = Catalog::default();
    let pipeline = Pipeline {
        shards: 1,
        parallelism: 1,
        autoscale: false,
        idle_suspend_ms: None,
        max_backlog_bytes: 1024 * 1024 * 1024,
        window_budget: WindowBudget {
            max_open_windows: 2,
            max_input_bytes: 4096,
        },
        max_state_bytes: default_state_bytes(),
        raw: None,
        compute: Some(Compute {
            sink: Sink::Object {
                prefix: "agg".to_owned(),
            },
            sql: "SELECT n FROM input".to_owned(),
            schema: serde_json::Value::Null,
            window_ms: Some(86_400_000),
            event_time: true,
            global_window: false,
            stages: Vec::new(),
            inputs: Default::default(),
            incremental: Some(Incremental {
                partial_sql: "SELECT count(*) AS n FROM input".to_owned(),
                merge_sql: "SELECT sum(n) AS n FROM input".to_owned(),
            }),
        }),
    };
    catalog
        .configure("longwin".to_owned(), pipeline, Some(1), 1, true)
        .unwrap();

    // Process 600 sequential batches (exceeding MAX_WINDOW_BATCHES=512 and MAX_WINDOW_ROWS=100_000
    // and window_budget.max_input_bytes=4096 if folded bytes weren't released).
    for i in 1..=600u64 {
        let obj = format!("wal/inc-{i}");
        catalog.prepare(obj.clone(), i + 1).unwrap();
        let accepted = catalog
            .commit(
                obj,
                vec![Part {
                    stream: "longwin".to_owned(),
                    revision: 1,
                    shard: 0,
                    batch_id: format!("b-{i}"),
                    idem: None,
                    digest: [0; 32],
                    records: 200,
                    content_type: NDJSON.to_owned(),
                    schema_version: None,
                    event_time_ms: Some(1_000),
                    source: None,
                    partition: None,
                    relay: None,
                    frame: Frame {
                        offset: 8,
                        length: 64,
                        original_len: 512,
                        sha256: [0; 32],
                    },
                }],
                i + 1,
                i * 3,
                CommitLimits::CURRENT,
            )
            .unwrap();
        assert!(accepted[0].is_ok(), "batch {i} failed: {:?}", accepted[0]);

        let work = catalog
            .claim(
                Lane::Compute,
                format!("tok-{i}"),
                i + 1,
                i * 3 + 1,
                true,
                false,
            )
            .unwrap();
        let Task::Incremental {
            object, previous, ..
        } = &work.task
        else {
            panic!("expected incremental task");
        };
        let update = CheckpointUpdate {
            previous: previous.as_ref().map(|p| p.object.clone()),
            next: AggregateCheckpoint {
                object: object.clone(),
                bytes: 64,
                sha256: [0; 32],
            },
        };
        catalog
            .complete((&work).into(), i + 1, true, Some(update), None, None)
            .unwrap();
    }

    let status = catalog.status("longwin", 700).unwrap();
    assert_eq!(status.open_windows, 1);
    assert_eq!(status.compute_cursor, 600 * 200);
    assert_eq!(status.window_usage.input_bytes, 64);
    let window = catalog.streams["longwin"].shards[&0]
        .windows
        .values()
        .next()
        .unwrap();
    assert_eq!(window.records, 600 * 200);
    assert_eq!(window.pending_records, 0);
    assert_eq!(window.pending_bytes, 0);
}

#[test]
fn non_compute_pipeline_updates_do_not_split_active_window() {
    let mut catalog = Catalog::default();
    let mut pipeline = Pipeline {
        shards: 1,
        parallelism: 1,
        autoscale: false,
        idle_suspend_ms: Some(1),
        max_backlog_bytes: 1024 * 1024,
        window_budget: Default::default(),
        max_state_bytes: default_state_bytes(),
        raw: Some(Sink::Object {
            prefix: "raw-a".to_owned(),
        }),
        compute: Some(Compute {
            sink: Sink::Object {
                prefix: "out".to_owned(),
            },
            sql: "SELECT count(*) FROM input".to_owned(),
            schema: serde_json::Value::Null,
            window_ms: Some(10_000),
            event_time: true,
            global_window: false,
            stages: Vec::new(),
            inputs: Default::default(),
            incremental: None,
        }),
    };
    catalog
        .configure("win".to_owned(), pipeline.clone(), Some(1), 1, true)
        .unwrap();
    let part = |rev: u64, id: &str| Part {
        stream: "win".to_owned(),
        revision: rev,
        shard: 0,
        batch_id: id.to_owned(),
        idem: None,
        digest: [0; 32],
        records: 1,
        content_type: NDJSON.to_owned(),
        schema_version: None,
        event_time_ms: Some(50),
        source: None,
        partition: None,
        relay: None,
        frame: Frame {
            offset: 8,
            length: 16,
            original_len: 16,
            sha256: [0; 32],
        },
    };
    catalog.prepare("wal/w1".to_owned(), 100).unwrap();
    assert!(
        catalog
            .commit(
                "wal/w1".to_owned(),
                vec![part(1, "b1")],
                100,
                2,
                CommitLimits::CURRENT
            )
            .unwrap()[0]
            .is_ok()
    );

    // Updating autoscale and max_backlog_bytes keeps revision unchanged.
    pipeline.autoscale = true;
    pipeline.max_backlog_bytes = 2 * 1024 * 1024;
    let tuned = catalog
        .configure("win".to_owned(), pipeline.clone(), Some(150), 3, true)
        .unwrap();
    assert_eq!(tuned.revision, 1);

    // Updating raw sink bumps pipeline revision but keeps compute window unified.
    pipeline.raw = Some(Sink::Object {
        prefix: "raw-b".to_owned(),
    });
    let updated = catalog
        .configure("win".to_owned(), pipeline, Some(200), 4, true)
        .unwrap();
    assert_eq!(updated.revision, 2);

    catalog.prepare("wal/w2".to_owned(), 250).unwrap();
    assert!(
        catalog
            .commit(
                "wal/w2".to_owned(),
                vec![part(2, "b2")],
                250,
                5,
                CommitLimits::CURRENT
            )
            .unwrap()[0]
            .is_ok()
    );
    assert_eq!(catalog.status("win", 250).unwrap().open_windows, 1);

    for (index, lane) in [Lane::Raw, Lane::Raw, Lane::Compute, Lane::Compute]
        .into_iter()
        .enumerate()
    {
        let work = catalog
            .claim(lane, "stage".into(), 251, index as u64 + 6, false, false)
            .unwrap();
        catalog
            .complete((&work).into(), 252, true, None, None, None)
            .unwrap();
    }
    assert!(!catalog.can_claim(Lane::Compute, "idle", 253));
    catalog.reconcile(260, 10);
    catalog.reconcile(261, 11);
    catalog.checkpoint_barrier(262, 12, true);
    let encoded = catalog.pending_manifest("win").unwrap().encode().unwrap();
    let manifest = crate::Manifest::decode(&encoded).unwrap();
    let mut restored = Catalog::default();
    restored.restore_stream(manifest, [0; 32]).unwrap();
    restored.prepare("wal/w3".into(), 300).unwrap();
    restored
        .commit(
            "wal/w3".into(),
            vec![part(2, "b3")],
            300,
            1,
            CommitLimits::CURRENT,
        )
        .unwrap()[0]
        .as_ref()
        .unwrap();
    assert_eq!(restored.status("win", 300).unwrap().open_windows, 1);

    // The watermark can overtake staging after a wake. Finalization must wait for b3.
    restored.advance_watermark("win", 10_000, 301, 2).unwrap();
    let input = restored
        .claim(Lane::Compute, "stage".into(), 302, 3, false, false)
        .unwrap();
    assert!(matches!(input.task, Task::Compute { .. }));
    restored
        .complete((&input).into(), 303, true, None, None, None)
        .unwrap();
    restored.rebuild_indexes();
    assert!(restored.can_claim(Lane::Compute, "final", 304));
    let output = restored
        .claim(Lane::Compute, "final".into(), 304, 4, false, false)
        .unwrap();
    assert!(matches!(output.task, Task::Window { window, .. } if window.records == 3));
}

#[test]
fn delete_isolation_unpins_object_and_fair_scheduling_avoids_stream_starvation() {
    let mut catalog = Catalog::default();
    let make_pipeline = |shards: u16| Pipeline {
        shards,
        parallelism: shards,
        autoscale: false,
        idle_suspend_ms: None,
        max_backlog_bytes: 1024 * 1024,
        window_budget: Default::default(),
        max_state_bytes: default_state_bytes(),
        raw: Some(Sink::Object {
            prefix: "raw".to_owned(),
        }),
        compute: Some(Compute {
            sink: Sink::Object {
                prefix: "out".to_owned(),
            },
            sql: "SELECT 1 FROM input".to_owned(),
            schema: serde_json::Value::Null,
            window_ms: None,
            event_time: false,
            global_window: false,
            stages: Vec::new(),
            inputs: Default::default(),
            incremental: None,
        }),
    };
    catalog
        .configure("big".to_owned(), make_pipeline(8), Some(1), 1, true)
        .unwrap();
    catalog
        .configure("small".to_owned(), make_pipeline(1), Some(1), 2, true)
        .unwrap();
    let part = |stream: &str, shard: u16, id: &str| Part {
        stream: stream.to_owned(),
        revision: 1,
        shard,
        batch_id: id.to_owned(),
        idem: None,
        digest: [0; 32],
        records: 1,
        content_type: NDJSON.to_owned(),
        schema_version: None,
        event_time_ms: None,
        source: None,
        partition: None,
        relay: None,
        frame: Frame {
            offset: 8,
            length: 16,
            original_len: 16,
            sha256: [0; 32],
        },
    };
    catalog.prepare("wal/big".to_owned(), 10).unwrap();
    let big_parts = (0..8u16)
        .map(|s| part("big", s, &format!("big-{s}")))
        .collect();
    catalog
        .commit(
            "wal/big".to_owned(),
            big_parts,
            10,
            3,
            CommitLimits::default(),
        )
        .unwrap();
    catalog.prepare("wal/small".to_owned(), 10).unwrap();
    catalog
        .commit(
            "wal/small".to_owned(),
            vec![part("small", 0, "small-0")],
            10,
            4,
            CommitLimits::default(),
        )
        .unwrap();

    // First two renewable raw claims alternate fairly between "big" and "small".
    let w1 = catalog
        .claim(Lane::Raw, "r1".to_owned(), 20, 5, true, false)
        .unwrap();
    let w2 = catalog
        .claim(Lane::Raw, "r2".to_owned(), 21, 6, true, false)
        .unwrap();
    assert_ne!(w1.stream, w2.stream);
    // Raw renewable lease can be renewed before completing.
    assert_eq!(catalog.renew((&w1).into(), 22), Ok(()));

    // Complete raw on "small" first, then verify raw lease expiry on the other stream.
    let (raw_small, raw_big) = if w1.stream == "small" {
        (w1, w2)
    } else {
        (w2, w1)
    };
    catalog
        .complete((&raw_small).into(), 22, true, None, None, None)
        .unwrap();
    let expired_at = 22 + COMPUTE_LEASE_MS;
    assert_eq!(
        catalog.renew((&raw_big).into(), expired_at),
        Err(Problem::Expired)
    );

    // Isolate a compute failure on "small", then delete isolation to enqueue GC.
    let c1 = catalog
        .claim(Lane::Compute, "c1".to_owned(), expired_at, 7, true, false)
        .unwrap();
    let c_small = if c1.stream == "small" {
        c1
    } else {
        catalog
            .claim(
                Lane::Compute,
                "c2".to_owned(),
                expired_at + 1,
                8,
                true,
                false,
            )
            .unwrap()
    };
    assert_eq!(c_small.stream, "small");
    catalog
        .complete(
            (&c_small).into(),
            expired_at + 2,
            false,
            None,
            None,
            Some(FailureReport {
                reason: "boom".to_owned(),
                requires_action: true,
                delivery: None,
            }),
        )
        .unwrap();
    catalog
        .recover_compute(
            "small".to_owned(),
            0,
            c_small.lease_id,
            ComputeRecovery::Isolate,
            expired_at + 3,
        )
        .unwrap();
    assert!(catalog.collect(expired_at + 3).is_empty());
    catalog.delete_isolation("small", c_small.lease_id).unwrap();
    assert_eq!(
        catalog.delete_isolation("small", c_small.lease_id),
        Err(Problem::NotFound)
    );
    assert!(
        catalog
            .collect(expired_at + 3)
            .contains(&"wal/small".to_owned())
    );
}

#[test]
fn batched_window_staging_and_incremental_folding_track_fresh_leases_and_objects() {
    let mut catalog = Catalog::default();
    let staged_pipeline = Pipeline {
        shards: 1,
        parallelism: 1,
        autoscale: false,
        idle_suspend_ms: None,
        max_backlog_bytes: 1024 * 1024,
        window_budget: Default::default(),
        max_state_bytes: default_state_bytes(),
        raw: None,
        compute: Some(Compute {
            sink: Sink::Http {
                url: "http://example.com/hook".to_owned(),
            },
            sql: "SELECT count(*) FROM input".to_owned(),
            schema: serde_json::Value::Null,
            window_ms: Some(1_000),
            event_time: false,
            global_window: false,
            stages: Vec::new(),
            inputs: Default::default(),
            incremental: None,
        }),
    };
    catalog
        .configure("staged".to_owned(), staged_pipeline, Some(1), 1, true)
        .unwrap();

    let inc_pipeline = Pipeline {
        shards: 1,
        parallelism: 1,
        autoscale: false,
        idle_suspend_ms: None,
        max_backlog_bytes: 1024 * 1024,
        window_budget: Default::default(),
        max_state_bytes: default_state_bytes(),
        raw: None,
        compute: Some(Compute {
            sink: Sink::Object {
                prefix: "inc".to_owned(),
            },
            sql: "SELECT n FROM input".to_owned(),
            schema: serde_json::Value::Null,
            window_ms: Some(1_000),
            event_time: false,
            global_window: false,
            stages: Vec::new(),
            inputs: Default::default(),
            incremental: Some(Incremental {
                partial_sql: "SELECT count(*) AS n FROM input".to_owned(),
                merge_sql: "SELECT sum(n) AS n FROM input".to_owned(),
            }),
        }),
    };
    catalog
        .configure("inc".to_owned(), inc_pipeline, Some(1), 2, true)
        .unwrap();

    let make_parts = |stream: &str| {
        (0..3u64)
            .map(|i| Part {
                stream: stream.to_owned(),
                revision: 1,
                shard: 0,
                batch_id: format!("{stream}-{i}"),
                idem: None,
                digest: [0; 32],
                records: 2,
                content_type: NDJSON.to_owned(),
                schema_version: None,
                event_time_ms: None,
                source: None,
                partition: None,
                relay: None,
                frame: Frame {
                    offset: 8 + i * 20,
                    length: 20,
                    original_len: 32,
                    sha256: [0; 32],
                },
            })
            .collect::<Vec<_>>()
    };

    catalog.prepare("wal/staged".to_owned(), 10).unwrap();
    catalog
        .commit(
            "wal/staged".to_owned(),
            make_parts("staged"),
            10,
            3,
            CommitLimits::CURRENT,
        )
        .unwrap();
    catalog.prepare("wal/inc".to_owned(), 10).unwrap();
    catalog
        .commit(
            "wal/inc".to_owned(),
            make_parts("inc"),
            10,
            4,
            CommitLimits::CURRENT,
        )
        .unwrap();

    // Claim both streams with batch=true. Both must group all 3 window batches into one lease.
    let w_a = catalog
        .claim(Lane::Compute, "tok-a".to_owned(), 11, 5, true, true)
        .unwrap();
    let w_b = catalog
        .claim(Lane::Compute, "tok-b".to_owned(), 12, 6, true, true)
        .unwrap();
    let (staged_work, inc_work) = if w_a.stream == "staged" {
        (w_a, w_b)
    } else {
        (w_b, w_a)
    };
    assert!(staged_work.fresh);
    assert!(inc_work.fresh);
    assert_eq!(staged_work.following.len(), 2);
    assert_eq!(inc_work.following.len(), 2);

    // Retrying with the same token returns fresh=false.
    let retry_staged = catalog
        .claim(
            Lane::Compute,
            if staged_work.lease_id == 5 {
                "tok-a".to_owned()
            } else {
                "tok-b".to_owned()
            },
            13,
            7,
            true,
            true,
        )
        .unwrap();
    assert!(!retry_staged.fresh);

    // Complete coalesced window staging into ONE shared checkpoint object.
    let shared_obj = checkpoint_key("staged-0");
    catalog
        .complete_prefix(
            (&staged_work).into(),
            3,
            None,
            14,
            None,
            None,
            Some(shared_obj.clone()),
            vec![0, 20, 40],
        )
        .unwrap();
    let staged_win = catalog.streams["staged"].shards[&0]
        .windows
        .values()
        .next()
        .unwrap();
    assert_eq!(staged_win.pending, 0);
    assert_eq!(staged_win.batches.len(), 3);
    assert!(staged_win.batches.iter().all(|b| b.object == shared_obj));
    assert_eq!(
        staged_win
            .batches
            .iter()
            .map(|b| b.frame.offset)
            .collect::<Vec<_>>(),
        vec![0, 20, 40]
    );
    assert!(
        catalog
            .checkpoint_orphans(vec![shared_obj.clone()])
            .is_empty()
    );

    // Complete batched incremental folding with ONE aggregate checkpoint.
    let Task::Incremental { object, .. } = &inc_work.task else {
        panic!("expected incremental task");
    };
    let update = CheckpointUpdate {
        previous: None,
        next: AggregateCheckpoint {
            object: object.clone(),
            bytes: 48,
            sha256: [0; 32],
        },
    };
    catalog
        .complete_prefix(
            (&inc_work).into(),
            3,
            None,
            15,
            Some(update),
            None,
            None,
            Vec::new(),
        )
        .unwrap();
    let inc_status = catalog.status("inc", 15).unwrap();
    assert_eq!(inc_status.compute_cursor, 6);
    assert_eq!(inc_status.window_usage.input_bytes, 48);
    let inc_win = catalog.streams["inc"].shards[&0]
        .windows
        .values()
        .next()
        .unwrap();
    assert_eq!(inc_win.pending, 0);
    assert_eq!(inc_win.records, 6);
    assert_eq!(inc_win.pending_records, 0);
    assert_eq!(inc_win.pending_bytes, 0);
}

#[test]
fn full_stream_preserves_receipts_across_concurrent_admission_and_expiry() -> anyhow::Result<()> {
    let mut catalog = Catalog::default();
    let pipeline = serde_json::from_value(serde_json::json!({
        "shards": 1, "parallelism": 1, "raw": {"type":"object","prefix":"raw"}
    }))?;
    catalog
        .configure("a".into(), pipeline, Some(1), 1, true)
        .unwrap();
    let part = |key: &str| Part {
        stream: "a".into(),
        revision: 1,
        shard: 0,
        batch_id: key.into(),
        idem: Some(key.into()),
        digest: [1; 32],
        records: 1,
        content_type: NDJSON.into(),
        schema_version: None,
        event_time_ms: None,
        source: None,
        partition: None,
        relay: None,
        frame: Frame {
            offset: 8,
            length: 8,
            original_len: 8,
            sha256: [1; 32],
        },
    };
    catalog.prepare("wal/old".into(), 1).unwrap();
    let first = catalog
        .commit(
            "wal/old".into(),
            vec![part("old")],
            1,
            1,
            CommitLimits::CURRENT,
        )
        .unwrap()[0]
        .clone()
        .unwrap();
    let stream = catalog.streams.get_mut("a").unwrap();
    let mut later = stream.dedup["old"].clone();
    later.until += 60_000;
    for n in 2..expiry::MAX_STREAM_DEDUP_ENTRIES {
        stream.dedup.insert(n.to_string(), later.clone());
    }
    catalog.rebuild_indexes();
    for key in ["one", "two"] {
        assert!(matches!(
            catalog.admit("a", Some(key), [1; 32], 2),
            Ok(Admission::Pipeline(_))
        ));
    }
    catalog.prepare("wal/race".into(), 2).unwrap();
    let group = catalog
        .commit(
            "wal/race".into(),
            vec![part("one"), part("two"), part("old")],
            2,
            2,
            CommitLimits::CURRENT,
        )
        .unwrap();
    assert_eq!(group[1], Err(Problem::Full));
    assert_eq!(group[0].as_ref().unwrap().seq_start, 2);
    assert_eq!(group[2], Ok(first.clone()));
    assert!(matches!(
        catalog.admit("a", Some("two"), [1; 32], 2),
        Err(Problem::Full)
    ));
    assert!(matches!(
        catalog.admit("a", Some("old"), [2; 32], 2),
        Err(Problem::Conflict)
    ));
    assert!(matches!(
        catalog.admit("a", None, [2; 32], 2),
        Ok(Admission::Pipeline(_))
    ));
    let deadline = 1 + DEDUP_MS;
    catalog.prepare("wal/after".into(), deadline).unwrap();
    assert!(matches!(
        catalog.admit("a", Some("two"), [1; 32], deadline),
        Ok(Admission::Pipeline(_))
    ));
    let next = catalog
        .commit(
            "wal/after".into(),
            vec![part("two")],
            deadline,
            3,
            CommitLimits::CURRENT,
        )
        .unwrap();
    assert_eq!(next[0].as_ref().unwrap().seq_start, 3);
    assert_eq!(
        catalog.streams["a"].dedup.len(),
        expiry::MAX_STREAM_DEDUP_ENTRIES
    );
    assert!(matches!(
        catalog.admit("a", Some("one"), [1; 32], deadline),
        Ok(Admission::Duplicate(receipt)) if receipt.seq_start == 2
    ));

    // Commands encoded before the receipt quota retain their original commit semantics.
    catalog.prepare("wal/legacy".into(), deadline).unwrap();
    let legacy = serde_json::from_value(serde_json::json!({
        "Commit": {"object":"wal/legacy", "parts":[part("legacy")], "now":deadline,
                   "enforce_window_budget":true}
    }))?;
    assert!(matches!(
        catalog.apply(legacy, 4),
        Reply::Commit(Ok(receipts)) if receipts[0].as_ref().unwrap().seq_start == 4
    ));
    Ok(())
}

#[test]
#[ignore = "benchmark"]
fn bench_catalog_can_claim_and_commit() -> anyhow::Result<()> {
    let mut catalog = Catalog::default();
    let compute_pipe = |shards: u16| Pipeline {
        shards,
        parallelism: shards,
        autoscale: false,
        idle_suspend_ms: None,
        max_backlog_bytes: 64 * 1024 * 1024,
        window_budget: Default::default(),
        max_state_bytes: default_state_bytes(),
        raw: Some(Sink::Object {
            prefix: "raw".into(),
        }),
        compute: Some(Compute {
            sink: Sink::Object {
                prefix: "out".into(),
            },
            sql: "SELECT 1".into(),
            schema: serde_json::Value::Null,
            window_ms: None,
            event_time: false,
            global_window: false,
            stages: Vec::new(),
            inputs: Default::default(),
            incremental: None,
        }),
    };
    for i in 0..200u32 {
        let name = format!("s-{i:03}");
        catalog
            .configure(
                name.clone(),
                compute_pipe(32),
                Some(1),
                u64::from(i + 1),
                true,
            )
            .unwrap();
        let wal = format!("wal/init-{i}");
        catalog.prepare(wal.clone(), 10).unwrap();
        let parts: Vec<Part> = (0..32u16)
            .map(|shard| Part {
                stream: name.clone(),
                revision: 1,
                shard,
                batch_id: format!("init-{i}-{shard}"),
                idem: None,
                digest: [1; 32],
                records: 1,
                content_type: NDJSON.into(),
                schema_version: None,
                event_time_ms: None,
                source: None,
                partition: None,
                relay: None,
                frame: Frame {
                    offset: 8,
                    length: 16,
                    original_len: 32,
                    sha256: [1; 32],
                },
            })
            .collect();
        catalog
            .commit(wal, parts, 10, u64::from(i + 1000), CommitLimits::CURRENT)
            .unwrap();
    }

    let claim_iters = 5_000usize;
    let t0 = std::time::Instant::now();
    let mut hits = 0usize;
    for _ in 0..claim_iters {
        if catalog.can_claim(Lane::Raw, "worker-x", 20) {
            hits += 1;
        }
    }
    let dt_claim = t0.elapsed();
    eprintln!(
        "BENCH catalog_can_claim (200x32 shards): {} calls in {:.2?} ({:.0} calls/s, hits={})",
        claim_iters,
        dt_claim,
        claim_iters as f64 / dt_claim.as_secs_f64(),
        hits
    );

    catalog
        .configure("hot".into(), compute_pipe(64), Some(1), 5000, true)
        .unwrap();
    let commit_rounds = 500usize;
    let t1 = std::time::Instant::now();
    for r in 0..commit_rounds {
        let wal = format!("wal/hot-{r}");
        catalog.prepare(wal.clone(), 100 + r as u64).unwrap();
        let parts: Vec<Part> = (0..64u16)
            .map(|shard| Part {
                stream: "hot".into(),
                revision: 1,
                shard,
                batch_id: format!("hot-{r}-{shard}"),
                idem: None,
                digest: [2; 32],
                records: 1,
                content_type: NDJSON.into(),
                schema_version: None,
                event_time_ms: None,
                source: None,
                partition: None,
                relay: None,
                frame: Frame {
                    offset: 8,
                    length: 16,
                    original_len: 32,
                    sha256: [2; 32],
                },
            })
            .collect();
        catalog
            .commit(
                wal,
                parts,
                100 + r as u64,
                6000 + r as u64,
                CommitLimits::CURRENT,
            )
            .unwrap();
    }
    let dt_commit = t1.elapsed();
    eprintln!(
        "BENCH catalog_commit (64 parts x 64 shards): {} commits in {:.2?} ({:.0} commits/s)",
        commit_rounds,
        dt_commit,
        commit_rounds as f64 / dt_commit.as_secs_f64()
    );
    Ok(())
}

#[test]
fn prop_i5_validate_shape_detailed_equals_validate_shape_2000_trials() {
    fn next(s: &mut u64) -> u64 {
        *s ^= *s << 13;
        *s ^= *s >> 7;
        *s ^= *s << 17;
        *s
    }
    fn rand_sink(s: &mut u64, allow_stream: bool) -> Sink {
        let kind = next(s) % if allow_stream { 5 } else { 4 };
        match kind {
            0 => Sink::Object {
                prefix: ["", "raw", "bad..prefix", "/abs", "a/b"][(next(s) % 5) as usize].into(),
            },
            1 => Sink::Http {
                url: [
                    "",
                    "http://ok.example/in",
                    "https://ok.example/in",
                    "ftp://bad",
                    "https://ok.example/in\n",
                ][(next(s) % 5) as usize]
                    .into(),
            },
            2 => Sink::Inbox {
                name: ["", "results", "..", "a/b", "valid_box"][(next(s) % 5) as usize].into(),
            },
            3 => Sink::Object {
                prefix: "valid/prefix".into(),
            },
            _ => Sink::Stream {
                stream: ["", "dst", "..", "bad/name"][(next(s) % 4) as usize].into(),
                input: ["", "aux", "input", "BadUpper", "ok_in"][(next(s) % 5) as usize].into(),
            },
        }
    }

    let mut s = 0xfeed_face_cafe_beefu64;
    let mut ok_count = 0usize;
    let mut err_count = 0usize;
    for i in 0..2000 {
        // Alternate between valid-biased single/multi-fault perturbations and fully uniform draws
        let valid_bias = i % 2 == 0;
        let shards = if valid_bias {
            [1, 2, 16, 1024][(next(&mut s) % 4) as usize]
        } else {
            [0, 1, 2, 16, 1024, 1025][(next(&mut s) % 6) as usize]
        };
        let parallelism = if valid_bias && !next(&mut s).is_multiple_of(5) {
            1 + (next(&mut s) as u16 % shards.max(1))
        } else {
            [0, 1, 2, 16, 32, 1025][(next(&mut s) % 6) as usize]
        };
        let idle_suspend_ms = match next(&mut s) % 4 {
            0 => None,
            1 if !valid_bias => Some(0),
            2 => Some(1_000),
            _ => Some(60_000),
        };
        let window_ms = match next(&mut s) % 5 {
            0 => None,
            1 if !valid_bias => Some(50),
            2 => Some(100),
            3 => Some(60_000),
            _ if !valid_bias => Some(86_400_001),
            _ => Some(300_000),
        };
        let raw = if next(&mut s).is_multiple_of(3) {
            None
        } else if valid_bias && !next(&mut s).is_multiple_of(4) {
            Some(Sink::Object {
                prefix: "raw/ok".into(),
            })
        } else {
            Some(rand_sink(&mut s, true))
        };
        let compute = if next(&mut s).is_multiple_of(3) && raw.is_some() {
            None
        } else if valid_bias && !next(&mut s).is_multiple_of(4) {
            let stages = if next(&mut s).is_multiple_of(2) {
                vec![SqlStage {
                    name: "ok_stage".into(),
                    sql: "SELECT * FROM input".into(),
                }]
            } else {
                Vec::new()
            };
            let incremental = if window_ms.is_some() && next(&mut s).is_multiple_of(2) {
                Some(Incremental {
                    partial_sql: "SELECT count(*) FROM input".into(),
                    merge_sql: "SELECT sum(c) FROM input".into(),
                })
            } else {
                None
            };
            Some(Compute {
                sink: Sink::Inbox {
                    name: "results".into(),
                },
                sql: "SELECT * FROM input".into(),
                schema: serde_json::Value::Null,
                window_ms,
                event_time: window_ms.is_some() && next(&mut s).is_multiple_of(2),
                global_window: window_ms.is_some() && next(&mut s).is_multiple_of(2),
                stages,
                inputs: Default::default(),
                incremental,
            })
        } else {
            let stages = if next(&mut s).is_multiple_of(4) {
                vec![SqlStage {
                    name: ["", "ok_stage", "BadStage", "input"][(next(&mut s) % 4) as usize].into(),
                    sql: ["", "SELECT * FROM input"][(next(&mut s) % 2) as usize].into(),
                }]
            } else {
                Vec::new()
            };
            let incremental = if next(&mut s).is_multiple_of(4) {
                Some(Incremental {
                    partial_sql: ["", "SELECT count(*) FROM input"][(next(&mut s) % 2) as usize]
                        .into(),
                    merge_sql: ["", "SELECT sum(c) FROM input"][(next(&mut s) % 2) as usize].into(),
                })
            } else {
                None
            };
            let allow_stream = next(&mut s).is_multiple_of(5);
            Some(Compute {
                sink: rand_sink(&mut s, allow_stream),
                sql: ["", "SELECT * FROM input"][(next(&mut s) % 2) as usize].into(),
                schema: serde_json::Value::Null,
                window_ms,
                event_time: next(&mut s).is_multiple_of(2),
                global_window: next(&mut s).is_multiple_of(2),
                stages,
                inputs: Default::default(),
                incremental,
            })
        };
        let pipe = Pipeline {
            shards,
            parallelism,
            autoscale: next(&mut s).is_multiple_of(2),
            idle_suspend_ms,
            max_backlog_bytes: if valid_bias && !next(&mut s).is_multiple_of(6) {
                1024 * 1024
            } else {
                [0, 1024, 20 * 1024 * 1024 * 1024][(next(&mut s) % 3) as usize]
            },
            window_budget: if valid_bias && !next(&mut s).is_multiple_of(6) {
                WindowBudget::default()
            } else {
                WindowBudget {
                    max_open_windows: [0, 1, 1024][(next(&mut s) % 3) as usize],
                    max_input_bytes: [0, 1024, 256 * 1024 * 1024][(next(&mut s) % 3) as usize],
                }
            },
            max_state_bytes: if valid_bias && !next(&mut s).is_multiple_of(6) {
                16 * 1024 * 1024
            } else {
                [0, 1024, 16 * 1024 * 1024, 64 * 1024 * 1024 + 1][(next(&mut s) % 4) as usize]
            },
            raw,
            compute,
        };
        let detailed = pipe.validate_shape_detailed();
        let legacy = pipe.validate_shape();
        assert_eq!(detailed.is_ok(), legacy.is_ok());
        if detailed.is_ok() {
            ok_count += 1;
        } else {
            err_count += 1;
        }
    }
    assert!(
        ok_count > 300 && err_count > 500,
        "degenerate distribution: ok={ok_count} err={err_count}"
    );
}

#[test]
fn prop_catalog_all_statuses_matches_single_and_fused_window_usage() {
    let mut catalog = Catalog::default();
    let names = ["zeta", "alpha", "mid-1", "frontend.js", "beta_2"];
    for (idx, name) in names.iter().enumerate() {
        let pipe = Pipeline {
            shards: ((idx + 1) * 4) as u16,
            parallelism: 2,
            autoscale: false,
            idle_suspend_ms: None,
            max_backlog_bytes: 10 * 1024 * 1024,
            window_budget: WindowBudget::default(),
            max_state_bytes: default_state_bytes(),
            raw: Some(Sink::Object {
                prefix: "raw".into(),
            }),
            compute: Some(Compute {
                sink: Sink::Object {
                    prefix: "agg".into(),
                },
                sql: "SELECT * FROM input".into(),
                schema: serde_json::Value::Null,
                window_ms: Some(60_000),
                event_time: true,
                global_window: false,
                stages: Vec::new(),
                inputs: Default::default(),
                incremental: None,
            }),
        };
        catalog
            .configure((*name).into(), pipe, Some(1), 100, true)
            .unwrap();
    }
    let all = catalog.all_statuses(500);
    assert_eq!(all.len(), names.len());
    // Strictly sorted by stream_id and identical to per-stream status()
    for w in all.windows(2) {
        assert!(w[0].stream_id < w[1].stream_id);
    }
    for st in &all {
        let single = catalog.status(&st.stream_id, 500).unwrap();
        assert_eq!(
            serde_json::to_value(st).unwrap(),
            serde_json::to_value(&single).unwrap()
        );
    }
}
