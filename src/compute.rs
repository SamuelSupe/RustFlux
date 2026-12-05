use std::collections::{BTreeMap, HashMap};
use std::io::{self, Write};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use arrow_schema::{Schema, SchemaRef};
use control_plane::{Compute, SqlStage, StateLimit, StatePhase};
use datafusion::{
    arrow::{
        array::ArrayData, buffer::Buffer, json::LineDelimitedWriter, record_batch::RecordBatch,
    },
    datasource::MemTable,
    execution::{
        context::SQLOptions,
        disk_manager::{DiskManagerBuilder, DiskManagerMode},
        memory_pool::{FairSpillPool, MemoryConsumer, MemoryReservation},
        runtime_env::{RuntimeEnv, RuntimeEnvBuilder},
    },
    prelude::{DataFrame, SessionConfig, SessionContext},
};
use futures::TryStreamExt;
use wal_format::MAX_PAYLOAD_BYTES;

const DEFAULT_COMPUTE_MEMORY_MB: usize = 512;

pub fn runtime() -> Result<Arc<RuntimeEnv>> {
    let memory_mb = std::env::var("RUSTFLUX_COMPUTE_MEMORY_MB")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|&mb| (64..=16_384).contains(&mb))
        .unwrap_or(DEFAULT_COMPUTE_MEMORY_MB);
    Ok(RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(memory_mb * 1024 * 1024)))
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()?)
}

fn reserve_inputs(runtime: &RuntimeEnv, inputs: &Inputs) -> Result<MemoryReservation> {
    let bytes: usize = inputs
        .0
        .values()
        .flat_map(|(_, batches)| batches.iter())
        .map(RecordBatch::get_array_memory_size)
        .sum();
    let reservation = MemoryConsumer::new("rustflux_inputs").register(&runtime.memory_pool);
    if bytes > 0 {
        reservation.try_grow(bytes)?;
    }
    Ok(reservation)
}

pub struct Inputs(BTreeMap<String, (SchemaRef, Vec<RecordBatch>)>);

impl Inputs {
    pub fn new(config: &Compute) -> Result<Self> {
        let mut inputs = Self::single(crate::payload::schema(&config.schema)?, Vec::new());
        for (name, schema) in &config.inputs {
            ensure!(
                name != "input" && table_name(name),
                "invalid input name {name}"
            );
            inputs.0.insert(
                name.to_owned(),
                (crate::payload::schema(schema)?, Vec::new()),
            );
        }
        Ok(inputs)
    }

    pub fn single(schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
        Self(BTreeMap::from([("input".to_owned(), (schema, batches))]))
    }

    pub fn schema(&self, source: Option<&str>) -> Result<SchemaRef> {
        let name = source.unwrap_or("input");
        Ok(self
            .0
            .get(name)
            .with_context(|| format!("unknown input {name}"))?
            .0
            .clone())
    }

    pub fn extend(&mut self, source: Option<&str>, batches: Vec<RecordBatch>) -> Result<()> {
        let name = source.unwrap_or("input");
        self.0
            .get_mut(name)
            .with_context(|| format!("unknown input {name}"))?
            .1
            .extend(batches);
        Ok(())
    }
}

fn table_name(name: &str) -> bool {
    name.len() <= 63
        && name.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && name
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}

async fn plan(
    runtime: Arc<RuntimeEnv>,
    inputs: Inputs,
    stages: &[SqlStage],
    query: &str,
) -> Result<DataFrame> {
    plan_in(&session(runtime), inputs, stages, query).await
}

fn session(runtime: Arc<RuntimeEnv>) -> SessionContext {
    SessionContext::new_with_config_rt(
        SessionConfig::new()
            .with_target_partitions(1)
            .with_batch_size(4096),
        runtime,
    )
}

async fn plan_in(
    ctx: &SessionContext,
    inputs: Inputs,
    stages: &[SqlStage],
    query: &str,
) -> Result<DataFrame> {
    for (name, (schema, batches)) in inputs.0 {
        ctx.register_table(
            name.as_str(),
            Arc::new(MemTable::try_new(schema, vec![batches])?),
        )?;
    }
    let options = SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false);
    for stage in stages {
        ensure!(
            table_name(&stage.name) && !ctx.table_exist(stage.name.as_str())?,
            "invalid or duplicate stage name {}",
            stage.name
        );
        let view = ctx
            .sql_with_options(&stage.sql, options)
            .await
            .with_context(|| format!("invalid stage {}", stage.name))?;
        ctx.register_table(stage.name.as_str(), view.into_view())?;
    }
    Ok(ctx.sql_with_options(query, options).await?)
}

pub async fn validate(
    runtime: Arc<RuntimeEnv>,
    config: &mut Compute,
    dql: Option<(&str, &str)>,
) -> Result<()> {
    ensure!(
        config.stages.len() <= 16 && config.inputs.len() <= 8,
        "at most 16 stages and 8 additional inputs are supported"
    );
    ensure!(
        config.window_ms.is_some() || config.incremental.is_none() && config.inputs.is_empty(),
        "incremental aggregation and named inputs require a window"
    );
    ensure!(
        config.incremental.is_none() || config.inputs.is_empty(),
        "incremental aggregation requires a single input"
    );
    let inputs = Inputs::new(config)?;
    if let Some((stream, query)) = dql {
        config.sql = crate::dql::compile(stream, query, inputs.schema(None)?.as_ref())
            .context("compute.dql")?;
    }
    if let Some(incremental) = &config.incremental {
        let partial = plan(
            runtime.clone(),
            inputs,
            &config.stages,
            &incremental.partial_sql,
        )
        .await?;
        let schema = state_schema(&partial);
        let merged = plan(
            runtime.clone(),
            Inputs::single(schema.clone(), Vec::new()),
            &[],
            &incremental.merge_sql,
        )
        .await?;
        ensure!(
            state_schema(&merged) == schema,
            "partial_sql and merge_sql must produce the same field names and types"
        );
        plan(
            runtime,
            Inputs::single(schema, Vec::new()),
            &[],
            &config.sql,
        )
        .await?;
    } else {
        plan(runtime, inputs, &config.stages, &config.sql).await?;
    }
    Ok(())
}

fn state_schema(frame: &DataFrame) -> SchemaRef {
    let arrow = frame.schema().as_arrow();
    let fields = arrow
        .fields()
        .iter()
        .map(|field| field.as_ref().clone().with_nullable(true))
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

pub async fn aggregate(
    runtime: Arc<RuntimeEnv>,
    config: &Compute,
    inputs: Inputs,
    previous: Option<(SchemaRef, Vec<RecordBatch>)>,
    max_state_bytes: usize,
) -> Result<opendal::Buffer> {
    aggregate_batch(runtime, config, vec![inputs], previous, max_state_bytes).await
}

/// Reuse one DataFusion session for the window and enforce the checkpoint budget
/// after each input so that grouping a lease cannot change which batch fails.
pub async fn aggregate_batch(
    runtime: Arc<RuntimeEnv>,
    config: &Compute,
    batch_inputs: Vec<Inputs>,
    previous: Option<(SchemaRef, Vec<RecordBatch>)>,
    max_state_bytes: usize,
) -> Result<opendal::Buffer> {
    let spec = config
        .incremental
        .as_ref()
        .context("incremental spec missing")?;
    let last = batch_inputs
        .len()
        .checked_sub(1)
        .context("empty incremental lease")?;
    let ctx = session(runtime.clone());
    let mut state = previous;
    let limit = StatePhase::Materialize.limit(max_state_bytes);

    for (i, inputs) in batch_inputs.into_iter().enumerate() {
        let input_reservation = reserve_inputs(&runtime, &inputs)?;
        let partial = plan_in(&ctx, inputs, &config.stages, &spec.partial_sql).await?;
        let step_schema = state_schema(&partial);
        let mut combined = match state.take() {
            Some((previous_schema, batches)) => {
                ensure!(
                    previous_schema == step_schema,
                    "incremental SQL is incompatible with the retained state schema"
                );
                batches
            }
            None => Vec::new(),
        };
        let mut partial = partial.execute_stream().await?;
        let mut memory = StateMemory::default();
        for batch in &combined {
            memory.observe(batch, limit)?;
        }
        while let Some(batch) = partial.try_next().await? {
            memory.observe(&batch, limit)?;
            combined.push(batch.with_schema(step_schema.clone())?);
        }
        drop(partial);
        for name in std::iter::once("input")
            .chain(config.inputs.keys().map(String::as_str))
            .chain(config.stages.iter().map(|stage| stage.name.as_str()))
        {
            let _ = ctx.deregister_table(name);
        }
        drop(input_reservation);

        let merge_inputs = Inputs::single(step_schema.clone(), combined);
        let merge_reservation = reserve_inputs(&runtime, &merge_inputs)?;
        let merged = plan_in(&ctx, merge_inputs, &[], &spec.merge_sql).await?;
        let mut merged = merged.execute_stream().await?;
        let mut writer = crate::checkpoint::Encoder::new(step_schema.clone(), max_state_bytes)?;
        while let Some(batch) = merged.try_next().await? {
            writer.write(&batch.with_schema(step_schema.clone())?)?;
        }
        drop(merged);
        let _ = ctx.deregister_table("input");
        drop(merge_reservation);
        let encoded = writer.finish()?;
        if i == last {
            return Ok(encoded);
        }
        state = Some(crate::checkpoint::decode(encoded)?);
    }
    unreachable!("the last input returns its checkpoint")
}

#[derive(Default)]
struct StateMemory {
    allocations: HashMap<usize, usize>,
    bytes: usize,
}

impl StateMemory {
    fn observe(&mut self, batch: &RecordBatch, limit: usize) -> Result<()> {
        for column in batch.columns() {
            self.observe_array(&column.to_data());
        }
        if self.bytes > limit {
            return Err(StateLimit {
                phase: StatePhase::Materialize,
                limit_bytes: limit,
                observed_bytes: self.bytes,
            }
            .into());
        }
        Ok(())
    }

    fn observe_array(&mut self, array: &ArrayData) {
        for buffer in array
            .buffers()
            .iter()
            .chain(array.nulls().map(|nulls| nulls.buffer()))
        {
            self.observe_buffer(buffer);
        }
        for child in array.child_data() {
            self.observe_array(child);
        }
    }

    fn observe_buffer(&mut self, buffer: &Buffer) {
        let size = buffer
            .capacity()
            .max(buffer.ptr_offset().saturating_add(buffer.len()));
        if size != 0 {
            // DataFusion can yield multiple slices backed by the same physical allocation.
            let accounted = self
                .allocations
                .entry(buffer.data_ptr().as_ptr() as usize)
                .or_default();
            self.bytes = self.bytes.saturating_add(size.saturating_sub(*accounted));
            *accounted = (*accounted).max(size);
        }
    }
}

pub async fn run(
    runtime: Arc<RuntimeEnv>,
    inputs: Inputs,
    stages: &[SqlStage],
    query: &str,
) -> Result<Vec<u8>> {
    let _reservation = reserve_inputs(&runtime, &inputs)?;
    encode_output(plan(runtime, inputs, stages, query).await?).await
}

/// The caller owns this session for one sequential stateless lease. Each query
/// gets fresh input and a fresh DataFusion plan (including its execution time).
pub async fn run_batch(
    runtime: Arc<RuntimeEnv>,
    inputs: Inputs,
    config: &Compute,
    cached: &mut Option<SessionContext>,
) -> Result<Vec<u8>> {
    let _reservation = reserve_inputs(&runtime, &inputs)?;
    let ctx = cached.take().unwrap_or_else(|| session(runtime));
    let frame = plan_in(&ctx, inputs, &config.stages, &config.sql).await?;
    let body = encode_output(frame).await?;
    // Drop the input and its views before a slow destination can hold this lease open.
    let mut names =
        std::iter::once("input").chain(config.stages.iter().map(|stage| stage.name.as_str()));
    if names.all(|name| ctx.deregister_table(name).is_ok()) {
        *cached = Some(ctx);
    }
    Ok(body)
}

async fn encode_output(frame: DataFrame) -> Result<Vec<u8>> {
    let mut results = frame.execute_stream().await?;
    let mut writer = LineDelimitedWriter::new(LimitedOutput::new(MAX_PAYLOAD_BYTES));
    while let Some(batch) = results.try_next().await? {
        writer.write(&batch)?;
    }
    writer.finish()?;
    Ok(writer.into_inner().bytes)
}

struct LimitedOutput {
    bytes: Vec<u8>,
    limit: usize,
}

impl LimitedOutput {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(4096.min(limit)),
            limit,
        }
    }
}

impl Write for LimitedOutput {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit - self.bytes.len() {
            return Err(io::Error::other(
                "compute output exceeds configured size limit",
            ));
        }
        self.bytes.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;

    #[tokio::test]
    async fn lease_session_releases_inputs_and_recovers_from_a_query_error() -> Result<()> {
        use datafusion::arrow::array::StringArray;
        let config: Compute = serde_json::from_value(serde_json::json!({
            "sql": "SELECT CAST(v AS BIGINT) AS id FROM staged",
            "stages": [{"name": "staged", "sql": "SELECT v FROM input"}],
            "schema": null, "sink": {"type": "object", "prefix": "out"}
        }))?;
        let rt = runtime()?;
        let mut cached = None;
        for (value, expected) in [
            ("10", Some(10)),
            ("bad", None),
            ("23", Some(23)),
            ("42", Some(42)),
        ] {
            let col = Arc::new(StringArray::from(vec![value]));
            let weak = Arc::downgrade(&col);
            let batch = RecordBatch::try_from_iter([("v", col as _)])?;
            let inputs = Inputs::single(batch.schema(), vec![batch]);
            let result = run_batch(rt.clone(), inputs, &config, &mut cached).await;
            match expected {
                Some(id) => assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&result?)?,
                    serde_json::json!({"id": id})
                ),
                None => assert!(result.is_err()),
            }
            assert!(
                weak.upgrade().is_none(),
                "previous input still held after SQL finished"
            );
        }
        Ok(())
    }

    #[test]
    fn state_budget_counts_shared_batch_buffers_once() -> Result<()> {
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from_iter_values(0..1024)) as _,
        )])?;
        let mut memory = StateMemory::default();
        memory.observe(&batch.slice(0, 512), 8192)?;
        memory.observe(&batch.slice(512, 512), 8192)?;
        assert_eq!(memory.bytes, 8192);
        let different = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from_iter_values(0..1024)) as _,
        )])?;
        let error = memory.observe(&different, 8192).unwrap_err();
        assert_eq!(error.downcast::<StateLimit>()?.observed_bytes, 16_384);
        Ok(())
    }

    #[tokio::test]
    async fn aggregate_batch_folds_multiple_inputs_in_one_session() -> Result<()> {
        let mut config: Compute = serde_json::from_value(serde_json::json!({
            "sql": "SELECT key, total FROM input ORDER BY key",
            "window_ms": 60000,
            "incremental": {
                "partial_sql": "SELECT key, SUM(v) AS total FROM input GROUP BY key",
                "merge_sql": "SELECT key, SUM(total) AS total FROM input GROUP BY key"
            },
            "schema": {"fields": [
                {"name": "key", "data_type": "Utf8", "nullable": false, "dict_id": 0, "dict_is_ordered": false, "metadata": {}},
                {"name": "v", "data_type": "Int64", "nullable": false, "dict_id": 0, "dict_is_ordered": false, "metadata": {}}
            ]},
            "sink": {"type": "object", "prefix": "out"}
        }))?;
        let rt = runtime()?;
        let make_input = |rows: &[(&str, i64)]| -> Result<Inputs> {
            let keys = Arc::new(datafusion::arrow::array::StringArray::from(
                rows.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
            ));
            let vals = Arc::new(Int64Array::from(
                rows.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
            ));
            let batch = RecordBatch::try_from_iter([("key", keys as _), ("v", vals as _)])?;
            Ok(Inputs::single(batch.schema(), vec![batch]))
        };
        let encoded = aggregate_batch(
            rt.clone(),
            &config,
            vec![
                make_input(&[("a", 10), ("b", 2)])?,
                make_input(&[("a", 5), ("c", 7)])?,
                make_input(&[("b", 8)])?,
            ],
            None,
            1024 * 1024,
        )
        .await?;
        let (schema, batches) = crate::checkpoint::decode(encoded)?;
        let out = run(
            rt.clone(),
            Inputs::single(schema, batches),
            &[],
            &config.sql,
        )
        .await?;
        let lines: Vec<serde_json::Value> = std::str::from_utf8(&out)?
            .lines()
            .map(serde_json::from_str)
            .collect::<std::result::Result<_, _>>()?;
        assert_eq!(
            lines,
            vec![
                serde_json::json!({"key": "a", "total": 15}),
                serde_json::json!({"key": "b", "total": 10}),
                serde_json::json!({"key": "c", "total": 7}),
            ]
        );

        // A later batch can shrink the state, but the first batch still has its own budget.
        let spec = config
            .incremental
            .as_mut()
            .context("incremental test configuration")?;
        spec.partial_sql = "SELECT key, v AS total FROM input".into();
        spec.merge_sql =
            "SELECT key, total FROM input WHERE (SELECT MIN(total) FROM input) >= 0".into();
        let key = "x".repeat(6144);
        let error = aggregate_batch(
            rt,
            &config,
            vec![make_input(&[(&key, 1)])?, make_input(&[("stop", -1)])?],
            None,
            4096,
        )
        .await
        .expect_err("first checkpoint must exceed the encoded state budget");
        assert!(
            matches!(
                error.downcast_ref::<StateLimit>(),
                Some(StateLimit {
                    phase: StatePhase::Encode,
                    ..
                })
            ),
            "{error:#}"
        );
        Ok(())
    }
}
