use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::io::{BufRead, BufReader, Read, Write};
use std::sync::Arc;

use serde::de::{DeserializeOwned, Error, MapAccess, Visitor, value::MapAccessDeserializer};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::Compute;

const MAGIC: &[u8] = b"RFLXSNAP2\n";

enum EncodePlans {
    Snapshot(HashMap<usize, u64>),
    Table(HashMap<usize, u64>),
}

enum DecodePlans {
    Table(Arc<[Arc<Compute>]>),
    Compact(Vec<Arc<Compute>>),
    Legacy(HashMap<Vec<u8>, Arc<Compute>>),
}

thread_local! {
    static ENCODE: RefCell<Option<EncodePlans>> = const { RefCell::new(None) };
    static DECODE: RefCell<Option<DecodePlans>> = const { RefCell::new(None) };
}

struct Encoding;
impl Drop for Encoding {
    fn drop(&mut self) {
        ENCODE.with(|slot| *slot.borrow_mut() = None);
    }
}

struct Decoding;
impl Drop for Decoding {
    fn drop(&mut self) {
        DECODE.with(|slot| *slot.borrow_mut() = None);
    }
}

pub(crate) fn write(mut output: impl Write, value: &impl Serialize) -> anyhow::Result<()> {
    ENCODE.with(|slot| *slot.borrow_mut() = Some(EncodePlans::Snapshot(HashMap::new())));
    let _scope = Encoding;
    output.write_all(MAGIC)?;
    serde_json::to_writer(&mut output, value)?;
    output.flush()?;
    Ok(())
}

/// Decode an in-memory snapshot slice directly without allocating an intermediate BufReader.
pub(crate) fn read<T: DeserializeOwned>(bytes: &[u8]) -> anyhow::Result<T> {
    let (body, mode) = match bytes.strip_prefix(MAGIC) {
        Some(rest) => (rest, DecodePlans::Compact(Vec::new())),
        None => (bytes, DecodePlans::Legacy(HashMap::new())),
    };
    DECODE.with(|slot| *slot.borrow_mut() = Some(mode));
    let _scope = Decoding;
    Ok(serde_json::from_slice(body)?)
}

/// Decode a streaming snapshot from disk/zstd without buffering the entire uncompressed document.
pub(crate) fn read_reader<T: DeserializeOwned>(input: impl Read) -> anyhow::Result<T> {
    let mut input = BufReader::with_capacity(64 * 1024, input);
    let mode = if input.fill_buf()?.starts_with(MAGIC) {
        input.consume(MAGIC.len());
        DecodePlans::Compact(Vec::new())
    } else {
        DecodePlans::Legacy(HashMap::new())
    };
    DECODE.with(|slot| *slot.borrow_mut() = Some(mode));
    let _scope = Decoding;
    Ok(serde_json::from_reader(input)?)
}

pub(crate) fn encode_with_table<T>(indices: HashMap<usize, u64>, encode: impl FnOnce() -> T) -> T {
    ENCODE.with(|slot| *slot.borrow_mut() = Some(EncodePlans::Table(indices)));
    let _scope = Encoding;
    encode()
}

pub(crate) fn decode_manifest<T>(
    plans: Option<Arc<[Arc<Compute>]>>,
    decode: impl FnOnce() -> T,
) -> T {
    let mode = match plans {
        Some(table) => DecodePlans::Table(table),
        None => DecodePlans::Legacy(HashMap::new()),
    };
    DECODE.with(|slot| *slot.borrow_mut() = Some(mode));
    let _scope = Decoding;
    decode()
}

struct PlanVisitor;
impl<'de> Visitor<'de> for PlanVisitor {
    type Value = Arc<Compute>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a compute definition or a previous snapshot plan index")
    }

    fn visit_u64<E: Error>(self, id: u64) -> Result<Self::Value, E> {
        DECODE
            .with(|slot| match slot.borrow().as_ref() {
                Some(DecodePlans::Compact(plans)) => usize::try_from(id)
                    .ok()
                    .and_then(|id| plans.get(id))
                    .cloned(),
                Some(DecodePlans::Table(plans)) => usize::try_from(id)
                    .ok()
                    .and_then(|id| plans.get(id))
                    .cloned(),
                _ => None,
            })
            .ok_or_else(|| E::custom(format!("unknown snapshot compute plan {id}")))
    }

    fn visit_map<M: MapAccess<'de>>(self, fields: M) -> Result<Self::Value, M::Error> {
        let plan = Arc::new(Compute::deserialize(MapAccessDeserializer::new(fields))?);
        DECODE.with(|slot| match slot.borrow_mut().as_mut() {
            Some(DecodePlans::Table(_)) => Err(M::Error::custom("expected a manifest plan index")),
            Some(DecodePlans::Legacy(shared)) => {
                let key = serde_json::to_vec(&plan).map_err(M::Error::custom)?;
                Ok(shared.entry(key).or_insert(plan).clone())
            }
            Some(DecodePlans::Compact(plans)) => {
                plans.push(plan.clone());
                Ok(plan)
            }
            None => Ok(plan),
        })
    }
}

pub(crate) fn serialize<S: Serializer>(
    plan: &Arc<Compute>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let address = Arc::as_ptr(plan) as usize;
    let id = ENCODE.with(|slot| match slot.borrow_mut().as_mut() {
        None => Ok(None),
        Some(EncodePlans::Table(plans)) => {
            plans.get(&address).copied().map(Some).ok_or_else(|| {
                <S::Error as serde::ser::Error>::custom("plan absent from manifest table")
            })
        }
        Some(EncodePlans::Snapshot(plans)) => {
            let next = plans.len() as u64;
            match plans.entry(address) {
                std::collections::hash_map::Entry::Occupied(entry) => Ok(Some(*entry.get())),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(next);
                    Ok(None)
                }
            }
        }
    })?;
    match id {
        Some(id) => serializer.serialize_u64(id),
        None => plan.serialize(serializer),
    }
}

pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Arc<Compute>, D::Error> {
    deserializer.deserialize_any(PlanVisitor)
}

pub(crate) mod optional {
    use super::*;

    #[derive(Deserialize)]
    #[serde(transparent)]
    struct Plan(#[serde(deserialize_with = "super::deserialize")] Arc<Compute>);

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Arc<Compute>>, D::Error> {
        Option::<Plan>::deserialize(deserializer).map(|plan| plan.map(|plan| plan.0))
    }

    pub(crate) fn serialize<S: Serializer>(
        plan: &Option<Arc<Compute>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match plan {
            Some(plan) => super::serialize(plan, serializer),
            None => serializer.serialize_none(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Sink;

    #[derive(Serialize, Deserialize)]
    struct Input {
        #[serde(with = "super")]
        plan: Arc<Compute>,
        #[serde(with = "optional")]
        previous: Option<Arc<Compute>>,
    }

    #[test]
    fn references_restore_shared_plans_and_legacy_json_keeps_its_bytes() -> anyhow::Result<()> {
        let plan = Arc::new(Compute {
            sink: Sink::Object {
                prefix: "results".to_owned(),
            },
            sql: "SELECT * FROM input".to_owned(),
            schema: serde_json::json!({"description": "field".repeat(4096)}),
            window_ms: None,
            event_time: false,
            global_window: false,
            stages: Vec::new(),
            inputs: Default::default(),
            incremental: None,
        });
        let first = Input {
            plan: plan.clone(),
            previous: Some(plan),
        };
        let legacy = serde_json::to_vec(&first)?;
        let mut compact = Vec::new();
        write(&mut compact, &first)?;
        assert!(compact.len() < legacy.len() * 3 / 4);
        for snapshot in [&legacy, &compact] {
            let restored: Input = read(snapshot)?;
            assert!(Arc::ptr_eq(
                &restored.plan,
                restored.previous.as_ref().unwrap()
            ));
            assert_eq!(serde_json::to_vec(&restored)?, legacy);
        }
        let invalid = [MAGIC, br#"{"plan":9,"previous":null}"#].concat();
        assert!(read::<Input>(&invalid).is_err());
        assert_eq!(serde_json::to_vec(&first)?, legacy);
        Ok(())
    }
}
