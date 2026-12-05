use std::{collections::BTreeMap, fmt};

use axum::{
    Json,
    response::{IntoResponse, Response},
};
use control_plane::Pipeline;
use serde::{
    Deserialize, Deserializer,
    de::{Error, MapAccess, Visitor},
};
use serde_json::value::{RawValue, to_raw_value};

use super::{ApiError, ApiResult};

pub(super) fn parse(body: &RawValue) -> Result<(Pipeline, Option<String>), Response> {
    let sql_error = match Json::<Pipeline>::from_bytes(body.get().as_bytes()) {
        Ok(Json(pipeline)) => return Ok((pipeline, None)),
        Err(error) => error,
    };
    let parts = || {
        let Object(fields) = serde_json::from_str(body.get()).ok()?;
        let Object(mut options) = serde_json::from_str(fields.get("compute")?.get()).ok()?;
        let source = options.remove("dql")?;
        Some((fields, options, source))
    };
    let (fields, options, source) = parts().ok_or_else(|| sql_error.into_response())?;
    parse_dql_pipeline(fields, options, &source).map_err(IntoResponse::into_response)
}

fn parse_dql_pipeline(
    mut fields: BTreeMap<String, Box<RawValue>>,
    mut options: BTreeMap<String, Box<RawValue>>,
    source: &RawValue,
) -> ApiResult<(Pipeline, Option<String>)> {
    if options.contains_key("sql") {
        return Err(ApiError::invalid(
            "choose either compute.sql or compute.dql",
        ));
    }
    let source: String = serde_json::from_str(source.get())
        .map_err(|_| ApiError::invalid("compute.dql must be a string"))?;
    // The configuration validator fills this slot after binding DQL to the Arrow schema.
    options.insert(
        "sql".into(),
        to_raw_value(&"").map_err(|err| ApiError::unavailable(err.into()))?,
    );
    fields.insert(
        "compute".into(),
        to_raw_value(&options).map_err(|err| ApiError::unavailable(err.into()))?,
    );

    // Persist the existing SQL configuration type. Only this ingress path knows about DQL.
    let canonical = to_raw_value(&fields).map_err(|err| ApiError::unavailable(err.into()))?;
    let pipeline: Pipeline = serde_json::from_str(canonical.get())
        .map_err(|err| ApiError::invalid(format!("invalid DQL pipeline: {err}")))?;
    let compute = pipeline.compute.as_ref().expect("DQL compute object");
    if compute.incremental.is_some() || !compute.inputs.is_empty() || !compute.stages.is_empty() {
        return Err(ApiError::invalid(
            "compute.dql supports one input without SQL stages or incremental aggregation",
        ));
    }
    Ok((pipeline, Some(source)))
}

// Retain nested JSON verbatim so the canonical model still validates all its fields.
// Do not collapse duplicate keys when translating the two enclosing objects.
struct Object(BTreeMap<String, Box<RawValue>>);

impl<'de> Deserialize<'de> for Object {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor;
        impl<'de> Visitor<'de> for ObjectVisitor {
            type Value = Object;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object with unique keys")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Object, A::Error> {
                let mut fields = BTreeMap::new();
                while let Some((key, value)) = map.next_entry::<String, Box<RawValue>>()? {
                    if fields.insert(key, value).is_some() {
                        return Err(A::Error::custom("duplicate object key"));
                    }
                }
                Ok(Object(fields))
            }
        }
        deserializer.deserialize_map(ObjectVisitor)
    }
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;

    use super::*;

    #[test]
    fn rejects_duplicate_fields_in_either_configuration_format() -> anyhow::Result<()> {
        for body in [
            r#"{"shards":1,"parallelism":1,"compute":{"schema":{},"sink":{"type":"object","prefix":"compute"},"sql":"SELECT 1","sql":"SELECT 2"}}"#,
            r#"{"shards":1,"parallelism":1,"compute":{"schema":{},"sink":{"type":"object","prefix":"compute"},"dql":"L::logs:(count(*))","dql":"L::logs:(max(value))"}}"#,
            r#"{"shards":1,"parallelism":1,"compute":{"schema":{},"sink":{"type":"object","type":"http","prefix":"compute"},"dql":"L::logs:(count(*))"}}"#,
        ] {
            let raw: Box<RawValue> = serde_json::from_str(body)?;
            let result = parse(&raw).unwrap_err();
            assert!(result.status().is_client_error());
        }
        let raw: Box<RawValue> =
            serde_json::from_str(r#"{"shards":1,"parallelism":1,"compute":{"sql":false}}"#)?;
        assert_eq!(
            parse(&raw).unwrap_err().status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        Ok(())
    }
}
