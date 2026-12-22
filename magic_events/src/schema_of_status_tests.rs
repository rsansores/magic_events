//! The OpenAPI schemas of the answers (feature `utoipa`): named `Events…`,
//! every type and property described for a reader who knows nothing of the
//! crate, and each answer's JSON exactly what its schema says — every
//! property there and required, null only where the schema takes it, each
//! time a time.

use super::tests::everything;
use super::*;
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;
use time::macros::datetime;
use utoipa::openapi::{RefOr, Schema};
use utoipa::ToSchema;

/// The schemas `T` names, by name, as a document holds them.
fn schemas_of<T: ToSchema>() -> Map<String, Value> {
    let mut schemas: Vec<(String, RefOr<Schema>)> = vec![(T::name().into_owned(), T::schema())];
    T::schemas(&mut schemas);
    schemas
        .into_iter()
        .map(|(name, schema)| (name, serde_json::to_value(schema).unwrap()))
        .collect()
}

/// A status narrowed to fewer subjects, the broker away: every optional part
/// missing.
fn nothing() -> Status {
    let mut status = everything();
    status.outbox.oldest_pending_at = None;
    status.outbox.first_parked[0].last_error = None;
    status.relay.last_published_at = None;
    status.relay.last_error = None;
    status.relay.retry_after = None;
    status.outboxes = None;
    status.jetstream = None;
    status.consumers = None;
    status.published = None;
    status
}

fn recent() -> Recent {
    Recent {
        contract: CONTRACT,
        key: "live".to_owned(),
        filter: "shop_live.>".to_owned(),
        messages: vec![Message {
            sequence: 4,
            subject: "shop_live.orders.north.seen".to_owned(),
            time: datetime!(2027-01-15 10:30:00 UTC),
            headers: BTreeMap::from([("ce-type".to_owned(), "order.seen.v1".to_owned())]),
            body: r#"{"store":"north"}"#.to_owned(),
        }],
    }
}

/// What is wrong with a description, for a stranger reading the document
/// whose property names are `properties`: code — a Rust path, a link, an
/// implementation word, or a backticked identifier that is no property of
/// the document and no header (`ce-…`). A backticked value (a type as
/// `order.shipped.v1`, a day) is no identifier, and reads as one.
fn unfit(text: &str, properties: &BTreeSet<String>) -> Option<String> {
    if text.trim().is_empty() {
        return Some("is empty".to_owned());
    }
    if text.contains("::") || text.contains("](") {
        return Some("names the code".to_owned());
    }
    if ["serde", "utoipa", "rustdoc", "crate"]
        .iter()
        .any(|w| text.split(|c: char| !c.is_alphanumeric()).any(|x| x == *w))
    {
        return Some("names the implementation".to_owned());
    }
    text.split('`')
        .skip(1)
        .step_by(2)
        .find(|quoted| {
            quoted
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_')
                && !properties.contains(*quoted)
        })
        .map(|quoted| format!("names `{quoted}`, which is no property of the document"))
}

/// The schema `schema` is, its `$ref` followed.
fn resolved<'a>(schemas: &'a Map<String, Value>, schema: &'a Value) -> &'a Value {
    match schema["$ref"].as_str() {
        Some(reference) => {
            let name = reference.strip_prefix("#/components/schemas/").unwrap();
            schemas
                .get(name)
                .unwrap_or_else(|| panic!("{name} is named and not there"))
        }
        None => schema,
    }
}

/// The alternatives `schema` takes: its `oneOf`'s, or itself.
fn alternatives(schema: &Value) -> Vec<&Value> {
    match schema["oneOf"].as_array() {
        Some(parts) => parts.iter().collect(),
        None => vec![schema],
    }
}

fn takes_null(schema: &Value) -> bool {
    alternatives(schema).iter().any(|a| is(a, "null"))
}

/// Whether `schema` is of the JSON type `ty`, alone or beside null.
fn is(schema: &Value, ty: &str) -> bool {
    schema["type"] == ty
        || schema["type"]
            .as_array()
            .is_some_and(|types| types.contains(&json!(ty)))
}

/// Everything wrong with `value` as `schema`, at `at`.
fn breaches(
    schemas: &Map<String, Value>,
    at: &str,
    schema: &Value,
    value: &Value,
    out: &mut Vec<String>,
) {
    if value.is_null() {
        if !takes_null(schema) {
            out.push(format!("{at} is null, and its schema takes no null"));
        }
        return;
    }
    let schema = alternatives(schema)
        .into_iter()
        .find(|a| a["type"] != "null")
        .map(|a| resolved(schemas, a))
        .unwrap();
    match value {
        Value::Object(fields) if schema.get("properties").is_some() => {
            let properties = schema["properties"].as_object().unwrap();
            let required: BTreeSet<&str> = schema["required"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            let sent: BTreeSet<&str> = fields.keys().map(String::as_str).collect();
            let declared: BTreeSet<&str> = properties.keys().map(String::as_str).collect();
            if sent != declared {
                out.push(format!(
                    "{at} sends {sent:?}, and its schema declares {declared:?}"
                ));
            }
            if required != sent {
                out.push(format!(
                    "{at} sends {sent:?} always, and its schema requires {required:?}"
                ));
            }
            for (name, field) in fields {
                if let Some(property) = properties.get(name) {
                    breaches(schemas, &format!("{at}.{name}"), property, field, out);
                }
            }
        }
        Value::Object(fields) => {
            let each = &schema["additionalProperties"];
            for (name, field) in fields {
                breaches(schemas, &format!("{at}[{name}]"), each, field, out);
            }
        }
        Value::Array(items) => {
            for (i, item) in items.iter().enumerate() {
                breaches(schemas, &format!("{at}[{i}]"), &schema["items"], item, out);
            }
        }
        Value::String(text) => {
            let parsed = match schema["format"].as_str() {
                Some("date-time") => {
                    OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339)
                        .is_ok()
                }
                Some("date") => Date::parse(
                    text,
                    time::macros::format_description!("[year]-[month]-[day]"),
                )
                .is_ok(),
                Some("uuid") => Uuid::parse_str(text).is_ok(),
                _ => true,
            };
            if !is(schema, "string") || !parsed {
                out.push(format!("{at} is {value}, and its schema {schema}"));
            }
        }
        Value::Number(n) => {
            let integer = is(schema, "integer") && (n.is_i64() || n.is_u64());
            let unsigned = schema["minimum"].as_f64() != Some(0.0) || n.is_u64();
            if !integer || !unsigned {
                out.push(format!("{at} is {value}, and its schema {schema}"));
            }
        }
        Value::Bool(_) => {
            if !is(schema, "boolean") {
                out.push(format!("{at} is {value}, and its schema {schema}"));
            }
        }
        Value::Null => unreachable!(),
    }
}

#[test]
fn every_answer_is_its_schema_and_each_schema_is_described_for_a_stranger() {
    let status = schemas_of::<Status>();
    let recent_schemas = schemas_of::<Recent>();
    let names: BTreeSet<&str> = status
        .keys()
        .chain(recent_schemas.keys())
        .map(String::as_str)
        .collect();
    assert_eq!(
        names,
        BTreeSet::from([
            "EventsConsumer",
            "EventsJetStream",
            "EventsMessage",
            "EventsOutbox",
            "EventsParked",
            "EventsPublished",
            "EventsRecent",
            "EventsRelay",
            "EventsStatus",
            "EventsStreamOutbox",
            "EventsSubjectCount",
        ])
    );

    let properties: BTreeSet<String> = status
        .values()
        .chain(recent_schemas.values())
        .flat_map(|schema| schema["properties"].as_object().unwrap().keys().cloned())
        .collect();
    let unfit =
        |text: Option<&str>| text.map_or(Some("has none".to_owned()), |t| unfit(t, &properties));
    let mut out = Vec::new();
    for (name, schema) in status.iter().chain(&recent_schemas) {
        if let Some(problem) = unfit(schema["description"].as_str()) {
            out.push(format!("{name}'s description {problem}"));
        }
        for (field, property) in schema["properties"].as_object().unwrap() {
            // A property that is only a type of the document reads as that
            // type's description.
            let described = property["description"].as_str().or_else(|| {
                alternatives(property)
                    .into_iter()
                    .find(|a| a.get("$ref").is_some())
                    .and_then(|a| resolved(&status, a)["description"].as_str())
            });
            if let Some(problem) = unfit(described) {
                out.push(format!("{name}.{field}'s description {problem}"));
            }
        }
    }

    for (what, value, schemas, root) in [
        (
            "everything",
            serde_json::to_value(everything()).unwrap(),
            &status,
            "EventsStatus",
        ),
        (
            "nothing",
            serde_json::to_value(nothing()).unwrap(),
            &status,
            "EventsStatus",
        ),
        (
            "redacted",
            serde_json::to_value(everything().redacted()).unwrap(),
            &status,
            "EventsStatus",
        ),
        (
            "recent",
            serde_json::to_value(recent()).unwrap(),
            &recent_schemas,
            "EventsRecent",
        ),
    ] {
        breaches(schemas, what, &schemas[root], &value, &mut out);
    }
    assert!(out.is_empty(), "{out:#?}");
}

/// Each time a time, each count unsigned, the event's id a UUID, the day a
/// date: what a client generator makes of each.
#[test]
fn the_formats_are_said() {
    let schemas = schemas_of::<Status>();
    let at = |schema: &str, field: &str| schemas[schema]["properties"][field].clone();
    assert_eq!(at("EventsStatus", "at")["format"], "date-time");
    assert_eq!(at("EventsParked", "event_id")["format"], "uuid");
    assert_eq!(at("EventsPublished", "day")["format"], "date");
    assert_eq!(at("EventsOutbox", "pending")["minimum"], 0);
    assert!(takes_null(&at("EventsRelay", "retry_after")));
    assert_eq!(
        alternatives(&at("EventsRelay", "retry_after"))
            .iter()
            .find_map(|a| a["format"].as_str()),
        Some("date-time")
    );
}

/// The check above sees code a stranger cannot read, and lets through the
/// document's own names, headers and values.
#[test]
fn a_description_that_names_code_is_unfit() {
    let properties = BTreeSet::from(["broker_error".to_owned()]);
    for code in [
        "What `Events::status` answers.",
        "As [`Status`](crate::Status) says.",
        "The contract: `CONTRACT`.",
        "`None` when it could not be read.",
        "What `unpark` takes.",
        "As serde writes it.",
    ] {
        assert!(unfit(code, &properties).is_some(), "{code}");
    }
    for fit in [
        "Why, when `broker_error` says so.",
        "Its `ce-type`, as `order.shipped.v1`.",
        "The day, as `2027-01-15`.",
    ] {
        assert_eq!(unfit(fit, &properties), None, "{fit}");
    }
}
