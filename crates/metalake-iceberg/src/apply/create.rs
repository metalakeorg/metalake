//! Translates a table's Iceberg definition to the protocol's (REST-7): the schema tree to field rows, and the spec and sort
//! order to their catalog shape. `project::metadata::schema` is the inverse, and is what the tests hold this to.

use std::collections::{BTreeMap, HashMap};

use metalake::{Ref, Table};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use super::update::{Creation, check_property};
use super::{ApplyError, Refused};
use crate::project::metadata::ICEBERG_METADATA;
use crate::state::State;
use crate::wire::commit::CreateTableRequest;

/// Where a partition field's ids start when a table has none: Iceberg's convention.
const NO_PARTITION_FIELD: i64 = 999;
const FIRST_PARTITION_FIELD: i64 = 1000;

fn invalid(condition: impl Into<metalake_errors::Error>) -> Refused {
    Refused::new(condition)
}

fn number(value: &Value, what: &str) -> Result<i64, Refused> {
    value.as_i64().ok_or_else(|| {
        invalid(
            metalake_errors::IcebergRequestInvalid::new()
                .part("schema")
                .field(what)
                .missing_part(),
        )
    })
}

/// One field and its descendants, as rows, which is what a list's element and a map's key and value are too.
fn push_field(
    rows: &mut Vec<Value>,
    parent: Option<i64>,
    position: usize,
    (id, name, required): (i64, &str, bool),
    field_type: &Value,
) -> Result<(), Refused> {
    let kind = match field_type {
        Value::String(name) => name.as_str(),
        Value::Object(_) => field_type["type"].as_str().unwrap_or_default(),
        _ => "",
    };
    if kind.is_empty() {
        return Err(invalid(
            metalake_errors::IcebergRequestInvalid::new()
                .part("type")
                .field(name)
                .missing_part(),
        ));
    }
    rows.push(
        json!({"field_id": id, "new": true, "parent_field_id": parent, "position": position, "name": name,
                     "type": kind, "required": required}),
    );
    match kind {
        "struct" => push_fields(rows, Some(id), &field_type["fields"]),
        "list" => {
            let element = number(&field_type["element-id"], "element-id")?;
            let required = field_type["element-required"].as_bool().unwrap_or(false);
            push_field(
                rows,
                Some(id),
                1,
                (element, "element", required),
                &field_type["element"],
            )
        }
        "map" => {
            let key = number(&field_type["key-id"], "key-id")?;
            let value = number(&field_type["value-id"], "value-id")?;
            let required = field_type["value-required"].as_bool().unwrap_or(false);
            push_field(rows, Some(id), 1, (key, "key", true), &field_type["key"])?;
            push_field(rows, Some(id), 2, (value, "value", required), &field_type["value"])
        }
        _ => Ok(()),
    }
}

fn push_fields(rows: &mut Vec<Value>, parent: Option<i64>, fields: &Value) -> Result<(), Refused> {
    let fields = fields.as_array().ok_or_else(|| {
        invalid(
            metalake_errors::IcebergRequestInvalid::new()
                .part("fields")
                .missing_part(),
        )
    })?;
    for (at, field) in fields.iter().enumerate() {
        let name = field["name"].as_str().ok_or_else(|| {
            invalid(
                metalake_errors::IcebergRequestInvalid::new()
                    .part("name")
                    .missing_part(),
            )
        })?;
        let required = field["required"].as_bool().unwrap_or(false);
        let id = number(&field["id"], "id")?;
        push_field(rows, parent, at + 1, (id, name, required), &field["type"])?;
        let row = rows.iter_mut().find(|row| row["field_id"] == id).expect("just pushed");
        for (key, from) in [
            ("doc", "doc"),
            ("initial_default", "initial-default"),
            ("write_default", "write-default"),
        ] {
            if !field[from].is_null() {
                row[key] = field[from].clone();
            }
        }
    }
    Ok(())
}

/// Gives every field of a struct its id, and only then those below, as Iceberg does.
fn renumber_struct(parent: &mut Value, next: &mut i64, new_ids: &mut HashMap<i64, i64>) {
    let Some(fields) = parent["fields"].as_array_mut() else {
        return;
    };
    for field in fields.iter_mut() {
        if let Some(old) = field["id"].as_i64() {
            new_ids.insert(old, *next);
            field["id"] = json!(*next);
            *next += 1;
        }
    }
    for field in fields.iter_mut() {
        renumber_type(&mut field["type"], next, new_ids);
    }
}

fn renumber_type(field_type: &mut Value, next: &mut i64, new_ids: &mut HashMap<i64, i64>) {
    let Value::Object(_) = field_type else { return };
    let mut assign = |key: &str, next: &mut i64| {
        if let Some(old) = field_type[key].as_i64() {
            new_ids.insert(old, *next);
            field_type[key] = json!(*next);
            *next += 1;
        }
    };
    assign("element-id", next);
    assign("key-id", next);
    assign("value-id", next);
    match field_type["type"].as_str() {
        Some("struct") => renumber_struct(field_type, next, new_ids),
        Some("list") => renumber_type(&mut field_type["element"], next, new_ids),
        Some("map") => {
            renumber_type(&mut field_type["key"], next, new_ids);
            renumber_type(&mut field_type["value"], next, new_ids);
        }
        _ => {}
    }
}

/// Assigns a table's ids from 1, as an Iceberg catalog does on `createTable`: what a client sends is only a shape, and it
/// takes the ids from the answer. Spark, for one, numbers from 0, which TYP-2 refuses.
fn assign_fresh_ids(creation: &mut Creation) -> Result<(), Refused> {
    let mut new_ids = HashMap::new();
    let mut next = 1;
    renumber_struct(&mut creation.schema, &mut next, &mut new_ids);
    let source = |field: &Value| {
        let old = field["source-id"].as_i64().unwrap_or(-1);
        let unknown = || {
            invalid(
                metalake_errors::IcebergRequestInvalid::new()
                    .part("field")
                    .field(old.to_string())
                    .not_found(),
            )
        };
        new_ids.get(&old).copied().ok_or_else(unknown)
    };
    if let Some(fields) = creation.spec["fields"].as_array_mut() {
        for (at, field) in fields.iter_mut().enumerate() {
            field["source-id"] = json!(source(field)?);
            field["field-id"] = json!(FIRST_PARTITION_FIELD + at as i64);
        }
    }
    if let Some(fields) = creation.sort_order.as_mut().and_then(|o| o["fields"].as_array_mut()) {
        for field in fields {
            field["source-id"] = json!(source(field)?);
        }
    }
    Ok(())
}

/// A schema as field rows, with the ids it carries, which CMT-9 takes as a created table's.
pub fn field_rows(schema: &Value) -> Result<Vec<Value>, Refused> {
    let identified = schema["identifier-field-ids"]
        .as_array()
        .is_some_and(|ids| !ids.is_empty());
    if identified {
        return Err(invalid(
            metalake_errors::IcebergRequestInvalid::new()
                .feature("identifier-fields")
                .unsupported(),
        ));
    }
    let rows = schema_rows(schema)?;
    if rows
        .iter()
        .any(|row| row.get("initial_default").is_some() || row.get("write_default").is_some())
    {
        return Err(invalid(
            metalake_errors::IcebergRequestInvalid::new()
                .feature("default-values")
                .format_version("2")
                .unsupported(),
        ));
    }
    Ok(rows)
}

/// A schema as field rows, with the ids, docs and defaults it carries.
pub fn schema_rows(schema: &Value) -> Result<Vec<Value>, Refused> {
    let mut rows = Vec::new();
    push_fields(&mut rows, None, &schema["fields"])?;
    Ok(rows)
}

fn partition_fields(spec: &Value) -> Result<Vec<Value>, Refused> {
    if spec["spec-id"].as_i64().unwrap_or(0) != 0 {
        return Err(invalid(
            metalake_errors::IcebergRequestInvalid::new()
                .feature("initial-partition-spec")
                .partition_spec(0)
                .unsupported(),
        ));
    }
    let fields = spec["fields"].as_array().map_or(&[][..], Vec::as_slice);
    Ok(fields
        .iter()
        .map(|f| {
            json!({"source_ids": [f["source-id"]], "field_id": f["field-id"], "name": f["name"],
                   "transform": f["transform"]})
        })
        .collect())
}

fn sort_fields(order: &Value) -> Vec<Value> {
    let fields = order["fields"].as_array().map_or(&[][..], Vec::as_slice);
    fields
        .iter()
        .map(|f| {
            json!({"source_ids": [f["source-id"]], "transform": f["transform"], "direction": f["direction"],
                   "null_order": f["null-order"]})
        })
        .collect()
}

/// Property changes in the protocol's shape, a removal being a null. `format-version` is the server's to serve, so it is
/// checked and not stored.
pub(super) fn properties(given: &BTreeMap<String, Option<String>>) -> Result<Map<String, Value>, Refused> {
    let mut kept = Map::new();
    for (key, value) in given {
        let Some(value) = value else {
            kept.insert(key.clone(), Value::Null);
            continue;
        };
        if key == "format-version" {
            if value != "2" {
                return Err(invalid(
                    metalake_errors::IcebergRequestInvalid::new()
                        .feature("format-version")
                        .format_version("2")
                        .unsupported(),
                ));
            }
            continue;
        }
        check_property(key, value)?;
        kept.insert(key.clone(), json!(value));
    }
    Ok(kept)
}

/// What the protocol commits to create the table `name` of `namespace`.
pub fn definition(
    namespace: &[&str],
    name: &str,
    creation: &Creation,
    given: &BTreeMap<String, Option<String>>,
) -> Result<Value, Refused> {
    let mut definition = json!({
        "create": {"namespace": namespace, "name": name, "location": creation.location},
        "fields": field_rows(&creation.schema)?,
    });
    let spec = partition_fields(&creation.spec)?;
    if !spec.is_empty() {
        definition["partition_spec"] = Value::Array(spec);
    }
    let order = creation.sort_order.as_ref().map_or_else(Vec::new, sort_fields);
    if !order.is_empty() {
        definition["sort_order"] = Value::Array(order);
    }
    let mut kept = properties(given)?;
    kept.retain(|_, value| !value.is_null());
    if !kept.is_empty() {
        definition["properties"] = Value::Object(kept);
    }
    Ok(definition)
}

/// A definition about to be committed, in the shape of `describe` after its commit.
pub fn described(definition: &Value) -> Value {
    let fields = definition["fields"].as_array().map_or(&[][..], Vec::as_slice);
    let last = |rows: &[Value], key: &str| rows.iter().filter_map(|r| r[key].as_i64()).max();
    let spec = definition["partition_spec"].as_array().map_or(&[][..], Vec::as_slice);
    let mut sort_orders = Map::new();
    if !definition["sort_order"].is_null() {
        sort_orders.insert("1".to_string(), definition["sort_order"].clone());
    }
    json!({
        "location": definition["create"]["location"],
        "fields": fields,
        "last_field_id": last(fields, "field_id").unwrap_or(0),
        "last_partition_field_id": last(spec, "field_id").unwrap_or(NO_PARTITION_FIELD),
        "spec_id": 0,
        "specs": {"0": spec},
        "sort_order_id": i32::from(!sort_orders.is_empty()),
        "sort_orders": sort_orders,
        "properties": definition["properties"].as_object().cloned().unwrap_or_default(),
    })
}

/// What a `createTable` asks.
#[derive(Debug)]
pub struct Requested {
    pub table_id: Uuid,
    pub definition: Value,
    pub stage: bool,
}

/// A request as a definition, with a new id, and a location unless the client gave one.
pub fn requested(state: &State, namespace: &[&str], request: CreateTableRequest) -> Result<Requested, ApplyError> {
    let table_id = Uuid::new_v4();
    let location = match request.location {
        Some(location) => location,
        None => state.catalog().default_location(namespace, &request.name, table_id)?,
    };
    if state.storage()?.path(&location).is_err() {
        return Err(invalid(metalake_errors::WarehousePathMismatch::new(
            location.to_string(),
            state.catalog().warehouse().unwrap_or_default(),
        )));
    }
    let mut creation = Creation {
        table_id: table_id.to_string(),
        schema: request.schema,
        spec: request
            .partition_spec
            .unwrap_or_else(|| json!({"spec-id": 0, "fields": []})),
        sort_order: request.write_order,
        location,
    };
    assign_fresh_ids(&mut creation)?;
    let given = request.properties.into_iter().map(|(k, v)| (k, Some(v))).collect();
    let definition = definition(namespace, &request.name, &creation, &given)?;
    Ok(Requested {
        table_id,
        definition,
        stage: request.stage_create,
    })
}

/// Commits a `createTable` that is not staged, on `main`, the ref the client is connected to.
pub async fn create(
    state: &State,
    main: &Ref,
    namespace: &[&str],
    name: &str,
    new: Requested,
) -> Result<Table, ApplyError> {
    super::writable(main)?;
    let marks = new.definition["properties"].get(ICEBERG_METADATA).is_some();
    let transaction = main
        .transaction()
        .define(new.table_id, new.definition)
        .author("iceberg");
    transaction.commit().await?;
    if marks {
        state.wake_materializer();
    }
    main.table(namespace, name).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::project::metadata::schema;

    fn nested() -> Value {
        json!({"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "k", "required": true, "type": "long"},
            {"id": 2, "name": "s", "required": false, "doc": "a struct", "type": {"type": "struct", "fields": [
                {"id": 3, "name": "x", "required": true, "type": "decimal(10,2)"},
                {"id": 4, "name": "y", "required": false, "type": "fixed[16]"}]}},
            {"id": 5, "name": "tags", "required": false, "type": {"type": "list", "element-id": 6,
                "element-required": true, "element": "string"}},
            {"id": 7, "name": "m", "required": false, "type": {"type": "map", "key-id": 8, "key": "string",
                "value-id": 9, "value-required": false, "value": {"type": "list", "element-id": 10,
                    "element-required": false, "element": "timestamptz"}}}]})
    }

    fn refused(answer: Result<impl std::fmt::Debug, Refused>, says: &str) {
        match answer {
            Err(e) => {
                let message = e.condition().message();
                assert!(message.contains(says), "{message}")
            }
            other => panic!("{other:?}"),
        }
    }

    fn creation(schema: Value, spec: Value, sort_order: Option<Value>) -> Creation {
        Creation {
            table_id: "t".into(),
            schema,
            spec,
            sort_order,
            location: "memory:///t".into(),
        }
    }

    #[test]
    fn typ6_schema_round_trip() {
        let rows = field_rows(&nested()).unwrap();
        assert_eq!(schema(0, &Value::Array(rows)), nested());
    }

    #[test]
    fn rest7_fresh_ids() {
        let schema = json!({"type": "struct", "fields": [
            {"id": 0, "name": "k", "required": false, "type": "long"},
            {"id": 1, "name": "s", "required": false, "type": {"type": "struct", "fields": [
                {"id": 2, "name": "x", "required": false, "type": "int"}]}},
            {"id": 3, "name": "m", "required": false, "type": {"type": "map", "key-id": 4, "key": "string",
                "value-id": 5, "value-required": false, "value": "int"}},
            {"id": 6, "name": "t", "required": false, "type": "long"}]});
        let spec =
            json!({"spec-id": 0, "fields": [{"source-id": 6, "field-id": 7, "name": "t_b", "transform": "day"}]});
        let order = json!({"order-id": 1, "fields": [{"source-id": 0, "transform": "identity"}]});
        let mut new = creation(schema, spec, Some(order));
        assign_fresh_ids(&mut new).unwrap();
        let ids = |rows: Vec<Value>| rows.iter().map(|r| r["field_id"].as_i64().unwrap()).collect::<Vec<_>>();
        assert_eq!(ids(field_rows(&new.schema).unwrap()), [1, 2, 5, 3, 6, 7, 4]);
        assert_eq!(new.schema["fields"][3]["name"], "t");
        assert_eq!(new.schema["fields"][3]["id"], 4);
        assert_eq!(new.spec["fields"][0]["source-id"], 4);
        assert_eq!(new.spec["fields"][0]["field-id"], 1000);
        assert_eq!(new.sort_order.as_ref().unwrap()["fields"][0]["source-id"], 1);
    }

    #[test]
    fn partition_over_unknown_field_refused() {
        let spec =
            json!({"spec-id": 0, "fields": [{"source-id": 99, "field-id": 1000, "name": "x", "transform": "day"}]});
        refused(assign_fresh_ids(&mut creation(nested(), spec, None)), "field 99");
    }

    #[test]
    fn map_key_required() {
        let rows = field_rows(&nested()).unwrap();
        let key = rows.iter().find(|r| r["name"] == "key").unwrap();
        assert_eq!((&key["required"], &key["parent_field_id"]), (&json!(true), &json!(7)));
    }

    #[test]
    fn identifier_fields_refused() {
        let mut identified = nested();
        identified["identifier-field-ids"] = json!([1]);
        refused(field_rows(&identified), "identifier");
        identified["identifier-field-ids"] = json!([]);
        assert!(field_rows(&identified).is_ok());
    }

    #[test]
    fn field_defaults_refused() {
        let with_default = json!({"fields": [{"id": 1, "name": "k", "required": false, "type": "int",
                                              "write-default": 3}]});
        refused(field_rows(&with_default), "format version 2");
    }

    #[test]
    fn rest7_definition() {
        let spec = json!({"spec-id": 0, "fields": [{"source-id": 1, "field-id": 1000, "name": "k_b",
                                                    "transform": "bucket[4]"}]});
        let order = json!({"order-id": 1, "fields": [{"source-id": 1, "transform": "identity", "direction": "asc",
                                                      "null-order": "nulls-first"}]});
        let given = BTreeMap::from([
            ("a".to_string(), Some("1".to_string())),
            ("format-version".to_string(), Some("2".to_string())),
        ]);
        let definition = definition(&["db"], "t", &creation(nested(), spec, Some(order)), &given).unwrap();
        assert_eq!(definition["create"]["namespace"], json!(["db"]));
        assert_eq!(definition["partition_spec"][0]["source_ids"], json!([1]));
        assert_eq!(definition["sort_order"][0]["null_order"], "nulls-first");
        assert_eq!(definition["properties"], json!({"a": "1"}));
        let described = described(&definition);
        assert_eq!(described["last_field_id"], 10);
        assert_eq!(described["last_partition_field_id"], 1000);
        assert_eq!(described["sort_order_id"], 1);
    }

    #[test]
    fn unpartitioned_unsorted_definition() {
        let spec = json!({"spec-id": 0, "fields": []});
        let definition = definition(&[], "t", &creation(nested(), spec, None), &BTreeMap::new()).unwrap();
        assert!(definition.get("partition_spec").is_none() && definition.get("sort_order").is_none());
        let described = described(&definition);
        assert_eq!(described["last_partition_field_id"], NO_PARTITION_FIELD);
        assert_eq!(described["sort_order_id"], 0);
    }

    #[test]
    fn nonzero_spec_refused() {
        let spec = json!({"spec-id": 3, "fields": []});
        refused(
            definition(&[], "t", &creation(nested(), spec, None), &BTreeMap::new()),
            "spec 0",
        );
    }

    #[test]
    fn creation_properties_validated() {
        let spec = json!({"spec-id": 0, "fields": []});
        let new = creation(nested(), spec, None);
        let given = |key: &str, value: &str| BTreeMap::from([(key.to_string(), Some(value.to_string()))]);
        refused(
            definition(&[], "t", &new, &given("format-version", "3")),
            "format version 2",
        );
        refused(
            definition(&[], "t", &new, &given("write.merge.mode", "merge-on-read")),
            "write.merge.mode",
        );
        assert!(definition(&[], "t", &new, &given("write.merge.mode", "copy-on-write")).is_ok());
        let materialize = crate::project::metadata::ICEBERG_METADATA;
        refused(definition(&[], "t", &new, &given(materialize, "eager")), materialize);
        assert!(definition(&[], "t", &new, &given(materialize, "on-commit")).is_ok());
    }
}
