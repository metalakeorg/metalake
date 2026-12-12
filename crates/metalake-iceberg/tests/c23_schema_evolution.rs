//! Schema evolution through the service, end to end with the server as a process: an `updateTable` with `add-schema` and
//! `set-current-schema`, as Spark's `ALTER TABLE … ADD | RENAME | DROP COLUMN` sends it, is one commit of the core's
//! changes of columns (TYP-2, TYP-3); its requirements on the definition are held (REST-12); new columns take the ids the
//! table's counter draws (ID-5); and what the core does not express is a 400.

mod common;

use std::io::{Read, Write};

use common::{Failure, append, create, fresh_schema, local_catalog, server};
use serde_json::{Value, json};

/// A request to the server at `uri`, and its status and body.
fn request(uri: &str, method: &str, path: &str, body: Option<Value>) -> Result<(u16, Value), Failure> {
    let address = uri.trim_start_matches("http://");
    let body = body.map(|b| b.to_string()).unwrap_or_default();
    let sent = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut stream = std::net::TcpStream::connect(address)?;
    stream.write_all(sent.as_bytes())?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer)?;
    let status = answer[9..12].parse()?;
    let (_, payload) = answer.split_once("\r\n\r\n").unwrap_or((&answer, ""));
    Ok((status, serde_json::from_str(payload).unwrap_or(Value::Null)))
}

const TABLE: &str = "/v1/namespaces/db/tables/t";

/// The table's metadata, as a load serves it.
fn loaded(uri: &str) -> Result<Value, Failure> {
    let (status, answer) = request(uri, "GET", TABLE, None)?;
    assert_eq!(status, 200, "{answer}");
    Ok(answer["metadata"].clone())
}

/// The fields of the schema a load serves as current.
fn current_fields(metadata: &Value) -> Value {
    let current = &metadata["current-schema-id"];
    let schemas = metadata["schemas"].as_array().cloned().unwrap_or_default();
    let schema = schemas.into_iter().find(|s| &s["schema-id"] == current);
    schema.map(|s| s["fields"].clone()).unwrap_or(Value::Null)
}

/// The commit Spark's `SchemaUpdate` sends for `fields`, with the requirements `UpdateRequirements` derives from the
/// metadata it loaded.
fn evolve(metadata: &Value, fields: Value) -> Value {
    let next = metadata["current-schema-id"].as_i64().unwrap_or(0) + 1;
    json!({"requirements": [
            {"type": "assert-table-uuid", "uuid": metadata["table-uuid"]},
            {"type": "assert-current-schema-id", "current-schema-id": metadata["current-schema-id"]},
            {"type": "assert-last-assigned-field-id", "last-assigned-field-id": metadata["last-column-id"]}],
           "updates": [
            {"action": "add-schema", "schema": {"type": "struct", "schema-id": next, "fields": fields},
             "last-column-id": metadata["last-column-id"].as_i64().unwrap_or(0) + 1},
            {"action": "set-current-schema", "schema-id": -1}]})
}

fn names(fields: &Value) -> Vec<String> {
    let fields = fields.as_array().cloned().unwrap_or_default();
    fields
        .iter()
        .filter_map(|f| f["name"].as_str().map(str::to_string))
        .collect()
}

#[tokio::test]
async fn ice6_schema_evolves_as_spark_sends_it() -> Result<(), Failure> {
    let schema = fresh_schema();
    let (catalog, storage, directory) = local_catalog(&schema).await?;
    let main = catalog.branch("main").await?;
    main.transaction()
        .create_namespace(&["workspace", "db"])
        .commit()
        .await?;
    create(&main, "t", "0", vec![]).await?;
    append(&catalog, &main, &storage, "t", 0..3).await?;
    let (_server, uri) = server(&schema)?;
    let k = json!({"id": 1, "name": "k", "required": true, "type": "long"});

    // ADD COLUMN c string: the new column takes the next field id, which the client also proposed.
    let metadata = loaded(&uri)?;
    let add = evolve(
        &metadata,
        json!([k, {"id": 2, "name": "c", "required": false, "type": "string"}]),
    );
    let (status, answer) = request(&uri, "POST", TABLE, Some(add.clone()))?;
    assert_eq!(status, 200, "{answer}");
    let served = &answer["metadata"];
    assert_eq!(names(&current_fields(served)), ["k", "c"], "{served}");
    assert_eq!(served["last-column-id"], 2);

    // The same commit again was planned against the schema before: its requirements fail, and nothing applies.
    let (status, answer) = request(&uri, "POST", TABLE, Some(add))?;
    assert_eq!(status, 409, "{answer}");

    // RENAME COLUMN c TO label and ALTER COLUMN k DROP NOT NULL, in one schema.
    let metadata = loaded(&uri)?;
    let renamed = evolve(
        &metadata,
        json!([{"id": 1, "name": "k", "required": false, "type": "long"},
               {"id": 2, "name": "label", "required": false, "type": "string"}]),
    );
    let (status, answer) = request(&uri, "POST", TABLE, Some(renamed))?;
    assert_eq!(status, 200, "{answer}");
    let fields = current_fields(&answer["metadata"]);
    assert_eq!(names(&fields), ["k", "label"]);
    assert_eq!(fields[0]["required"], false);
    let t = main.table(&["workspace", "db"], "t").await?;
    assert_eq!(
        t.fields().iter().map(|f| f.field_id).collect::<Vec<_>>(),
        [1, 2],
        "the ids stay"
    );

    // What the core does not express is a 400, and nothing applies.
    let metadata = loaded(&uri)?;
    let k = json!({"id": 1, "name": "k", "required": false, "type": "long"});
    let label = json!({"id": 2, "name": "label", "required": false, "type": "string"});
    for (fields, says) in [
        (json!([label, k]), "column moved"),
        (
            json!([k, {"id": 2, "name": "label", "required": true, "type": "string"}]),
            "made required",
        ),
        (
            json!([k, label, {"id": 3, "name": "s", "required": false,
                              "type": {"type": "struct", "fields": [{"id": 4, "name": "x", "required": false, "type": "int"}]}}]),
            "nested-field",
        ),
    ] {
        let (status, answer) = request(&uri, "POST", TABLE, Some(evolve(&metadata, fields)))?;
        assert_eq!(status, 400, "{answer}");
        let message = answer["error"]["message"].as_str().unwrap_or_default();
        assert!(message.contains(says), "{message}");
    }
    let back = json!({"requirements": [], "updates": [{"action": "set-current-schema", "schema-id": 0}]});
    let (status, answer) = request(&uri, "POST", TABLE, Some(back))?;
    assert_eq!(status, 400, "a return to an earlier schema: {answer}");

    // DROP COLUMN label: the rows written before read on, under the column that stays.
    let dropped = evolve(&metadata, json!([k]));
    let (status, answer) = request(&uri, "POST", TABLE, Some(dropped))?;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(names(&current_fields(&answer["metadata"])), ["k"]);
    let t = main.table(&["workspace", "db"], "t").await?;
    assert_eq!(t.fields().len(), 1);
    catalog.close();
    let _ = std::fs::remove_dir_all(&directory);
    Ok(())
}
