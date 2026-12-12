//! Partition evolution through the service, end to end with the server as a process: an `updateTable` with `add-spec`
//! and `set-default-spec`, as Spark's `ALTER TABLE … REPLACE PARTITION FIELD` sends it, is one commit of a new default
//! spec (TBL-3); its requirements on the definition are held (REST-12); the files written before keep their spec, and
//! the metadata lists every spec the table had.

mod common;

use std::io::{Read, Write};

use common::{Failure, append, create, fresh_schema, local_catalog, server};
use futures_util::TryStreamExt;
use metalake::Scan;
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

/// The requirements Iceberg's `UpdateRequirements` derives for a spec that evolves, from the metadata it loaded.
fn asserted(metadata: &Value) -> Value {
    json!([{"type": "assert-table-uuid", "uuid": metadata["table-uuid"]},
           {"type": "assert-last-assigned-partition-id", "last-assigned-partition-id": metadata["last-partition-id"]},
           {"type": "assert-default-spec-id", "default-spec-id": metadata["default-spec-id"]}])
}

const TABLE: &str = "/v1/namespaces/db/tables/t";

#[tokio::test]
async fn ice6_spec_evolves_as_spark_sends_it() -> Result<(), Failure> {
    let schema = fresh_schema();
    let (catalog, storage, directory) = local_catalog(&schema).await?;
    let main = catalog.branch("main").await?;
    main.transaction()
        .create_namespace(&["workspace", "db"])
        .commit()
        .await?;
    create(&main, "t", "0", vec![("k", "truncate[10]")]).await?;
    append(&catalog, &main, &storage, "t", 0..5).await?;
    let (_server, uri) = server(&schema)?;

    // truncate(10, k) replaced by bucket(4, k): Spark's spec 1, with the next partition field id.
    let (_, loaded) = request(&uri, "GET", TABLE, None)?;
    let metadata = loaded["metadata"].clone();
    assert_eq!(
        (&metadata["default-spec-id"], &metadata["last-partition-id"]),
        (&json!(0), &json!(1000))
    );
    let replace = json!({"requirements": asserted(&metadata), "updates": [
        {"action": "add-spec", "spec": {"spec-id": 1, "fields": [
            {"name": "k_bucket", "transform": "bucket[4]", "source-id": 1, "field-id": 1001}]}},
        {"action": "set-default-spec", "spec-id": -1}]});
    let (status, answer) = request(&uri, "POST", TABLE, Some(replace.clone()))?;
    assert_eq!(status, 200, "{answer}");
    let served = &answer["metadata"];
    assert_eq!(
        (&served["default-spec-id"], &served["last-partition-id"]),
        (&json!(1), &json!(1001))
    );
    let specs = served["partition-specs"].as_array().expect("specs");
    assert_eq!(specs.len(), 2, "{served}");
    assert_eq!(specs[0]["fields"][0]["transform"], "truncate[10]");
    assert_eq!(
        specs[1]["fields"],
        json!([{"name": "k_bucket", "transform": "bucket[4]", "source-id": 1, "field-id": 1001}])
    );

    // The same commit again was planned against spec 0: its requirements fail, and nothing applies.
    let (status, answer) = request(&uri, "POST", TABLE, Some(replace))?;
    assert_eq!(status, 409, "{answer}");

    // Files written now take spec 1; those written before keep spec 0.
    append(&catalog, &main, &storage, "t", 10..13).await?;
    let t = main.table(&["workspace", "db"], "t").await?;
    let tasks: Vec<_> = Scan::new(&catalog, &t).plan().await?.try_collect().await?;
    let mut specs: Vec<(i32, i64)> = tasks.iter().map(|f| (f.spec_id, f.record_count)).collect();
    specs.sort();
    assert_eq!(
        specs.iter().filter(|(spec, _)| *spec == 0).map(|(_, n)| n).sum::<i64>(),
        5
    );
    assert_eq!(
        specs.iter().filter(|(spec, _)| *spec == 1).map(|(_, n)| n).sum::<i64>(),
        3
    );

    // Back to the spec the table had, as a client sends it: set-default-spec alone. The term keeps its field id.
    let (_, loaded) = request(&uri, "GET", TABLE, None)?;
    let back = json!({"requirements": asserted(&loaded["metadata"]), "updates": [
        {"action": "set-default-spec", "spec-id": 0}]});
    let (status, answer) = request(&uri, "POST", TABLE, Some(back))?;
    assert_eq!(status, 200, "{answer}");
    let served = &answer["metadata"];
    let default = served["default-spec-id"].as_i64().expect("an id");
    let fields = served["partition-specs"]
        .as_array()
        .and_then(|specs| specs.iter().find(|s| s["spec-id"] == default))
        .map(|s| s["fields"].clone());
    assert_eq!(
        fields,
        Some(json!([{"name": "k_trunc", "transform": "truncate[10]", "source-id": 1, "field-id": 1000}]))
    );
    assert_eq!(served["last-partition-id"], 1001, "nothing drawn");

    // What the format does not allow is a 400, and so is a spec added but not made the default.
    let (_, loaded) = request(&uri, "GET", TABLE, None)?;
    for (updates, says) in [
        (
            json!([{"action": "add-spec", "spec": {"spec-id": 3, "fields": [
                {"name": "k_day", "transform": "day", "source-id": 1, "field-id": 1002}]}},
                   {"action": "set-default-spec", "spec-id": -1}]),
            "transform type mismatch",
        ),
        (
            json!([{"action": "add-spec", "spec": {"spec-id": 3, "fields": []}}]),
            "set-default-spec",
        ),
        (
            json!([{"action": "set-default-spec", "spec-id": 9}]),
            "partition spec 9",
        ),
    ] {
        let body = json!({"requirements": asserted(&loaded["metadata"]), "updates": updates});
        let (status, answer) = request(&uri, "POST", TABLE, Some(body))?;
        assert_eq!(status, 400, "{answer}");
        let message = answer["error"]["message"].as_str().unwrap_or_default();
        assert!(message.contains(says), "{message}");
    }
    catalog.close();
    let _ = std::fs::remove_dir_all(&directory);
    Ok(())
}
