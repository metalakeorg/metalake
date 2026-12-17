//! The log of a Delta Lake table over files that are there already: its protocol and schema, then one commit of adds per
//! batch, as JSON. Delta Lake itself writes the checkpoint and reads the files back (the Java client's `seed`).

use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use serde_json::{Value, json};

use crate::Error;
use crate::lake::{BYTES, ROWS, S_MAX, S_MIN, Y_MAX};
use crate::names::{Cell, PARTITIONS};
use crate::objects::at;

fn header(cell: &Cell) -> String {
    let field = |name: &str, ty: &str| json!({"name": name, "type": ty, "nullable": name == "p", "metadata": {}});
    let mut fields = vec![field("id", "long"), field("x", "double"), field("y", "long"), field("s", "string")];
    let mut partitions = Vec::new();
    if cell.partitioned() {
        fields.push(field("p", "integer"));
        partitions.push("p");
    }
    let schema = json!({"type": "struct", "fields": fields}).to_string();
    let protocol = json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}});
    let metadata = json!({"metaData": {
        "id": "00000000-0000-4000-8000-000000000006", "format": {"provider": "parquet", "options": {}},
        "schemaString": schema, "partitionColumns": partitions, "configuration": {}, "createdTime": 0,
    }});
    format!("{protocol}\n{metadata}\n")
}

fn add(cell: &Cell, i: u64) -> Value {
    let lo = i as i64 * ROWS;
    let stats = json!({
        "numRecords": ROWS,
        "minValues": {"id": lo, "x": 0.0, "y": 0, "s": S_MIN},
        "maxValues": {"id": lo + ROWS - 1, "x": 1.0, "y": Y_MAX, "s": S_MAX},
        "nullCount": {"id": 0, "x": 0, "y": 0, "s": 0},
    });
    let values = if cell.partitioned() { json!({"p": (i % PARTITIONS).to_string()}) } else { json!({}) };
    json!({"add": {"path": cell.live(i), "partitionValues": values, "size": BYTES, "modificationTime": 0,
                   "dataChange": true, "stats": stats.to_string()}})
}

pub async fn seed(store: &Arc<dyn ObjectStore>, cell: &Cell, batch: u64) -> Result<Value, Error> {
    let old = store.list(Some(&at(cell, "_delta_log"))).map_ok(|o| o.location).boxed();
    let removed: Vec<Path> = store.delete_stream(old).try_collect().await?;
    let commit = |version: u64| at(cell, &format!("_delta_log/{version:020}.json"));
    store.put(&commit(0), PutPayload::from(header(cell))).await?;
    let (mut start, mut version) = (0, 0);
    while start < cell.files {
        let end = (start + batch).min(cell.files);
        version += 1;
        let mut lines = String::new();
        for i in start..end {
            lines.push_str(&add(cell, i).to_string());
            lines.push('\n');
        }
        store.put(&commit(version), PutPayload::from(lines)).await?;
        start = end;
    }
    Ok(json!({"version": version, "log_objects_removed": removed.len(), "ok": true}))
}
