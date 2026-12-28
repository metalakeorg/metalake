use std::collections::BTreeMap;

use metalake::{Ref, Table};
use serde_json::{Map, Value, json};

use super::{ApplyError, Refused, writable};

pub async fn create_namespace(
    on: &Ref,
    namespace: &[String],
    properties: &BTreeMap<String, String>,
) -> Result<(), ApplyError> {
    let change = json!({"namespace": namespace, "create": true, "properties": properties});
    writable(on)?;
    let transaction = on.transaction().change_namespace(change);
    transaction.author("iceberg").commit().await?;
    Ok(())
}

pub fn property_changes(
    updates: &BTreeMap<String, String>,
    removals: &[String],
) -> Result<Map<String, Value>, Refused> {
    let mut changes: Map<String, Value> = updates.iter().map(|(k, v)| (k.clone(), json!(v))).collect();
    for key in removals {
        if updates.contains_key(key) {
            return Err(Refused::new(
                metalake_errors::IcebergRequestInvalid::new()
                    .property(key)
                    .set_and_removed(),
            ));
        }
        changes.insert(key.clone(), Value::Null);
    }
    Ok(changes)
}

pub fn update_summary(current: &Value, updates: &BTreeMap<String, String>, removals: &[String]) -> Value {
    let (removed, missing): (Vec<&String>, Vec<&String>) = removals.iter().partition(|key| !current[key].is_null());
    let updated: Vec<&String> = updates.keys().collect();
    json!({"updated": updated, "removed": removed, "missing": missing})
}

pub async fn update_namespace(on: &Ref, namespace: &[&str], changes: Map<String, Value>) -> Result<(), ApplyError> {
    if changes.is_empty() {
        return Ok(());
    }
    let change = json!({"namespace": namespace, "properties": changes});
    writable(on)?;
    let transaction = on.transaction().change_namespace(change);
    transaction.author("iceberg").commit().await?;
    Ok(())
}

pub async fn drop_namespace(on: &Ref, namespace: &[&str]) -> Result<(), ApplyError> {
    let change = json!({"namespace": namespace, "drop": true});
    writable(on)?;
    let transaction = on.transaction().change_namespace(change);
    transaction.author("iceberg").commit().await?;
    Ok(())
}

pub async fn drop_table(on: &Ref, table: &Table) -> Result<(), ApplyError> {
    writable(on)?;
    let transaction = on.transaction().define(table.id(), json!({"drop": true}));
    transaction.author("iceberg").commit().await?;
    Ok(())
}

pub async fn rename_table(on: &Ref, table: &Table, namespace: &[String], name: &str) -> Result<(), ApplyError> {
    let rename = json!({"rename": {"namespace": namespace, "name": name}});
    writable(on)?;
    let transaction = on.transaction().define(table.id(), rename);
    transaction.author("iceberg").commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn updates() -> BTreeMap<String, String> {
        BTreeMap::from([("a".to_string(), "1".to_string())])
    }

    #[test]
    fn ns4_property_changes() {
        let changes = property_changes(&updates(), &["b".to_string()]).unwrap();
        assert_eq!(Value::Object(changes), json!({"a": "1", "b": null}));
    }

    #[test]
    fn ns4_key_set_and_removed_refused() {
        assert!(property_changes(&updates(), &["a".to_string()]).is_err());
    }

    #[test]
    fn ice7_update_summary() {
        let current = json!({"b": "2"});
        let summary = update_summary(&current, &updates(), &["b".to_string(), "c".to_string()]);
        assert_eq!(summary, json!({"updated": ["a"], "removed": ["b"], "missing": ["c"]}));
    }
}
