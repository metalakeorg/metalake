use serde_json::json;

use crate::{Commit, Protocol, Result, Session};

pub const DEFAULT_CATALOG: &str = "workspace";
pub const DEFAULT_NAMESPACE: &str = "default";
const MAIN: &str = "main";

pub async fn seed(p: &Protocol, s: &impl Session) -> Result<bool> {
    let refs = p.refs(s).await?;
    let Some(main) = refs.iter().find(|r| r.name == MAIN) else {
        return Ok(false);
    };
    let seen = p.namespaces(s, MAIN).await?;
    let wanted: [&[&str]; 2] = [&[DEFAULT_CATALOG], &[DEFAULT_CATALOG, DEFAULT_NAMESPACE]];
    let missing: Vec<_> = wanted
        .iter()
        .filter(|w| {
            !seen
                .iter()
                .any(|n| n.namespace.iter().map(String::as_str).eq(w.iter().copied()))
        })
        .map(|w| json!({"namespace": w, "create": true}))
        .collect();
    if missing.is_empty() {
        return Ok(false);
    }
    p.commit(
        s,
        &Commit {
            ref_id: main.ref_id,
            operation: "update".into(),
            actor: Some("metalake".into()),
            message: Some(format!(
                "{DEFAULT_CATALOG}.{DEFAULT_NAMESPACE}: where a name without them is"
            )),
            namespaces: Some(serde_json::Value::Array(missing)),
            ..Commit::default()
        },
    )
    .await?;
    Ok(true)
}
