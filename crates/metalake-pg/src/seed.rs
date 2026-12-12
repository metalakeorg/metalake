//! What a new catalog is given on `main` besides the protocol: the catalog and the schema a name without them is in
//! (I7), so that `create table t` has somewhere to go. `metalake init` gives them, and so does a lake installed with
//! [`crate::init`] by whoever installs it, as a managed lake's provisioner does. The protocol never reads these names:
//! a client resolves an unqualified name in them.

use serde_json::json;

use crate::{Commit, Protocol, Result, Session};

/// The catalog a name without one is in: the first level of its namespace.
pub const DEFAULT_CATALOG: &str = "workspace";
/// The schema a name without one is in, in its catalog.
pub const DEFAULT_NAMESPACE: &str = "default";
/// The ref they are created on.
const MAIN: &str = "main";

/// Creates on `main`, in one commit, the catalog [`DEFAULT_CATALOG`] and its schema [`DEFAULT_NAMESPACE`], those of
/// them it does not see. Running it again changes nothing, so a catalog installed before can be given them when it is
/// migrated; one its owner dropped is created again. Answers whether it committed.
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
