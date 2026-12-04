use axum::Extension;
use axum::extract::{Path, State as Shared};
use axum::{Json, body::Bytes};
use metalake::Error;
use serde::Deserialize;

use super::errors::Failure;
use super::tables::decoded;
use crate::caller::Caller;
use crate::state::State;

pub(crate) const PATH: &str = "/metalake/sessions/{id}";

#[derive(Deserialize)]
struct Said {
    #[serde(rename = "ref")]
    on: String,
}

pub(crate) async fn put(
    Shared(state): Shared<State>,
    caller: Option<Extension<Caller>>,
    Path(id): Path<String>,
    body: Bytes,
) -> Result<Json<serde_json::Value>, Failure> {
    if !matches!(caller, Some(Extension(Caller::Writer))) {
        return Err(Failure::session_refused());
    }
    let Said { on } = decoded(&body)?;
    match state.named(&on).await {
        Ok(_) => {}
        Err(Error::NotFound(_)) => return Err(Failure::no_ref(&on)),
        Err(e) => return Err(e.into()),
    }
    state.follow(&id, &on);
    Ok(Json(serde_json::json!({"session": id, "ref": on})))
}
