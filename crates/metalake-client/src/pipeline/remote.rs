//! A pipeline run by an Arroyo cluster deployed on its own, through its REST API (H4): `METALAKE_ARROYO_URL` names it,
//! and it runs every pipeline that a client reaching it creates. Its catalog and storage are the cluster's own
//! environment, so a client sends only the pipeline's query, its parallelism, where its checkpoints go and the ref its
//! tables are on. A cluster behind Google's identity, as Cloud Run serves one, is reached with an ID token of the
//! client's own identity (`METALAKE_ARROYO_AUTH=gcp-iam`).
//!
//! Arroyo keeps the pipeline (`pl_…`) and its jobs; the lake keeps its record, as for every other runner. Suspending
//! stops its job with a checkpoint, resuming starts it again from that checkpoint, and dropping deletes it once stopped.

use std::env;
use std::time::{Duration, Instant};

use metalake_errors::{Cause, PipelineRunnerCommandFailed, PipelineRunnerStopFailed};
use serde_json::{Value, json};

use crate::pipeline::record::{Handle, RunnerKind};
use crate::{Error, Result};

/// The Arroyo cluster that runs a client's pipelines, by its API's base URL.
pub const ARROYO_URL: &str = "METALAKE_ARROYO_URL";
/// How a client signs in to it: none, or `gcp-iam`.
pub const ARROYO_AUTH: &str = "METALAKE_ARROYO_AUTH";

/// How long a pipeline has to take its final checkpoint when it stops, as for every runner.
const STOPPING: Duration = Duration::from_secs(90);
/// How long the cluster may take to answer one call.
const WAIT: Duration = Duration::from_secs(60);
/// The last errors of a job a pipeline's state says.
const ERRORS: usize = 10;

/// What a job is, as Arroyo says it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Phase {
    /// Scheduled or running.
    Running,
    /// Running, and recovering from what failed: it goes on once that works.
    Retrying,
    /// Stopped, finished or failed: no job runs it.
    Down,
}

impl Phase {
    /// Arroyo's states of a job (`arroyo-controller`'s state machine).
    fn of(state: &str) -> Self {
        match state {
            "Stopped" | "Finished" | "Failed" => Self::Down,
            "Recovering" | "Failing" => Self::Retrying,
            _ => Self::Running,
        }
    }
}

/// An Arroyo cluster, and how this client signs in to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Remote {
    url: String,
    google: bool,
}

impl Remote {
    /// The cluster `METALAKE_ARROYO_URL` names, if it names one.
    pub fn from_env() -> Result<Option<Self>> {
        let Some(url) = env::var(ARROYO_URL).ok().filter(|u| !u.trim().is_empty()) else {
            return Ok(None);
        };
        let google = match env::var(ARROYO_AUTH).ok().as_deref().map(str::trim) {
            None | Some("") | Some("none") => false,
            Some("gcp-iam") => true,
            Some(other) => {
                return Err(Error::new(
                    PipelineRunnerCommandFailed::new(Cause::foreign(format!(
                        "{ARROYO_AUTH} is `{other}`, which is neither `none` nor `gcp-iam`"
                    )))
                    .action("sign_in"),
                ));
            }
        };
        Ok(Some(Self::new(&url, google)))
    }

    pub fn new(url: &str, google: bool) -> Self {
        Self {
            url: url.trim_end_matches('/').to_string(),
            google,
        }
    }

    /// The cluster a pipeline's handle names, signed in to as this client signs in to its own.
    pub fn of(handle: &Handle) -> Result<Self> {
        let google = Self::from_env()?.is_some_and(|own| own.google);
        Ok(Self::new(&handle.host, google))
    }

    /// The URL a handle holds, so that a client of another cluster sees where it runs.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Creates the pipeline and its job, which runs at once: `state` is where its checkpoints go, and `on` the ref its
    /// tables are on, which their names do not say (I7).
    pub async fn create(&self, name: &str, query: &str, parallelism: u32, state: &str, on: &str) -> Result<Handle> {
        let body = json!({
            "name": name,
            "query": query,
            "parallelism": parallelism,
            "state_url": state,
            "env_vars": { metalake::environment::REF: on },
            "tags": { "metalake": name },
        });
        let created = self
            .call(reqwest::Method::POST, "/pipelines", Some(body), "create")
            .await?;
        let id = created["id"].as_str().filter(|id| !id.is_empty()).ok_or_else(|| {
            Error::new(
                PipelineRunnerCommandFailed::new(Cause::foreign("no pipeline id in its answer")).action("create"),
            )
        })?;
        Ok(Handle {
            kind: RunnerKind::Remote,
            id: id.to_string(),
            host: self.url.clone(),
        })
    }

    /// Its newest job: its id and what it is, if it has one.
    pub async fn job(&self, id: &str) -> Result<Option<(String, Phase)>> {
        let jobs = self
            .call(reqwest::Method::GET, &format!("/pipelines/{id}/jobs"), None, "state")
            .await?;
        Ok(jobs["data"].as_array().and_then(|jobs| jobs.first()).and_then(|job| {
            let state = job["state"].as_str()?;
            Some((job["id"].as_str()?.to_string(), Phase::of(state)))
        }))
    }

    /// Whether a job runs it, recovering included.
    pub async fn alive(&self, id: &str) -> bool {
        matches!(self.job(id).await, Ok(Some((_, Phase::Running | Phase::Retrying))))
    }

    /// The last errors its newest job logged, oldest first.
    pub async fn log(&self, id: &str) -> String {
        let Ok(Some((job, _))) = self.job(id).await else {
            return String::new();
        };
        let Ok(errors) = self
            .call(
                reqwest::Method::GET,
                &format!("/pipelines/{id}/jobs/{job}/errors"),
                None,
                "state",
            )
            .await
        else {
            return String::new();
        };
        let mut lines: Vec<String> = errors["data"]
            .as_array()
            .into_iter()
            .flatten()
            .take(ERRORS)
            .map(|e| {
                let message = e["message"].as_str().unwrap_or_default();
                match e["details"].as_str().filter(|d| !d.is_empty()) {
                    Some(details) => format!("{message}: {details}"),
                    None => message.to_string(),
                }
            })
            .collect();
        lines.reverse();
        lines.join("\n")
    }

    /// Stops it with a final checkpoint, and waits for its job to stop; past the time it has for one, it is stopped at
    /// once.
    pub async fn stop(&self, id: &str) -> Result<()> {
        self.patch_stop(id, "checkpoint").await?;
        let since = Instant::now();
        while since.elapsed() < STOPPING {
            match self.job(id).await? {
                Some((_, Phase::Running | Phase::Retrying)) => tokio::time::sleep(Duration::from_millis(500)).await,
                _ => return Ok(()),
            }
        }
        self.patch_stop(id, "immediate").await?;
        let since = Instant::now();
        while since.elapsed() < WAIT {
            if !self.alive(id).await {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        Err(Error::new(PipelineRunnerStopFailed::new(Cause::foreign(format!(
            "its job still runs {}s after it was asked to stop",
            (STOPPING + WAIT).as_secs()
        )))))
    }

    /// Runs it again from its last checkpoint.
    pub async fn resume(&self, id: &str) -> Result<()> {
        self.patch_stop(id, "none").await
    }

    /// Deletes it, once its job is stopped: a pipeline already gone is deleted.
    pub async fn delete(&self, id: &str) -> Result<()> {
        let (status, said) = self
            .send(reqwest::Method::DELETE, &format!("/pipelines/{id}"), None, "delete")
            .await?;
        match status {
            200..=299 | 404 => Ok(()),
            _ => Err(refused(status, &said, "delete")),
        }
    }

    async fn patch_stop(&self, id: &str, stop: &str) -> Result<()> {
        let action = if stop == "none" { "resume" } else { "stop" };
        self.call(
            reqwest::Method::PATCH,
            &format!("/pipelines/{id}"),
            Some(json!({ "stop": stop })),
            action,
        )
        .await
        .map(|_| ())
    }

    /// One call of its API, `/api/v1` and `path`: its answer, or what it said refusing it.
    async fn call(&self, method: reqwest::Method, path: &str, body: Option<Value>, action: &str) -> Result<Value> {
        match self.send(method, path, body, action).await? {
            (200..=299, said) => Ok(serde_json::from_str(&said).unwrap_or(Value::Null)),
            (status, said) => Err(refused(status, &said, action)),
        }
    }

    /// One request, and its status and body as the cluster answered them.
    async fn send(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
        action: &str,
    ) -> Result<(u16, String)> {
        let failed = |cause: Cause| Error::new(PipelineRunnerCommandFailed::new(cause).action(action));
        let client = reqwest::Client::builder()
            .timeout(WAIT)
            .build()
            .map_err(|e| failed(Cause::of(e)))?;
        let mut request = client.request(method, format!("{}/api/v1{path}", self.url));
        if self.google {
            let token = metalake::credential::google_id_token(&self.url).await?;
            request = request.bearer_auth(token);
        }
        if let Some(body) = body {
            request = request.json(&body);
        }
        let answer = request.send().await.map_err(|e| failed(Cause::of(e)))?;
        let status = answer.status().as_u16();
        let text = answer.text().await.map_err(|e| failed(Cause::of(e)))?;
        Ok((status, text))
    }
}

/// What the cluster said refusing a call: its status, and its `error` when it answers one, as Arroyo's API does.
fn refused(status: u16, said: &str, action: &str) -> Error {
    let json: Value = serde_json::from_str(said).unwrap_or(Value::Null);
    let message = json["error"].as_str().unwrap_or(said.trim());
    Error::new(PipelineRunnerCommandFailed::new(Cause::foreign(format!("{status} {message}"))).action(action))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phases_of_arroyo_states() {
        for state in [
            "Created",
            "Compiling",
            "Scheduling",
            "Running",
            "Rescaling",
            "Restarting",
            "CheckpointStopping",
        ] {
            assert_eq!(Phase::of(state), Phase::Running, "{state}");
        }
        for state in ["Recovering", "Failing"] {
            assert_eq!(Phase::of(state), Phase::Retrying, "{state}");
        }
        for state in ["Stopped", "Finished", "Failed"] {
            assert_eq!(Phase::of(state), Phase::Down, "{state}");
        }
    }

    #[test]
    fn url_without_its_last_slash() {
        assert_eq!(Remote::new("http://a:5115/", false).url(), "http://a:5115");
    }
}
