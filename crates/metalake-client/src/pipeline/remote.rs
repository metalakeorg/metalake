use std::env;
use std::time::{Duration, Instant};

use metalake_errors::{Cause, PipelineRunnerCommandFailed, PipelineRunnerStopFailed};
use serde_json::{Value, json};

use crate::pipeline::record::{Handle, RunnerKind};
use crate::{Error, Result};

pub const ARROYO_URL: &str = "METALAKE_ARROYO_URL";
pub const ARROYO_AUTH: &str = "METALAKE_ARROYO_AUTH";

const STOPPING: Duration = Duration::from_secs(90);
const WAIT: Duration = Duration::from_secs(60);
const ERRORS: usize = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Running,
    Retrying,
    Stopped,
    Failed,
}

impl Phase {
    fn of(state: &str) -> Self {
        match state {
            "Stopped" | "Finished" => Self::Stopped,
            "Failed" => Self::Failed,
            "Recovering" | "Failing" => Self::Retrying,
            _ => Self::Running,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Job {
    pub id: String,
    pub phase: Phase,
    pub running_desired: bool,
}

impl Job {
    pub fn running(&self) -> bool {
        matches!(self.phase, Phase::Running | Phase::Retrying) || (self.phase == Phase::Stopped && self.running_desired)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Remote {
    url: String,
    google: bool,
}

impl Remote {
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

    pub fn of(handle: &Handle) -> Result<Self> {
        let google = Self::from_env()?.is_some_and(|own| own.google);
        Ok(Self::new(&handle.host, google))
    }

    pub fn url(&self) -> &str {
        &self.url
    }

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

    pub async fn job(&self, id: &str) -> Result<Option<Job>> {
        let (status, said) = self
            .send(reqwest::Method::GET, &format!("/pipelines/{id}/jobs"), None, "state")
            .await?;
        match status {
            200..=299 => {}
            404 => return Ok(None),
            _ => return Err(refused(status, &said, "state")),
        }
        let jobs: Value = serde_json::from_str(&said)
            .map_err(|e| Error::new(PipelineRunnerCommandFailed::new(Cause::of(e)).action("state")))?;
        Ok(jobs["data"].as_array().and_then(|jobs| jobs.first()).and_then(|job| {
            Some(Job {
                id: job["id"].as_str()?.to_string(),
                phase: Phase::of(job["state"].as_str()?),
                running_desired: job["runningDesired"]
                    .as_bool()
                    .or(job["running_desired"].as_bool())
                    .unwrap_or(false),
            })
        }))
    }

    pub async fn running(&self, id: &str) -> Result<bool> {
        Ok(self.job(id).await?.is_some_and(|job| job.running()))
    }

    pub async fn log(&self, id: &str) -> String {
        let Ok(Some(Job { id: job, .. })) = self.job(id).await else {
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

    pub async fn stop(&self, id: &str) -> Result<()> {
        self.patch_stop(id, "checkpoint").await?;
        let since = Instant::now();
        while since.elapsed() < STOPPING {
            match self.job(id).await? {
                Some(job) if matches!(job.phase, Phase::Running | Phase::Retrying) => {
                    tokio::time::sleep(Duration::from_millis(500)).await
                }
                _ => return Ok(()),
            }
        }
        self.patch_stop(id, "immediate").await?;
        let since = Instant::now();
        while since.elapsed() < WAIT {
            if !self
                .job(id)
                .await?
                .is_some_and(|job| matches!(job.phase, Phase::Running | Phase::Retrying))
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        Err(Error::new(PipelineRunnerStopFailed::new(Cause::foreign(format!(
            "its job still runs {}s after it was asked to stop",
            (STOPPING + WAIT).as_secs()
        )))))
    }

    pub async fn resume(&self, id: &str) -> Result<bool> {
        let Some(job) = self.job(id).await? else {
            return Err(Error::new(
                PipelineRunnerCommandFailed::new(Cause::foreign(format!(
                    "the cluster at {} no longer has pipeline {id}, nor its checkpoints: drop it and create it again",
                    self.url
                )))
                .action("resume"),
            ));
        };
        match job.phase {
            _ if job.running() => Ok(false),
            Phase::Failed => {
                self.patch_stop(id, "none").await?;
                self.call(
                    reqwest::Method::POST,
                    &format!("/pipelines/{id}/restart"),
                    Some(json!({})),
                    "resume",
                )
                .await?;
                Ok(true)
            }
            _ => {
                self.patch_stop(id, "none").await?;
                Ok(true)
            }
        }
    }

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

    async fn call(&self, method: reqwest::Method, path: &str, body: Option<Value>, action: &str) -> Result<Value> {
        match self.send(method, path, body, action).await? {
            (200..=299, said) => Ok(serde_json::from_str(&said).unwrap_or(Value::Null)),
            (status, said) => Err(refused(status, &said, action)),
        }
    }

    async fn send(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
        action: &str,
    ) -> Result<(u16, String)> {
        let failed = |cause: Cause| Error::new(PipelineRunnerCommandFailed::new(cause).action(action));
        if self.google && !self.url.starts_with("https://") && !loopback(&self.url) {
            return Err(failed(Cause::foreign(format!(
                "{ARROYO_AUTH}=gcp-iam sends an ID token, which goes only over https: {} is not",
                self.url
            ))));
        }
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

fn loopback(url: &str) -> bool {
    url::Url::parse(url).is_ok_and(|u| matches!(u.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")))
}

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
        for state in ["Stopped", "Finished"] {
            assert_eq!(Phase::of(state), Phase::Stopped, "{state}");
        }
        assert_eq!(Phase::of("Failed"), Phase::Failed);
    }

    #[test]
    fn running_includes_a_stopped_job_asked_to_run() {
        let job = |phase, running_desired| Job {
            id: "job_1".into(),
            phase,
            running_desired,
        };
        assert!(job(Phase::Running, true).running());
        assert!(job(Phase::Retrying, false).running());
        assert!(job(Phase::Stopped, true).running(), "starting");
        assert!(!job(Phase::Stopped, false).running());
        assert!(!job(Phase::Failed, true).running(), "only a restart runs it");
    }

    #[tokio::test]
    async fn no_token_over_plain_http() {
        let refused = Remote::new("http://pipelines.example.com", true)
            .job("pl_1")
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains("only over https"), "{refused}");
        assert!(loopback("http://localhost:5115") && !loopback("http://10.0.0.1:5115"));
    }

    #[test]
    fn url_without_its_last_slash() {
        assert_eq!(Remote::new("http://a:5115/", false).url(), "http://a:5115");
    }
}
