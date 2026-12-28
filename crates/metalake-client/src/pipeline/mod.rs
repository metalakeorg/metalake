mod record;
mod remote;
mod runner;
pub(crate) mod sql;
mod statement;

use std::env;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use metalake::environment;
use url::Url;

use metalake_errors::{
    Cause, InternalErrorTask, InvalidPipelineOption, PipelineAlreadyExists, PipelineHostMismatch,
    PipelineTargetNotEmpty,
};
pub use remote::{ARROYO_AUTH, ARROYO_URL};
pub use runner::{ARROYO, ARROYO_IMAGE};
pub use sql::{Verb, rows, state_name, verb_of};
pub use statement::{Names, names_of};

use crate::pipeline::record::{Desired, Handle, Record, Records, RunnerKind, check_name};
use crate::pipeline::remote::{Job, Phase, Remote};
use crate::pipeline::runner::{Launch, Runner};
use crate::{Details, Error, Lake, Result, Session, TablePath};

const SETTLING: Duration = Duration::from_secs(6);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PipelineOptions {
    pub parallelism: u32,
    pub empty_target: bool,
}

impl Default for PipelineOptions {
    fn default() -> Self {
        Self {
            parallelism: 1,
            empty_target: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipelineState {
    Running,
    Suspended,
    Failed { log: String },
    Failing { log: String },
    Elsewhere { host: String },
}

impl PipelineState {
    pub fn log(&self) -> Option<&str> {
        match self {
            Self::Failed { log } | Self::Failing { log } => Some(log),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pipeline {
    pub name: String,
    pub query: String,
    pub parallelism: u32,
    pub state: PipelineState,
    pub on: String,
    pub reads: Vec<TablePath>,
    pub writes: Vec<TablePath>,
    pub reached: Vec<(TablePath, Option<i64>)>,
    pub created_at: SystemTime,
}

impl Lake {
    fn records(&self) -> Result<Records> {
        Ok(Records::new(self.storage()?, &self.warehouse()?))
    }

    pub async fn create_pipeline(
        &self,
        name: &str,
        query: &str,
        options: PipelineOptions,
        on: &str,
    ) -> Result<Pipeline> {
        check_name(name)?;
        if options.parallelism == 0 {
            return Err(Error::new(
                InvalidPipelineOption::new(name)
                    .option("parallelism")
                    .value("0")
                    .invalid_value(),
            ));
        }
        let records = self.records()?;
        if records.has(name).await? {
            return Err(Error::new(PipelineAlreadyExists::new(name)));
        }
        let names = names_of(query, on)?;
        for path in names.reads.iter().chain(&names.writes) {
            self.table(path).await?;
        }
        if !options.empty_target {
            let session = Session::new(self).await?;
            session.on_ref(on);
            for path in &names.writes {
                if session.has_rows(&format!("select 1 from {}", path.quoted())).await? {
                    return Err(Error::new(PipelineTargetNotEmpty::new(name, path.to_string())));
                }
            }
        }
        let strings = |paths: &[TablePath]| paths.iter().map(ToString::to_string).collect();
        let mut record = Record::new(
            name,
            query,
            options.parallelism,
            strings(&names.reads),
            strings(&names.writes),
            on,
        );
        let started = records.locked(name, async {
            records.create(&record).await?;
            let starting = async {
                if options.empty_target {
                    let session = Session::new(self).await?;
                    session.on_ref(on);
                    for path in &names.writes {
                        let details = Details {
                            message: Some(format!("emptied for the pipeline {name}")),
                            ..Details::default()
                        };
                        session.delete(path, "true", details).await?;
                    }
                }
                self.run(&records, &mut record).await
            };
            if let Err(e) = starting.await {
                let _ = records.delete(name).await;
                return Err(e);
            }
            Ok(())
        });
        started.await?;
        self.settle(&records, record).await
    }

    async fn run(&self, records: &Records, record: &mut Record) -> Result<()> {
        let handle = self.launch(records, record).await?;
        record.runner = Some(handle.clone());
        record.desired = Desired::Running;
        if let Err(e) = records.put(record).await {
            let _ = stopped(handle.clone()).await;
            removed(&handle).await;
            return Err(e);
        }
        Ok(())
    }

    pub async fn pipeline(&self, name: &str) -> Result<Pipeline> {
        let records = self.records()?;
        let record = records.get(name).await?;
        self.described(&records, record).await
    }

    pub async fn pipelines(&self) -> Result<Vec<Pipeline>> {
        let records = self.records()?;
        let mut pipelines = Vec::new();
        for record in records.list().await? {
            pipelines.push(self.described(&records, record).await?);
        }
        Ok(pipelines)
    }

    pub async fn suspend_pipeline(&self, name: &str) -> Result<Pipeline> {
        let records = self.records()?;
        let record = records
            .locked(name, async {
                let mut record = records.get(name).await?;
                if let Some(handle) = &record.runner {
                    here(handle, name)?;
                    stopped(handle.clone()).await?;
                }
                record.desired = Desired::Suspended;
                records.put(&record).await?;
                Ok(record)
            })
            .await?;
        self.described(&records, record).await
    }

    pub async fn resume_pipeline(&self, name: &str) -> Result<Pipeline> {
        let records = self.records()?;
        let (record, started) = records
            .locked(name, async {
                let mut record = records.get(name).await?;
                if let Some(handle) = &record.runner {
                    here(handle, name)?;
                    if handle.kind == RunnerKind::Remote {
                        let started = Remote::of(handle)?.resume(&handle.id).await?;
                        record.desired = Desired::Running;
                        records.put(&record).await?;
                        return Ok((record, started));
                    }
                    if handle.alive() {
                        record.desired = Desired::Running;
                        records.put(&record).await?;
                        return Ok((record, false));
                    }
                    handle.remove();
                }
                self.run(&records, &mut record).await?;
                Ok((record, true))
            })
            .await?;
        match started {
            true => self.settle(&records, record).await,
            false => self.described(&records, record).await,
        }
    }

    pub async fn drop_pipeline(&self, name: &str) -> Result<()> {
        let records = self.records()?;
        records
            .locked(name, async {
                let record = records.get(name).await?;
                if let Some(handle) = &record.runner {
                    here(handle, name)?;
                    stopped(handle.clone()).await?;
                    removed(handle).await;
                }
                records.delete(name).await
            })
            .await?;
        if let Ok(home) = runner::home(&records.state(name)) {
            let _ = std::fs::remove_dir_all(home);
        }
        Ok(())
    }

    async fn launch(&self, records: &Records, record: &Record) -> Result<Handle> {
        let state = records.state(&record.name);
        if let Some(remote) = Remote::from_env()? {
            return remote
                .create(&record.name, &record.query, record.parallelism, &state, &record.on)
                .await;
        }
        let home = runner::home(&state)?;
        let warehouse = self.warehouse()?;
        let local = |url: &str| {
            Url::parse(url)
                .ok()
                .filter(|u| u.scheme() == "file")
                .and_then(|u| u.to_file_path().ok())
        };
        let state_dir = local(&state).map_or(state.clone(), |path| path.display().to_string());
        let launch = Launch {
            name: &record.name,
            query: &record.query,
            parallelism: record.parallelism,
            state: &state_dir,
            env: {
                let mut env = self.pipeline_environment()?;
                env.push((metalake::environment::REF.to_string(), record.on.clone()));
                env
            },
            home: &home,
            warehouse: local(&warehouse),
            own_postgres: self.local().is_some(),
            google: self.catalog_auth()? == metalake::Auth::GcpIam
                || [state.as_str(), warehouse.as_str()]
                    .iter()
                    .any(|url| url.starts_with("gs://")),
        };
        Runner::find()?.start(&launch)
    }

    fn pipeline_environment(&self) -> Result<Vec<(String, String)>> {
        let mut variables = vec![
            (environment::POSTGRES.to_string(), self.catalog_postgres()?),
            (environment::SCHEMA.to_string(), self.schema().to_string()),
        ];
        let auth = self.catalog_auth()?;
        if auth != metalake::Auth::Password {
            variables.push((environment::POSTGRES_AUTH.to_string(), auth.name().to_string()));
        }
        variables.extend(env::vars().filter(|(name, _)| environment::is_storage_variable(name)));
        Ok(variables)
    }

    async fn settle(&self, records: &Records, record: Record) -> Result<Pipeline> {
        if let Some(handle) = &record.runner {
            let since = Instant::now();
            while since.elapsed() < SETTLING && alive(handle).await {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
        self.described(records, record).await
    }

    async fn described(&self, records: &Records, record: Record) -> Result<Pipeline> {
        let state = match (&record.desired, &record.runner) {
            (Desired::Suspended, _) => PipelineState::Suspended,
            (Desired::Running, Some(handle)) if !handle.here() => PipelineState::Elsewhere {
                host: handle.host.clone(),
            },
            (Desired::Running, Some(handle)) if handle.kind == RunnerKind::Remote => {
                let remote = Remote::of(handle)?;
                match remote.job(&handle.id).await {
                    Ok(Some(job)) if job.running() && job.phase != Phase::Retrying => PipelineState::Running,
                    Ok(Some(Job {
                        phase: Phase::Retrying, ..
                    })) => PipelineState::Failing {
                        log: remote.log(&handle.id).await,
                    },
                    Ok(Some(_)) => PipelineState::Failed {
                        log: remote.log(&handle.id).await,
                    },
                    Ok(None) => PipelineState::Failed {
                        log: "its cluster has no job for it".to_string(),
                    },
                    Err(e) => PipelineState::Failed { log: e.to_string() },
                }
            }
            (Desired::Running, Some(handle)) if handle.alive() => {
                let log = handle.log(&runner::home(&records.state(&record.name))?);
                match runner::retrying(&log, SystemTime::now()) {
                    true => PipelineState::Failing { log },
                    false => PipelineState::Running,
                }
            }
            (Desired::Running, Some(handle)) => PipelineState::Failed {
                log: handle.log(&runner::home(&records.state(&record.name))?),
            },
            (Desired::Running, None) => PipelineState::Failed {
                log: "it never started".to_string(),
            },
        };
        let parse = |names: &[String]| {
            names
                .iter()
                .map(|n| TablePath::parse_on(n, &record.on))
                .collect::<std::result::Result<Vec<_>, _>>()
        };
        let reads = parse(&record.reads)?;
        let writes = parse(&record.writes)?;
        let mut reached = Vec::with_capacity(writes.len());
        for path in &writes {
            let last = match self.table(path).await {
                Ok((_, table)) => table.snapshot_id(),
                Err(_) => None,
            };
            reached.push((path.clone(), last));
        }
        Ok(Pipeline {
            name: record.name,
            query: record.query,
            parallelism: record.parallelism,
            state,
            on: record.on,
            reads,
            writes,
            reached,
            created_at: UNIX_EPOCH + Duration::from_secs(record.created_at),
        })
    }
}

fn here(handle: &Handle, name: &str) -> Result<()> {
    if handle.here() {
        return Ok(());
    }
    Err(Error::new(PipelineHostMismatch::new(
        name,
        handle.host.to_string(),
        runner::host(),
    )))
}

async fn alive(handle: &Handle) -> bool {
    match handle.kind {
        RunnerKind::Remote => match Remote::of(handle) {
            Ok(remote) => remote.running(&handle.id).await.unwrap_or(false),
            Err(_) => false,
        },
        _ => handle.alive(),
    }
}

async fn removed(handle: &Handle) {
    match handle.kind {
        RunnerKind::Remote => {
            if let Ok(remote) = Remote::of(handle) {
                let _ = remote.delete(&handle.id).await;
            }
        }
        _ => handle.remove(),
    }
}

async fn stopped(handle: Handle) -> Result<()> {
    if handle.kind == RunnerKind::Remote {
        let remote = Remote::of(&handle)?;
        return match remote.job(&handle.id).await? {
            Some(job) if job.running() => remote.stop(&handle.id).await,
            _ => Ok(()),
        };
    }
    if !handle.alive() {
        return Ok(());
    }
    tokio::task::spawn_blocking(move || handle.stop())
        .await
        .map_err(|e| Error::new(InternalErrorTask::engine_or_pipeline_with(|s| s.cause(Cause::of(e)))))?
}
