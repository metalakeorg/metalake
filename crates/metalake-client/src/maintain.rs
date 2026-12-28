use std::time::Duration;

use metalake::{Ref, Storage, Table, TableName};
use metalake_errors::{InvalidMaintenanceScope, InvalidMaintenanceTask, RefNotFound, TableNotFound};
use serde::Serialize;

use crate::{Error, Lake, Result, table};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Task {
    Times,
    Flush,
    Compact,
    Footers,
    Expire,
    Sweep,
    Orphans,
    Strays,
}

const STRAY_AGE: Duration = Duration::from_secs(3 * 24 * 3600);

const ORDER: [Task; 7] = [
    Task::Times,
    Task::Flush,
    Task::Compact,
    Task::Footers,
    Task::Expire,
    Task::Sweep,
    Task::Orphans,
];

impl Task {
    pub fn parse(name: &str) -> Result<Self> {
        let tasks = ORDER.into_iter().chain([Task::Strays]);
        tasks.clone().find(|task| task.name() == name).ok_or_else(|| {
            let names: Vec<&str> = tasks.map(Task::name).collect();
            Error::new(InvalidMaintenanceTask::new(name, names.iter().map(ToString::to_string)))
        })
    }

    fn name(self) -> &'static str {
        match self {
            Task::Times => "times",
            Task::Flush => "flush",
            Task::Compact => "compact",
            Task::Footers => "footers",
            Task::Expire => "expire",
            Task::Sweep => "sweep",
            Task::Orphans => "orphans",
            Task::Strays => "strays",
        }
    }

    fn by_table(self) -> bool {
        matches!(self, Task::Flush | Task::Compact | Task::Footers)
    }
}

#[derive(Debug, Default)]
pub struct MaintainRequest {
    pub task: Option<Task>,
    pub on: Option<String>,
    pub table: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Done {
    pub task: &'static str,
    #[serde(rename = "ref")]
    pub on: Option<String>,
    pub table: Option<String>,
    pub result: Option<u64>,
}

#[derive(Debug)]
pub struct MaintainRun {
    pub done: Vec<Done>,
    pub failed: Option<Error>,
}

impl Lake {
    pub async fn maintain(&self, request: &MaintainRequest) -> Result<MaintainRun> {
        let scoped = request.on.is_some() || request.table.is_some();
        let strays = matches!(request.task, Some(Task::Strays));
        if scoped && !strays && !request.task.is_some_and(Task::by_table) {
            let scope = InvalidMaintenanceScope::new();
            let scope = match &request.table {
                Some(table) => scope.table(table.as_str()),
                None => scope,
            };
            return Err(Error::new(scope.unsupported_task()));
        }
        if strays && request.table.is_none() {
            return Err(Error::new(InvalidMaintenanceScope::new().missing_table()));
        }
        let tasks = request.task.as_ref().map_or(&ORDER[..], std::slice::from_ref);

        let mut done = Vec::new();
        let mut failed = None;
        for task in tasks {
            if let Err(error) = self.perform(*task, request, &mut done).await {
                failed = Some(error);
                break;
            }
        }
        Ok(MaintainRun { done, failed })
    }

    async fn perform(&self, task: Task, request: &MaintainRequest, done: &mut Vec<Done>) -> Result<()> {
        let maintenance = self.catalog.maintenance();
        let whole = |result| Done {
            task: task.name(),
            on: None,
            table: None,
            result: Some(result),
        };
        match task {
            Task::Times => done.push(whole(maintenance.fill_commit_times().await?)),
            Task::Expire => done.push(whole(maintenance.expire().await?)),
            Task::Sweep => done.push(whole(maintenance.sweep(&self.storage()?).await?)),
            Task::Orphans => done.push(whole(maintenance.orphans(&self.storage()?).await?)),
            Task::Strays => {
                let storage = self.storage()?;
                for on in self.branches(request).await? {
                    if let Some(table) = tables(request, &on).await?.first() {
                        let adopted = maintenance.strays(table, &storage, STRAY_AGE).await?;
                        done.push(Done {
                            task: task.name(),
                            on: Some(on.name().to_string()),
                            table: Some(format!("{}.{}", table.namespace().join("."), table.name())),
                            result: Some(adopted),
                        });
                        return Ok(());
                    }
                }
                let name = request.table.as_deref().unwrap_or_default();
                return Err(Error::new(in_any_branch(
                    TableNotFound::new(name),
                    request.on.as_deref(),
                )));
            }
            Task::Flush | Task::Compact | Task::Footers => {
                let storage = self.storage()?;
                let mut found = false;
                for on in self.branches(request).await? {
                    for table in tables(request, &on).await? {
                        found = true;
                        let result = self.by_table(task, &table, &storage).await?;
                        done.push(Done {
                            task: task.name(),
                            on: Some(on.name().to_string()),
                            table: Some(format!("{}.{}", table.namespace().join("."), table.name())),
                            result,
                        });
                    }
                }
                if let (false, Some(name)) = (found, &request.table) {
                    return Err(Error::new(in_any_branch(
                        TableNotFound::new(name.as_str()),
                        request.on.as_deref(),
                    )));
                }
            }
        }
        Ok(())
    }

    async fn by_table(&self, task: Task, table: &Table, storage: &Storage) -> Result<Option<u64>> {
        let maintenance = self.catalog.maintenance();
        let commit = match task {
            Task::Footers => return Ok(Some(maintenance.footers(table, storage).await?)),
            Task::Flush => maintenance.flush(table, storage).await?,
            _ => maintenance.compact(table, storage).await?,
        };
        Ok(commit.map(|seq| seq as u64))
    }

    async fn branches(&self, request: &MaintainRequest) -> Result<Vec<Ref>> {
        let mut refs = self.catalog.refs().await?;
        refs.retain(|r| r.kind() == "branch");
        if let Some(name) = &request.on {
            refs.retain(|r| r.name() == name);
            if refs.is_empty() {
                return Err(Error::new(RefNotFound::new(name)));
            }
        }
        Ok(refs)
    }
}

async fn tables(request: &MaintainRequest, on: &Ref) -> Result<Vec<Table>> {
    if let Some(name) = &request.table {
        let wanted = crate::TablePath::parse_on(name, on.name())?;
        let here = |t: &TableName| t.namespace == wanted.namespace && t.name == wanted.name;
        if request.on.is_none() && !on.tables().await?.iter().any(here) {
            return Ok(vec![]);
        }
        return Ok(vec![table(on, name).await?]);
    }
    let mut tables = Vec::new();
    for table in on.tables().await? {
        let namespace: Vec<&str> = table.namespace.iter().map(String::as_str).collect();
        tables.push(on.table(&namespace, &table.name).await?);
    }
    Ok(tables)
}

fn in_any_branch(missing: TableNotFound, on: Option<&str>) -> TableNotFound {
    match on {
        Some(on) => missing.r#ref(on),
        None => missing,
    }
    .in_any_branch()
}
