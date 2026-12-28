use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use futures_util::stream::{self, BoxStream};
use futures_util::{StreamExt, TryStreamExt};
use metalake::{Field, Ref, Start, Storage, Table, TableStream};
use metalake_errors::{InvalidChangeFeedRange, UnsupportedChangeFeedColumnChange};
use metalake_pg::records::LATEST;

use crate::write::TablePath;
use crate::{Error, Lake, Result};

pub type Changes = BoxStream<'static, Result<RecordBatch>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartAt {
    Snapshot,
    Latest,
    After(i64),
    Time(SystemTime),
}

pub struct Follower {
    stream: TableStream,
    storage: Storage,
    on: Ref,
    start: StartAt,
    before: Option<i64>,
    read: Arc<AtomicBool>,
}

impl Follower {
    pub fn schema(&self) -> SchemaRef {
        self.stream.schema().clone()
    }

    pub fn position(&self) -> Option<i64> {
        match self.read.load(Ordering::SeqCst) {
            true => self.stream.position(),
            false => self.before,
        }
    }

    pub fn reaches(&self) -> Option<i64> {
        self.stream.position()
    }

    pub async fn next(&mut self) -> Result<Option<Changes>> {
        if !self.read.load(Ordering::SeqCst) {
            self.stream = self.again().await?;
            self.read.store(true, Ordering::SeqCst);
        }
        let before = self.stream.position();
        let step = match self.stream.next().await {
            Err(e) if e.is("UNSUPPORTED_CHANGE_FEED_COLUMN_CHANGE") => {
                self.stream = self.reopen(e.to_string()).await?;
                self.stream.next().await?
            }
            taken => taken?,
        };
        let Some(step) = step else {
            return Ok(None);
        };
        self.before = before;
        let read = Arc::new(AtomicBool::new(step.tasks.is_empty()));
        self.read = read.clone();
        let opened: Vec<_> = step
            .tasks
            .into_iter()
            .map(|task| self.stream.open(task, &self.storage))
            .collect();
        let failed = Arc::new(AtomicBool::new(false));
        let rows = stream::iter(opened).flatten().map_err(Error::from).inspect_err({
            let failed = failed.clone();
            move |_| failed.store(true, Ordering::SeqCst)
        });
        let end = stream::once(async move {
            if !failed.load(Ordering::SeqCst) {
                read.store(true, Ordering::SeqCst);
            }
        })
        .filter_map(|()| async { None });
        Ok(Some(rows.chain(end).boxed()))
    }

    async fn again(&self) -> Result<TableStream> {
        let table = self.stream.table();
        Ok(match (self.before, self.stream.restart()) {
            (Some(position), _) => self.on.stream(table, Start::After(position)).await?,
            (None, Some(first)) => first,
            (None, None) => open(&self.on, table, self.start).await?,
        })
    }

    pub async fn wait(&mut self, interval: Duration) -> Result<Changes> {
        loop {
            if let Some(step) = self.next().await? {
                return Ok(step);
            }
            tokio::time::sleep(interval).await;
        }
    }

    async fn reopen(&self, why: String) -> Result<TableStream> {
        let read = self.stream.table();
        let now = self.on.table_at(read, LATEST).await?;
        let Some(position) = self.stream.position() else {
            return Err(metalake::Error::new(
                UnsupportedChangeFeedColumnChange::new(read.name()).problems(std::iter::once(why.clone())),
            ));
        };
        let refused = not_additive(read.fields(), now.fields());
        if !refused.is_empty() {
            return Err(Error::new(
                UnsupportedChangeFeedColumnChange::new(read.name())
                    .position(position)
                    .problems(refused.iter().map(ToString::to_string))
                    .not_additive(),
            ));
        }
        self.on.stream(&now, Start::After(position)).await
    }
}

async fn open(on: &Ref, table: &Table, start: StartAt) -> metalake::Result<TableStream> {
    match start {
        StartAt::Snapshot => on.stream(table, Start::Snapshot).await,
        StartAt::Latest => on.stream(table, Start::Latest).await,
        StartAt::After(seq) => on.stream(table, Start::After(seq)).await,
        StartAt::Time(time) => on.as_of(time).stream(table, Start::Latest).await,
    }
}

fn not_additive(before: &[Field], now: &[Field]) -> Vec<String> {
    let mut refused = Vec::new();
    for old in before {
        match now.iter().find(|f| f.field_id == old.field_id) {
            None => refused.push(format!("{} dropped", old.name)),
            Some(new) => {
                if new.name != old.name {
                    refused.push(format!("{} renamed to {}", old.name, new.name));
                }
                if new.ty != old.ty {
                    refused.push(format!("{} became {}", old.name, new.ty));
                }
                if new.parent_field_id != old.parent_field_id {
                    refused.push(format!("{} moved", old.name));
                }
                if new.required && !old.required {
                    refused.push(format!("{} became required", old.name));
                }
            }
        }
    }
    let order = |fields: &[Field]| {
        let mut kept: Vec<&Field> = fields
            .iter()
            .filter(|f| {
                before.iter().any(|old| old.field_id == f.field_id) && now.iter().any(|new| new.field_id == f.field_id)
            })
            .collect();
        kept.sort_by_key(|f| (f.parent_field_id, f.position));
        kept.iter().map(|f| f.field_id).collect::<Vec<_>>()
    };
    if order(before) != order(now) {
        refused.push("columns reordered".to_string());
    }
    let added = now
        .iter()
        .filter(|f| before.iter().all(|old| old.field_id != f.field_id));
    refused.extend(
        added
            .filter(|f| f.required)
            .map(|f| format!("{} added as required", f.name)),
    );
    refused
}

impl Lake {
    pub async fn follow(&self, path: &TablePath, start: StartAt) -> Result<Follower> {
        let (on, table) = self.table(path).await?;
        let storage = self.storage()?;
        let stream = open(&on, &table, start).await?;
        Ok(Follower {
            stream,
            storage,
            on,
            start,
            before: None,
            read: Arc::new(AtomicBool::new(true)),
        })
    }

    pub async fn changes(&self, path: &TablePath, after: i64, until: Option<i64>) -> Result<(SchemaRef, Changes)> {
        if until.is_some_and(|until| until < after) {
            return Err(Error::new(InvalidChangeFeedRange::new(
                path.to_string(),
                after,
                until.unwrap_or_default(),
            )));
        }
        let (on, table) = self.table(path).await?;
        let storage = self.storage()?;
        let changes = on.changes(&table, after, until).await?;
        let schema = changes.schema().clone();
        Ok((schema, changes.read(&storage).map_err(Error::from).boxed()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(field_id: i32, name: &str, ty: &str, required: bool) -> Field {
        Field {
            field_id,
            parent_field_id: None,
            position: field_id,
            name: name.into(),
            ty: ty.into(),
            required,
            doc: None,
            initial_default: None,
            write_default: None,
        }
    }

    #[test]
    fn additive_change_accepted() {
        let before = [field(1, "k", "long", true)];
        assert!(not_additive(&before, &before).is_empty(), "nothing changed");
        let wider = [field(1, "k", "long", true), field(2, "v", "string", false)];
        assert!(not_additive(&before, &wider).is_empty());
        let mut relaxed = wider.clone();
        relaxed[0].required = false;
        assert!(
            not_additive(&before, &relaxed).is_empty(),
            "a column may become nullable"
        );
    }

    #[test]
    fn other_changes_refused() {
        let before = [field(1, "k", "long", false), field(2, "v", "string", false)];
        let mut now = [field(1, "key", "int", true), field(3, "w", "string", true)];
        assert_eq!(
            not_additive(&before, &now),
            [
                "k renamed to key",
                "k became int",
                "k became required",
                "v dropped",
                "w added as required"
            ]
        );
        now[0] = field(1, "k", "long", false);
        now[0].parent_field_id = Some(9);
        assert!(not_additive(&before, &now).contains(&"k moved".to_string()));

        let mut swapped = before.clone();
        (swapped[0].position, swapped[1].position) = (2, 1);
        assert_eq!(not_additive(&before, &swapped), ["columns reordered"]);
        let mut wider = before.to_vec();
        wider.insert(1, field(3, "w", "string", false));
        (wider[1].position, wider[2].position) = (2, 3);
        assert!(
            not_additive(&before, &wider).is_empty(),
            "a column added between keeps the order"
        );
    }
}
