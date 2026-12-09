//! The life of a ref, one operation of two kinds. Reading and writing one is a statement, since a ref is a catalog.

use std::time::Duration;

use metalake::path::{check_ref_name, split_point};
use metalake::{Marks, Ref, RefRow, Table, TableName, Watch};
use metalake_errors::{InternalErrorLake, InvalidRefName, InvalidRefStart, RefNotFound};
use serde::Serialize;

use crate::{Error, Lake, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefKind {
    Branch,
    Tag,
}

impl RefKind {
    fn name(self) -> &'static str {
        match self {
            RefKind::Branch => "branch",
            RefKind::Tag => "tag",
        }
    }
}

/// What a ref is.
#[derive(Debug, Clone, Serialize)]
pub struct RefInfo {
    pub name: String,
    pub kind: String,
    pub parent: Option<String>,
    pub fork_seq: Option<i64>,
    pub created_seq: i64,
    pub protected: bool,
}

impl From<RefRow> for RefInfo {
    fn from(row: RefRow) -> Self {
        Self {
            name: row.name,
            kind: row.kind,
            parent: row.parent,
            fork_seq: row.fork_seq,
            created_seq: row.created_seq,
            protected: row.protected,
        }
    }
}

impl Lake {
    /// Every ref, or those of one kind.
    pub async fn refs(&self, kind: Option<RefKind>) -> Result<Vec<RefInfo>> {
        let rows = self.catalog.describe_refs().await?;
        let mut refs: Vec<RefInfo> = rows.into_iter().map(RefInfo::from).collect();
        if let Some(kind) = kind {
            refs.retain(|r| r.kind == kind.name());
        }
        Ok(refs)
    }

    /// The tables `on` sees at its head, each by its namespace and name.
    pub async fn tables(&self, on: &str) -> Result<Vec<TableName>> {
        let found = self.catalog.refs().await?.into_iter().find(|r| r.name() == on);
        let named = found.ok_or_else(|| Error::condition(RefNotFound::new(on)))?;
        Ok(named.tables().await?)
    }

    /// The lake's marks as they move: the first now, then each that differs, as the catalog notifies a change or as
    /// it is read again `every` so long (ADR 0007: what the UI shows of the catalog is kept as it is).
    pub async fn watch(&self, every: Duration) -> Result<Watch> {
        Ok(self.catalog.watch(every).await?)
    }

    /// The lake's marks as they move, as [`Lake::watch`] says them, from one watch every follower of this lake in the
    /// process shares: one listener, however many follow. What a server of many pages follows with.
    pub fn marks(&self, every: Duration) -> Marks {
        self.catalog.marks(every)
    }

    /// Whether a ref of this name exists.
    pub async fn has_ref(&self, name: &str) -> Result<bool> {
        Ok(self.catalog.refs().await?.iter().any(|r| r.name() == name))
    }

    /// A ref by its name, which must exist; or at a point, a commit sequence or a time (`name@1234`,
    /// `name@2026-11-04T10:00:00Z`), as `USE BRANCH … AS OF` leaves a session (I7). A ref's own name, `@` included
    /// before BR-4, comes first; the point is after the last `@`.
    pub async fn find_ref(&self, name: &str) -> Result<Ref> {
        let refs = self.catalog.refs().await?;
        let named = |name: &str| refs.iter().find(|r| r.name() == name).cloned();
        if let Some(found) = named(name) {
            return Ok(found);
        }
        if let Some((on, at)) = split_point(name)
            && let Some(found) = named(on)
        {
            // As the engine reads the point `AS OF` gives.
            return Ok(metalake_datafusion::ref_at(found, at)?);
        }
        Err(Error::condition(RefNotFound::new(name)))
    }

    /// A new ref, from `main` unless it says otherwise.
    pub async fn create_ref(&self, kind: RefKind, name: &str, from: Option<&str>) -> Result<RefInfo> {
        // BR-4, before the protocol refuses it: a wrong use, with nothing tried.
        check_ref_name(name).map_err(|e| Error::condition(InvalidRefName::new(name)))?;
        let from = self.source(from.unwrap_or("main")).await?;
        match kind {
            RefKind::Branch => from.create_branch(name).await?,
            RefKind::Tag => from.create_tag(name).await?,
        };
        let created = self.refs(None).await?.into_iter().find(|r| r.name == name);
        created.ok_or_else(|| Error::condition(InternalErrorLake::new_ref_not_found()))
    }

    /// Deletes a ref. Its name is never used again.
    pub async fn delete_ref(&self, kind: RefKind, name: &str) -> Result<()> {
        let named = match kind {
            RefKind::Branch => self.catalog.branch(name).await?,
            RefKind::Tag => self.catalog.tag(name).await?,
        };
        Ok(named.delete().await?)
    }

    /// The ref and point a new one starts from: `main`, or `main@1234`. A ref's own name, `@` included before BR-4,
    /// comes first, as in SQL. A time has no one sequence to start from, so it is refused here, with what to do.
    async fn source(&self, from: &str) -> Result<Ref> {
        let refs = self.catalog.refs().await?;
        let named = |name: &str| refs.iter().find(|r| r.name() == name);
        if let Some(on) = named(from) {
            return Ok(on.clone());
        }
        let (name, at) = split_point(from).ok_or_else(|| Error::condition(RefNotFound::new(from).from(from)))?;
        let on = named(name).ok_or_else(|| Error::condition(RefNotFound::new(name).from(from)))?;
        let seq = at
            .parse()
            .map_err(|_| Error::condition(InvalidRefStart::new(from).point(at).from(from)))?;
        Ok(on.at(seq))
    }
}

/// A table of a ref, by its name as every face reads one: `t`, `schema.t` or `catalog.schema.t` (I7).
pub async fn table(on: &Ref, name: &str) -> Result<Table> {
    let path = crate::TablePath::parse_on(name, on.name())?;
    let namespace: Vec<&str> = path.namespace.iter().map(String::as_str).collect();
    Ok(on.table(&namespace, &path.name).await?)
}
