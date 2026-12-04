use std::time::Duration;

use metalake::path::{check_ref_name, split_point};
use metalake::{Ref, RefRow, Table, TableName, Watch};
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
    pub async fn refs(&self, kind: Option<RefKind>) -> Result<Vec<RefInfo>> {
        let rows = self.catalog.describe_refs().await?;
        let mut refs: Vec<RefInfo> = rows.into_iter().map(RefInfo::from).collect();
        if let Some(kind) = kind {
            refs.retain(|r| r.kind == kind.name());
        }
        Ok(refs)
    }

    pub async fn tables(&self, on: &str) -> Result<Vec<TableName>> {
        let found = self.catalog.refs().await?.into_iter().find(|r| r.name() == on);
        let named = found.ok_or_else(|| Error::usage(format!("no ref {on}")))?;
        Ok(named.tables().await?)
    }

    pub async fn watch(&self, every: Duration) -> Result<Watch> {
        Ok(self.catalog.watch(every).await?)
    }

    pub async fn has_ref(&self, name: &str) -> Result<bool> {
        Ok(self.catalog.refs().await?.iter().any(|r| r.name() == name))
    }

    pub async fn find_ref(&self, name: &str) -> Result<Ref> {
        let refs = self.catalog.refs().await?;
        let named = |name: &str| refs.iter().find(|r| r.name() == name).cloned();
        if let Some(found) = named(name) {
            return Ok(found);
        }
        if let Some((on, at)) = split_point(name)
            && let Some(found) = named(on)
        {
            return Ok(metalake_datafusion::ref_at(found, at)?);
        }
        Err(Error::failed(format!("no ref {name}")))
    }

    pub async fn create_ref(&self, kind: RefKind, name: &str, from: Option<&str>) -> Result<RefInfo> {
        // BR-4, before the protocol refuses it: a wrong use, with nothing tried.
        check_ref_name(name).map_err(|e| Error::usage(e.to_string()))?;
        let from = self.source(from.unwrap_or("main")).await?;
        match kind {
            RefKind::Branch => from.create_branch(name).await?,
            RefKind::Tag => from.create_tag(name).await?,
        };
        let created = self.refs(None).await?.into_iter().find(|r| r.name == name);
        created.ok_or_else(|| Error::failed(format!("no ref {name}")))
    }

    pub async fn delete_ref(&self, kind: RefKind, name: &str) -> Result<()> {
        let named = match kind {
            RefKind::Branch => self.catalog.branch(name).await?,
            RefKind::Tag => self.catalog.tag(name).await?,
        };
        Ok(named.delete().await?)
    }

    async fn source(&self, from: &str) -> Result<Ref> {
        let refs = self.catalog.refs().await?;
        let named = |name: &str| refs.iter().find(|r| r.name() == name);
        if let Some(on) = named(from) {
            return Ok(on.clone());
        }
        let (name, at) = split_point(from).ok_or_else(|| Error::failed(format!("no ref {from}")))?;
        let on = named(name).ok_or_else(|| Error::failed(format!("no ref {name}")))?;
        let seq = at.parse().map_err(|_| {
            Error::usage(format!(
                "{from}: a ref starts from a sequence, which `metalake log` shows"
            ))
        })?;
        Ok(on.at(seq))
    }
}

pub async fn table(on: &Ref, name: &str) -> Result<Table> {
    let path = crate::TablePath::parse_on(name, on.name())?;
    let namespace: Vec<&str> = path.namespace.iter().map(String::as_str).collect();
    Ok(on.table(&namespace, &path.name).await?)
}
