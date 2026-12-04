use tokio_postgres::Client;

use crate::sources::{Kind, created, sources};
use crate::version::{FORMAT_VERSIONS, newer};
use crate::{Error, ErrorKind, Result, quote_ident};

#[derive(Debug, Clone)]
pub struct Roles {
    pub owner: String,
    pub writer: String,
    pub reader: String,
}

pub async fn init(client: &mut Client, schema: &str, warehouse: Option<&str>, roles: Option<&Roles>) -> Result<()> {
    // Before anything is created: a catalog there would have commits without a time (TT-1).
    crate::requirements::check_commit_time(&*client).await?;
    let q = quote_ident(schema);
    let tx = client.transaction().await?;
    tx.batch_execute(&format!(
        "select pg_advisory_xact_lock(hashtext('metalake.install')); \
         create schema {q}; set local search_path = {q}"
    ))
    .await?;
    for source in sources(schema, &[Kind::Table, Kind::Reference, Kind::Protocol]) {
        tx.batch_execute(&source.sql)
            .await
            .map_err(|e| Error::from(e).context(source.name))?;
    }
    if let Some(w) = warehouse {
        tx.execute(&format!("insert into {q}.meta values ('warehouse', $1)"), &[&w])
            .await?;
    }
    if let Some(r) = roles {
        tx.execute(
            &format!("select {q}.grant_roles($1, $2, $3)"),
            &[&r.owner, &r.writer, &r.reader],
        )
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub async fn migrate(client: &mut Client, schema: &str) -> Result<Option<i64>> {
    let q = quote_ident(schema);
    let tx = client.transaction().await?;
    tx.batch_execute(&format!(
        "select {q}.lock_ref(r.ref_id) from {q}.ref r order by r.ref_id"
    ))
    .await?;
    let meta = |key: &'static str| {
        let tx = &tx;
        let q = &q;
        async move {
            let row = tx
                .query_opt(&format!("select value from {q}.meta where key = $1"), &[&key])
                .await?;
            Ok::<_, Error>(row.map(|r| r.get::<_, String>(0)))
        }
    };
    let format = meta("format_version").await?;
    if !format.as_deref().is_some_and(|f| FORMAT_VERSIONS.contains(&f)) {
        return Err(Error::new(ErrorKind::Unsupported, format!("format_version {format:?}")));
    }
    let protocol = meta("protocol_version").await?;
    if newer(protocol.as_deref()) {
        return Err(Error::new(
            ErrorKind::Unsupported,
            format!("protocol_version {protocol:?} is newer"),
        ));
    }

    let installed = sources(schema, &[Kind::Reference, Kind::Protocol]);
    let mut drops = String::new();
    for (kind, name) in installed.iter().flat_map(|s| created(&s.sql)) {
        let name = name.trim_start_matches(&format!("{q}."));
        drops += &match kind {
            "function" => format!(
                "select format('drop function if exists %s cascade', p.oid::regprocedure) from pg_proc p \
                  where p.pronamespace = '{q}'::regnamespace and p.proname = '{name}' union all "
            ),
            kind => format!("select 'drop {kind} if exists {q}.{name} cascade' union all "),
        };
    }
    let statements: Vec<String> = tx
        .query(&format!("{drops}select 'select 1'"), &[])
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect();
    tx.batch_execute(&statements.join(";")).await?;
    tx.batch_execute(&format!("set local search_path = {q}")).await?;
    for source in installed {
        tx.batch_execute(&source.sql)
            .await
            .map_err(|e| Error::from(e).context(source.name))?;
    }
    let migrated: Option<i64> = tx.query_one("select migrate()", &[]).await?.get(0);

    let roles = (
        meta("owner_role").await?,
        meta("writer_role").await?,
        meta("reader_role").await?,
    );
    if let (Some(owner), Some(writer), Some(reader)) = roles {
        tx.execute(
            &format!("select {q}.grant_roles($1, $2, $3)"),
            &[&owner, &writer, &reader],
        )
        .await?;
    }
    tx.commit().await?;
    Ok(migrated)
}
