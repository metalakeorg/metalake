use metalake_errors::{ProtocolVersionMismatch, UnsupportedFormatVersion};
use tokio_postgres::GenericClient;

use crate::{Error, Result, Session, quote_ident};

pub const FORMAT_VERSION: &str = "0";
pub const FORMAT_VERSIONS: &[&str] = &["0", "1"];
pub const WRITER_VERSION: u32 = 5;
pub const PROTOCOL_VERSION: &str = "4";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Versions {
    pub format_version: String,
    pub writer_version: String,
    pub protocol_version: Option<String>,
}

impl Versions {
    pub fn writable(&self) -> bool {
        self.writer_version.parse::<u32>().is_ok_and(|v| v <= WRITER_VERSION)
    }
}

pub async fn versions(session: &impl Session, schema: &str) -> Result<Versions> {
    let row = session
        .client()
        .query_one(&format!("select * from {}.versions()", quote_ident(schema)), &[])
        .await
        .map_err(crate::entrada::postgres)?;
    Ok(Versions {
        format_version: row.get("format_version"),
        writer_version: row.get("writer_version"),
        protocol_version: row.get("protocol_version"),
    })
}

pub(crate) fn newer(protocol: Option<&str>) -> bool {
    let known: u64 = PROTOCOL_VERSION.parse().expect("the protocol's version is a number");
    protocol.is_some_and(|v| v.parse::<u64>().map_or(true, |v| v > known))
}

pub async fn warehouse(session: &impl Session, schema: &str) -> Result<Option<String>> {
    let select = format!("select value from {}.meta where key = 'warehouse'", quote_ident(schema));
    let row = session
        .client()
        .query_opt(&select, &[])
        .await
        .map_err(crate::entrada::postgres)?;
    Ok(row.map(|r| r.get(0)))
}

pub async fn check_versions(session: &impl Session, schema: &str) -> Result<Versions> {
    let found = versions(session, schema).await?;
    if !FORMAT_VERSIONS.contains(&found.format_version.as_str()) {
        return Err(Error::new(
            UnsupportedFormatVersion::new(schema)
                .format_version(&found.format_version)
                .known(FORMAT_VERSIONS.iter().map(|v| (*v).to_owned()).collect::<Vec<_>>()),
        ));
    }
    if found.protocol_version.as_deref() != Some(PROTOCOL_VERSION) {
        let action = match newer(found.protocol_version.as_deref()) {
            true => "the catalog is ahead of this client: upgrade it",
            false => "run `metalake migrate`",
        };
        return Err(Error::new(
            ProtocolVersionMismatch::new(action, found.protocol_version.clone().unwrap_or_default())
                .protocol_version(PROTOCOL_VERSION),
        ));
    }
    Ok(found)
}
