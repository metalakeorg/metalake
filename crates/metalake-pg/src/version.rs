//! What a catalog says of itself in `meta` (LAY-2): its versions, whether this SDK may read or write it (LAY-3,
//! LAY-5), and its warehouse.

use metalake_errors::{ProtocolVersionMismatch, UnsupportedFormatVersion};
use tokio_postgres::GenericClient;

use crate::{Error, Result, Session, quote_ident};

/// The format a catalog this SDK creates starts at.
pub const FORMAT_VERSION: &str = "0";
/// The formats this SDK reads and writes: `1` is a catalog with a name mapping, whose files may be read by name
/// (revision 0.5, ENG-3).
pub const FORMAT_VERSIONS: &[&str] = &["0", "1"];
/// The newest writer version this SDK writes (revision 0.9 and 0.10). A catalog with a newer one is read, never written.
pub const WRITER_VERSION: u32 = 5;
/// The protocol these sources install. `1` collects only what a table owns (OWN-1): a catalog that installed `0`
/// would delete files it only references. `2` refuses a ref's name with `@` (BR-4): a catalog that installed `1`
/// would create one through its own `create_ref`. `3` creates, drops and lists remote paths, and refuses a table or a
/// prefix that would own a path under one (RP-4): a catalog that installed `2` would commit them. `4` plans by a list of
/// ranges (STA-10): the `plan` of `3` takes one. Each is refused until migrated.
pub const PROTOCOL_VERSION: &str = "4";

/// The three versions of a catalog, as `versions()` answers them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Versions {
    pub format_version: String,
    pub writer_version: String,
    pub protocol_version: Option<String>,
}

impl Versions {
    /// Whether this SDK may write the catalog: a writer version it knows (LAY-5).
    pub fn writable(&self) -> bool {
        self.writer_version.parse::<u32>().is_ok_and(|v| v <= WRITER_VERSION)
    }
}

/// The versions of the catalog in `schema`.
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

/// Whether a catalog's protocol is ahead of these sources. One that is not a number is.
pub(crate) fn newer(protocol: Option<&str>) -> bool {
    let known: u64 = PROTOCOL_VERSION.parse().expect("the protocol's version is a number");
    protocol.is_some_and(|v| v.parse::<u64>().map_or(true, |v| v > known))
}

/// Where the catalog in `schema` puts the files of a table that names no location (LAY-2), if it says.
pub async fn warehouse(session: &impl Session, schema: &str) -> Result<Option<String>> {
    let select = format!("select value from {}.meta where key = 'warehouse'", quote_ident(schema));
    let row = session
        .client()
        .query_opt(&select, &[])
        .await
        .map_err(crate::entrada::postgres)?;
    Ok(row.map(|r| r.get(0)))
}

/// The versions of the catalog in `schema`, refused unless this SDK speaks them (LAY-3): the format it knows, and
/// the protocol it installs. A catalog installed by an older SDK is refused until it is migrated.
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
