//! Engines a lake's faces send statements to: a cluster elsewhere, such as Trino, Spark or Flink, that reaches the lake through
//! its Iceberg REST server. Each is named once in the lake's `metalake.toml`, `[engines.<name>]`, with where it answers and
//! who asks; a secret is never written there, only the variable of the environment that holds it.
//!
//! Naming an engine reaches nothing: it is written whether or not the engine runs, or reaches the lake. What it takes
//! to send it a statement is checked when one is sent, and by `check`.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, BooleanArray, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::{Error, Result};

mod flink;
mod local;
mod spark;
mod trino;
mod using;

pub use flink::Flink;
use local::run_local;
pub use local::{LOCAL, LocalFailure, LocalRunner, how_it_ended, set_local_runner};
use metalake_errors::{
    CannotSendCredentialUnencrypted, Cause, EngineNotFound, EngineRefMismatch, InvalidEngineCredential,
    InvalidEngineIcebergServerUrl, InvalidEngineName, InvalidEngineOptionValue, InvalidEngineUrl,
    UnexpectedEngineOption, UnexpectedEngineUrlPart, UnsupportedEnginePoint,
};
pub use spark::Spark;
pub use trino::Trino;
pub use using::{OWN, Using, UsingOf, using_of};
pub(crate) use using::{Placed, place};

/// An engine the lake names, ready to be sent statements.
#[derive(Debug, Clone)]
pub enum Remote {
    Trino(Trino),
    Spark(Spark),
    Flink(Flink),
}

impl Remote {
    /// The engine `config` names: its secret is read from the environment now, and nothing is sent yet.
    pub fn new(name: &str, config: &EngineConfig) -> Result<Self> {
        match config.kind {
            EngineKind::Trino => Ok(Self::Trino(Trino::new(name, config)?)),
            EngineKind::Spark => Ok(Self::Spark(Spark::new(name, config)?)),
            EngineKind::Flink => Ok(Self::Flink(Flink::new(name, config)?)),
        }
    }

    /// Runs one statement on it, and answers its rows.
    pub async fn sql(&self, text: &str) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        match self {
            Self::Trino(trino) => trino.sql(text).await,
            Self::Spark(spark) => spark.sql(text).await,
            Self::Flink(flink) => flink.sql(text).await,
        }
    }

    /// The lake's catalog in it.
    pub fn catalog(&self) -> &str {
        match self {
            Self::Trino(trino) => trino.catalog(),
            Self::Spark(_) | Self::Flink(_) => OWN_NAMES,
        }
    }

    /// Whether each of the two links a statement takes holds, apart: this side reaches the engine and is let in, and
    /// the engine reaches the lake, through the lake's Iceberg server, as its catalog. The second is not asked when
    /// the first fails.
    pub async fn check(&self) -> Checked {
        if let Self::Flink(flink) = self {
            // Not a query: one, in streaming, is refused.
            let engine = Link::of(flink.sql("SHOW CATALOGS").await);
            let lake = match &engine {
                Link::Holds(_) => flink_check_lake(flink).await,
                _ => Link::NotAsked(NotAsked::EngineNotReached),
            };
            return Checked { engine, lake };
        }
        if let Self::Spark(spark) = self {
            let engine = Link::of(spark.sql("select 1").await);
            let lake = match &engine {
                Link::Holds(_) => spark.check_lake().await,
                _ => Link::NotAsked(NotAsked::EngineNotReached),
            };
            return Checked { engine, lake };
        }
        let engine = Link::of(self.sql("select 1").await);
        let lake = match &engine {
            Link::Holds(_) => match self.sql(&format!("show schemas from {}", self.catalog())).await {
                Ok((_, batches)) => {
                    let schemas: usize = batches.iter().map(RecordBatch::num_rows).sum();
                    Link::Holds(vec![
                        ("catalog", self.catalog().to_string()),
                        ("schemas", schemas.to_string()),
                    ])
                }
                Err(e) => Link::Fails(e),
            },
            _ => Link::NotAsked(NotAsked::EngineNotReached),
        };
        Checked { engine, lake }
    }
}

/// What `check` found of one link.
#[derive(Debug, Clone)]
pub enum Link {
    /// It holds: what was found, as values.
    Holds(Vec<(&'static str, String)>),
    /// It does not hold: its condition.
    Fails(Error),
    /// It was not asked.
    NotAsked(NotAsked),
}

/// Why a link was not asked: a state, not a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotAsked {
    /// The link before it does not hold.
    EngineNotReached,
    /// The engine names no `lake_url` to ask.
    NoLakeUrl,
}

impl Link {
    /// A link whose statement answered, or failed.
    fn of<T>(answered: Result<T>) -> Self {
        match answered {
            Ok(_) => Self::Holds(Vec::new()),
            Err(e) => Self::Fails(e),
        }
    }

    /// Whether it holds.
    pub fn holds(&self) -> bool {
        matches!(self, Self::Holds(_))
    }

    /// The condition of a link that does not hold.
    pub fn condition(&self) -> Option<String> {
        match self {
            Self::Fails(e) => Some(e.condition().name().to_string()),
            _ => None,
        }
    }

    /// What was found, dry: `holds[, <name> <value>]…`, a failure's message, or `not asked: <why>`.
    pub fn said(&self) -> String {
        match self {
            Self::Holds(found) => {
                let mut said = "holds".to_string();
                for (name, value) in found {
                    said.push_str(", ");
                    said.push_str(name);
                    said.push(' ');
                    said.push_str(value);
                }
                said
            }
            Self::Fails(e) => e.to_string(),
            Self::NotAsked(NotAsked::EngineNotReached) => "not asked: engine not reached".to_string(),
            Self::NotAsked(NotAsked::NoLakeUrl) => "not asked: no lake_url".to_string(),
        }
    }
}

/// What `check` found of each link.
#[derive(Debug, Clone)]
pub struct Checked {
    /// This side → the engine.
    pub engine: Link,
    /// The engine → the lake, through its Iceberg server.
    pub lake: Link,
}

impl Checked {
    pub fn holds(&self) -> bool {
        self.engine.holds() && self.lake.holds()
    }

    /// As rows: a link each, whether it holds, and what was found.
    pub fn rows(&self, name: &str) -> Result<(SchemaRef, RecordBatch)> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("link", DataType::Utf8, false),
            Field::new("holds", DataType::Boolean, false),
            Field::new("said", DataType::Utf8, false),
            Field::new("condition", DataType::Utf8, true),
        ]));
        let links = [
            (format!("metalake -> {name}"), &self.engine),
            (format!("{name} -> lake"), &self.lake),
        ];
        let columns: Vec<ArrayRef> = vec![
            Arc::new(links.iter().map(|(l, _)| Some(l.clone())).collect::<StringArray>()),
            Arc::new(links.iter().map(|(_, l)| Some(l.holds())).collect::<BooleanArray>()),
            Arc::new(links.iter().map(|(_, l)| Some(l.said())).collect::<StringArray>()),
            Arc::new(links.iter().map(|(_, l)| l.condition()).collect::<StringArray>()),
        ];
        Ok((
            schema.clone(),
            RecordBatch::try_new(schema, columns).map_err(|e| {
                metalake_errors_transport::report::Report::new(metalake_errors::ArrowBatchBuildFailed::new(
                    metalake_errors::Cause::of(e),
                ))
            })?,
        ))
    }
}

/// The catalog the lake is in an engine, unless its entry names another: what `metalake iceberg connect` names it.
pub const CATALOG: &str = "lake";

/// What the catalog of an engine MetaLake gives the lake's catalogs to (Spark, Flink) is, as rows show it: each of
/// the lake's, by its own name.
const OWN_NAMES: &str = "the lake's, by their names";

/// The kinds of engine a lake can send statements to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EngineKind {
    Trino,
    /// Through Spark Connect.
    Spark,
    /// Through Flink's SQL Gateway.
    Flink,
}

impl EngineKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Trino => "trino",
            Self::Spark => "spark",
            Self::Flink => "flink",
        }
    }

    pub fn parse(name: &str) -> Result<Self> {
        match name {
            "trino" => Ok(Self::Trino),
            "spark" => Ok(Self::Spark),
            "flink" => Ok(Self::Flink),
            other => Err(Error::new(
                InvalidEngineOptionValue::new(name).value(other).unsupported_value(),
            )),
        }
    }
}

/// How Flink runs what it is sent: its own default, streaming, unless an engine says batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RuntimeMode {
    Streaming,
    Batch,
}

impl RuntimeMode {
    pub fn name(self) -> &'static str {
        match self {
            Self::Streaming => "streaming",
            Self::Batch => "batch",
        }
    }

    pub fn parse(name: &str) -> Result<Self> {
        match name {
            "streaming" => Ok(Self::Streaming),
            "batch" => Ok(Self::Batch),
            other => Err(Error::new(
                InvalidEngineOptionValue::new(name).value(other).unsupported_value(),
            )),
        }
    }
}

/// An engine as `[engines.<name>]` holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineConfig {
    #[serde(rename = "type")]
    pub kind: EngineKind,
    /// Where it answers: Trino's coordinator, `https://trino.example:8443`; Spark Connect's server,
    /// `sc://spark.example:15002`; Flink's SQL Gateway, `https://flink.example:8083`.
    pub url: String,
    /// Who asks, as the engine knows them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    /// The variable of the environment that holds a bearer token for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    /// The variable of the environment that holds the user's password for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_env: Option<String>,
    /// The lake's catalog in the engine; [`CATALOG`] when not given. Not Spark's: there each of the lake's catalogs is
    /// set on the session by its own name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    /// Where the engine reaches the lake's Iceberg REST server, when MetaLake sets the lake's catalogs on it (Spark's):
    /// a server elsewhere, `metalake iceberg serve`; when not given, the one this lake starts on this machine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lake_url: Option<String>,
    /// How Flink runs statements, `streaming` or `batch`: Flink's own default, streaming, when not given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<RuntimeMode>,
}

impl EngineConfig {
    /// Refuses what could never be asked: a URL its kind does not take, a password with no user, two secrets.
    pub fn validate(&self) -> Result<()> {
        match self.kind {
            EngineKind::Trino => {
                let url = Url::parse(&self.url).map_err(|e| {
                    Error::new(
                        InvalidEngineUrl::new(format!("{:?}", self.kind).to_lowercase())
                            .url(&self.url)
                            .cause(Cause::of(e))
                            .malformed(),
                    )
                })?;
                if !matches!(url.scheme(), "http" | "https") {
                    return Err(Error::new(
                        InvalidEngineUrl::new(format!("{:?}", self.kind).to_lowercase())
                            .url(&self.url)
                            .unsupported_scheme(),
                    ));
                }
                if self.lake_url.is_some() {
                    return Err(Error::new(
                        UnexpectedEngineOption::new("lake_url").engine_type(format!("{:?}", self.kind).to_lowercase()),
                    ));
                }
            }
            EngineKind::Flink => {
                let url = Url::parse(&self.url).map_err(|e| {
                    Error::new(
                        InvalidEngineUrl::new(format!("{:?}", self.kind).to_lowercase())
                            .url(&self.url)
                            .cause(Cause::of(e))
                            .malformed(),
                    )
                })?;
                if !matches!(url.scheme(), "http" | "https") {
                    return Err(Error::new(
                        InvalidEngineUrl::new(format!("{:?}", self.kind).to_lowercase())
                            .url(&self.url)
                            .unsupported_scheme(),
                    ));
                }
                let given = [
                    ("user", !url.username().is_empty()),
                    ("password", url.password().is_some()),
                    ("query", url.query().is_some()),
                ];
                if let Some(part) = given.into_iter().find_map(|(part, given)| given.then_some(part)) {
                    return Err(Error::new(
                        UnexpectedEngineUrlPart::new(part).engine_type(format!("{:?}", self.kind).to_lowercase()),
                    ));
                }
                let local = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
                if self.token_env.is_some() && url.scheme() != "https" && !local {
                    return Err(Error::new(CannotSendCredentialUnencrypted::new(
                        format!("{:?}", self.kind).to_lowercase(),
                    )));
                }
                if self.password_env.is_some() || self.user.is_some() {
                    return Err(Error::new(
                        UnexpectedEngineOption::new("user").engine_type(format!("{:?}", self.kind).to_lowercase()),
                    ));
                }
                if self.catalog.is_some() {
                    return Err(Error::new(
                        UnexpectedEngineOption::new("catalog").engine_type(format!("{:?}", self.kind).to_lowercase()),
                    ));
                }
                lake_url(self.lake_url.as_deref())?;
            }
            EngineKind::Spark => {
                let endpoint = spark::Endpoint::parse(&self.url)?;
                if self.token_env.is_some() && !endpoint.tls() && !endpoint.is_local() {
                    return Err(Error::new(CannotSendCredentialUnencrypted::new(
                        format!("{:?}", self.kind).to_lowercase(),
                    )));
                }
                lake_url(self.lake_url.as_deref())?;
                if self.password_env.is_some() {
                    return Err(Error::new(
                        UnexpectedEngineOption::new("password").engine_type(format!("{:?}", self.kind).to_lowercase()),
                    ));
                }
                if self.catalog.is_some() {
                    return Err(Error::new(
                        UnexpectedEngineOption::new("catalog").engine_type(format!("{:?}", self.kind).to_lowercase()),
                    ));
                }
            }
        }
        if self.mode.is_some() && self.kind != EngineKind::Flink {
            return Err(Error::new(
                UnexpectedEngineOption::new("mode").engine_type(format!("{:?}", self.kind).to_lowercase()),
            ));
        }
        if self.token_env.is_some() && self.password_env.is_some() {
            return Err(Error::new(
                InvalidEngineCredential::new(format!("{:?}", self.kind).to_lowercase()).ambiguous(),
            ));
        }
        if self.password_env.is_some() && self.user.is_none() {
            return Err(Error::new(
                InvalidEngineCredential::new(format!("{:?}", self.kind).to_lowercase()).missing_user(),
            ));
        }
        if self.kind == EngineKind::Trino && self.user.is_none() {
            return Err(Error::new(
                InvalidEngineCredential::new(format!("{:?}", self.kind).to_lowercase()).missing_user(),
            ));
        }
        for variable in [&self.token_env, &self.password_env].into_iter().flatten() {
            if variable.is_empty() || variable.contains('=') {
                return Err(Error::new(
                    InvalidEngineOptionValue::new(variable)
                        .variable(variable)
                        .invalid_variable_name(),
                ));
            }
        }
        Ok(())
    }

    /// The lake's catalog in the engine.
    pub fn catalog(&self) -> &str {
        match self.kind {
            EngineKind::Trino => self.catalog.as_deref().unwrap_or(CATALOG),
            EngineKind::Spark | EngineKind::Flink => OWN_NAMES,
        }
    }

    /// How it signs in, as a person reads it: never the secret.
    pub fn auth(&self) -> String {
        match (&self.token_env, &self.password_env) {
            (Some(token), _) => format!("token from ${token}"),
            (None, Some(password)) => format!("password from ${password}"),
            (None, None) => "none".into(),
        }
    }
}

/// ENGINE_NOT_FOUND for `name`, with the engines the lake's file names when it names any.
pub(crate) fn engine_not_found(name: &str, names: Vec<String>) -> EngineNotFound {
    let missing = EngineNotFound::new(name.to_string());
    if names.is_empty() {
        missing
    } else {
        missing.engines(names)
    }
}

/// Refuses a lake server's url that is not http or https.
fn lake_url(lake_url: Option<&str>) -> Result<()> {
    let Some(lake_url) = lake_url else {
        return Ok(());
    };
    let parsed = Url::parse(lake_url).map_err(|e| {
        Error::new(
            InvalidEngineIcebergServerUrl::new(lake_url, lake_url)
                .cause(Cause::of(e))
                .malformed(),
        )
    })?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(Error::new(
            InvalidEngineIcebergServerUrl::new(lake_url, lake_url).unsupported_scheme(),
        ));
    }
    Ok(())
}

/// The engines a lake names, by name.
pub type Engines = BTreeMap<String, EngineConfig>;

/// The engines a session has sent statements to, by name, each with the entry it was made from, kept for the
/// session's life: a Spark keeps its sessions in it, and what a statement set there holds for the next. An entry the
/// file says otherwise now, replaced, makes the engine anew.
pub(crate) type Remotes = Arc<std::sync::Mutex<BTreeMap<String, (EngineConfig, Remote)>>>;

/// One statement `USING` an engine, on `lake`, the session reading `on`: a local engine, run in a process of its own and
/// connected to `on` (I6), or one the lake's file names, sent the statement. A local engine's name is never another's.
pub(crate) async fn run_using(
    lake: &crate::Lake,
    on: &str,
    using: &Using,
    remotes: &Remotes,
) -> Result<crate::Prepared> {
    if LOCAL.contains(&using.engine.as_str()) {
        return run_local(lake, on, using).await;
    }
    let engines = lake.engines()?;
    let Some(config) = engines.get(&using.engine) else {
        return Err(Error::new(
            engine_not_found(&using.engine, engines.keys().cloned().collect()).using(),
        ));
    };
    let remote = {
        let mut held = remotes.lock().unwrap_or_else(|e| e.into_inner());
        match held.get(&using.engine) {
            Some((made_from, remote)) if made_from == config => remote.clone(),
            _ => {
                let remote = Remote::new(&using.engine, config)?;
                held.insert(using.engine.clone(), (config.clone(), remote.clone()));
                remote
            }
        }
    };
    let (schema, batches) = match &remote {
        // Trino was connected to the lake's catalog by whoever runs it, on the ref they chose (`metalake iceberg connect
        // --ref`): MetaLake cannot move it, and on another ref than `main` it would answer for that one without a word.
        Remote::Trino(trino) => {
            if on != crate::MAIN {
                return Err(Error::new(EngineRefMismatch::new(on, &using.engine, on, crate::MAIN)));
            }
            trino.sql(&using.sql).await?
        }
        // Spark is given the lake's catalogs on `on` by MetaLake itself.
        Remote::Spark(spark) => {
            if on.contains('@') {
                return Err(Error::new(UnsupportedEnginePoint::new(on, using.engine.to_string())));
            }
            let catalogs = spark_catalogs(lake, on, config).await?;
            spark.sql_on(on, &catalogs, &using.sql).await?
        }
        // Flink is given the lake's catalogs on `on` by MetaLake itself, as Spark is.
        Remote::Flink(flink) => {
            if on.contains('@') {
                return Err(Error::new(UnsupportedEnginePoint::new(on, using.engine.to_string())));
            }
            let catalogs = flink_catalogs(lake, on, config).await?;
            flink.sql_on(on, &catalogs, &using.sql).await?
        }
    };
    crate::Prepared::from_batches(schema, batches)
}

/// Each of the lake's catalogs on `on`, as Spark's session is given it: the Spark profile's catalog under the catalog's
/// own name, asking the lake's Iceberg server for that catalog on `on`, keeping no table it loaded, since MetaLake's
/// own statements write the same tables between Spark's. Its server is the one `config` names, or this lake's on this
/// machine; the jars and extensions a profile starts Spark with are the server's own, not set here.
async fn spark_catalogs(lake: &crate::Lake, on: &str, config: &EngineConfig) -> Result<Vec<spark::CatalogSettings>> {
    let settings = lake_catalogs(lake, on, config, crate::iceberg::Engine::Spark)
        .await?
        .into_iter()
        .map(|(catalog, profile)| {
            let mut settings: Vec<(String, String)> = profile.properties.into_iter().collect();
            settings.push((format!("spark.sql.catalog.{catalog}.cache-enabled"), "false".into()));
            (catalog, settings)
        })
        .collect::<Vec<_>>();
    Ok(settings)
}

/// Each of the lake's catalogs on `on`, as Flink's session is given it: `CREATE CATALOG` under the catalog's own name,
/// quoted (`default` is a word Flink's SQL keeps), from Flink's profile, keeping no table it loaded. The jars Flink
/// starts with are the Gateway's own, not set here.
async fn flink_catalogs(lake: &crate::Lake, on: &str, config: &EngineConfig) -> Result<Vec<flink::CatalogStatement>> {
    Ok(lake_catalogs(lake, on, config, crate::iceberg::Engine::Flink)
        .await?
        .into_iter()
        .map(|(catalog, mut profile)| {
            profile.properties.insert("cache-enabled".into(), "false".into());
            let made = create_catalog(&catalog, &profile.properties);
            (catalog, made)
        })
        .collect())
}

/// `CREATE CATALOG `name` WITH ('type' = …, …)`, `type` first as Flink's documents write it.
fn create_catalog(name: &str, properties: &BTreeMap<String, String>) -> String {
    let literal = |value: &str| format!("'{}'", value.replace('\'', "''"));
    let with = properties
        .get_key_value("type")
        .into_iter()
        .chain(properties.iter().filter(|(key, _)| key.as_str() != "type"))
        .map(|(key, value)| format!("{} = {}", literal(key), literal(value)))
        .collect::<Vec<_>>()
        .join(", ");
    format!("CREATE CATALOG `{}` WITH ({with})", name.replace('`', "``"))
}

/// The lake's catalogs on `on`, `default` always among them, each with `engine`'s profile asking the lake's Iceberg
/// server for that catalog on `on`. The server is the one `config` names, or this lake's on this machine.
async fn lake_catalogs(
    lake: &crate::Lake,
    on: &str,
    config: &EngineConfig,
    engine: crate::iceberg::Engine,
) -> Result<Vec<(String, crate::iceberg::Profile)>> {
    let iceberg = lake.iceberg();
    let target = match &config.lake_url {
        Some(url) => iceberg.target_at(url)?,
        None => iceberg.target().await?,
    };
    let mut names = crate::catalogs_sql::catalogs(&lake.find_ref(on).await?).await?;
    if !names.iter().any(|c| c == metalake::path::DEFAULT_CATALOG) {
        names.insert(0, metalake::path::DEFAULT_CATALOG.to_string());
    }
    catalog_profiles(engine, &target, on, names)
}

/// Each catalog of `names`, with `engine`'s profile asking `target`'s server for that catalog on `on`, under the
/// catalog's own name: what the engines MetaLake connects are given, here or elsewhere, so that `ventas.eu.t` is the
/// same table in each of them.
fn catalog_profiles(
    engine: crate::iceberg::Engine,
    target: &crate::iceberg::Target,
    on: &str,
    names: Vec<String>,
) -> Result<Vec<(String, crate::iceberg::Profile)>> {
    names
        .into_iter()
        .map(|catalog| {
            let profile = crate::iceberg::profile(engine, &catalog, &target.clone().on(on).in_catalog(&catalog))?;
            Ok((catalog, profile))
        })
        .collect()
}

/// Whether Flink reaches the lake's Iceberg server, as its `lake_url` names it: a catalog of its own on a session of
/// its own, `metalake_check`, asked for the lake's databases on `main`.
async fn flink_check_lake(flink: &Flink) -> Link {
    let Some(lake_url) = flink.lake_url() else {
        return Link::NotAsked(NotAsked::NoLakeUrl);
    };
    let mut properties = BTreeMap::from([
        ("type".to_string(), "iceberg".to_string()),
        ("catalog-type".to_string(), "rest".to_string()),
        ("uri".to_string(), lake_url.to_string()),
        ("cache-enabled".to_string(), "false".to_string()),
    ]);
    if let Some(token) = std::env::var(crate::SHUTDOWN_TOKEN).ok().filter(|t| !t.is_empty()) {
        properties.insert("token".into(), token);
    }
    let catalog = "metalake_check";
    let on = "metalake check";
    let answered = flink
        .sql_on(
            on,
            &[(catalog.to_string(), create_catalog(catalog, &properties))],
            &format!("SHOW DATABASES IN `{catalog}`"),
        )
        .await;
    flink.close_session(on);
    match answered {
        Ok((_, batches)) => {
            let databases: usize = batches.iter().map(RecordBatch::num_rows).sum();
            Link::Holds(vec![
                ("url", lake_url.to_string()),
                ("databases", databases.to_string()),
            ])
        }
        Err(e) => Link::Fails(e),
    }
}

/// One statement on the engine the lake names, on `main`, as `USING <name>` sends it from a session of its own: for
/// Spark, the lake's catalogs set on it first. What `Engine.sql` runs.
pub async fn sql_on_engine(lake: &crate::Lake, name: &str, text: &str) -> Result<crate::Prepared> {
    let using = Using {
        engine: name.to_string(),
        sql: text.to_string(),
    };
    run_using(lake, crate::MAIN, &using, &Remotes::default()).await
}

/// Refuses a name `USING` could not take bare: lowercase letters, digits and `_`, not first a digit.
pub fn check_engine_name(name: &str) -> Result<()> {
    if LOCAL.contains(&name) {
        return Err(Error::new(InvalidEngineName::new(name).reserved()));
    }
    if name == using::OWN {
        return Err(Error::new(InvalidEngineName::new(name).reserved()));
    }
    let mut chars = name.chars();
    let first = chars.next().is_some_and(|c| c.is_ascii_lowercase() || c == '_');
    if first && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') {
        Ok(())
    } else {
        Err(Error::new(InvalidEngineName::new(name).malformed()))
    }
}

/// Engines as rows: what `metalake engine list` answers.
pub fn engine_rows(engines: &Engines) -> Result<(SchemaRef, RecordBatch)> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("type", DataType::Utf8, false),
        Field::new("url", DataType::Utf8, false),
        Field::new("user", DataType::Utf8, true),
        Field::new("auth", DataType::Utf8, false),
        Field::new("catalog", DataType::Utf8, false),
        Field::new("lake_url", DataType::Utf8, true),
        Field::new("mode", DataType::Utf8, true),
    ]));
    let column = |f: &dyn Fn(&str, &EngineConfig) -> Option<String>| -> ArrayRef {
        Arc::new(engines.iter().map(|(name, e)| f(name, e)).collect::<StringArray>())
    };
    let columns = vec![
        column(&|name, _| Some(name.to_string())),
        column(&|_, e| Some(e.kind.name().to_string())),
        column(&|_, e| Some(e.url.clone())),
        column(&|_, e| e.user.clone()),
        column(&|_, e| Some(e.auth())),
        column(&|_, e| Some(e.catalog().to_string())),
        column(&|_, e| e.lake_url.clone()),
        column(&|_, e| e.mode.map(|m| m.name().to_string())),
    ];
    Ok((
        schema.clone(),
        RecordBatch::try_new(schema, columns).map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::ArrowBatchBuildFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trino() -> EngineConfig {
        EngineConfig {
            kind: EngineKind::Trino,
            url: "https://trino.example:8443".into(),
            user: Some("ana".into()),
            token_env: Some("TRINO_TOKEN".into()),
            password_env: None,
            catalog: None,
            lake_url: None,
            mode: None,
        }
    }

    #[test]
    fn an_engine_reads_as_written() {
        let text =
            "type = \"trino\"\nurl = \"https://trino.example:8443\"\nuser = \"ana\"\ntoken_env = \"TRINO_TOKEN\"\n";
        let read: EngineConfig = toml::from_str(text).unwrap();
        assert_eq!(read, trino());
        assert_eq!(toml::to_string(&read).unwrap(), text);
        assert_eq!(read.catalog(), "lake");
        assert_eq!(read.auth(), "token from $TRINO_TOKEN");
    }

    #[test]
    fn an_engine_of_an_unknown_type_or_field_is_refused() {
        assert!(toml::from_str::<EngineConfig>("type = \"oracle\"\nurl = \"https://x\"\n").is_err());
        assert!(toml::from_str::<EngineConfig>("type = \"trino\"\nurl = \"https://x\"\ntoken = \"s\"\n").is_err());
    }

    #[test]
    fn what_could_never_be_asked_is_refused() {
        let with = |f: &dyn Fn(&mut EngineConfig)| {
            let mut e = trino();
            f(&mut e);
            e.validate()
        };
        assert!(with(&|_| {}).is_ok());
        assert!(with(&|e| e.url = "ftp://trino".into()).is_err());
        assert!(with(&|e| e.url = "not a url".into()).is_err());
        assert!(with(&|e| e.password_env = Some("P".into())).is_err(), "two secrets");
        assert!(with(&|e| e.user = None).is_err(), "Trino asks who runs");
        assert!(with(&|e| e.token_env = Some("A=B".into())).is_err());
    }

    fn spark() -> EngineConfig {
        EngineConfig {
            kind: EngineKind::Spark,
            url: "sc://spark.example:15002/;use_ssl=true".into(),
            user: None,
            token_env: Some("SPARK_TOKEN".into()),
            password_env: None,
            catalog: None,
            lake_url: None,
            mode: None,
        }
    }

    #[test]
    fn a_spark_engine_reads_as_written() {
        let text = "type = \"spark\"
url = \"sc://spark.example:15002/;use_ssl=true\"
token_env = \"SPARK_TOKEN\"
";
        let read: EngineConfig = toml::from_str(text).unwrap();
        assert_eq!(read, spark());
        assert_eq!(toml::to_string(&read).unwrap(), text);
        assert_eq!(EngineKind::parse("spark").unwrap(), EngineKind::Spark);
        let oracle = EngineKind::parse("oracle").unwrap_err();
        let r = &oracle;
        assert_eq!(r.condition().name(), "INVALID_ENGINE_OPTION_VALUE.UNSUPPORTED_VALUE");
        assert_eq!(r.param("value").as_deref(), Some("oracle"));
    }

    #[test]
    fn what_spark_could_never_be_asked_is_refused() {
        let with = |f: &dyn Fn(&mut EngineConfig)| {
            let mut e = spark();
            f(&mut e);
            e.validate()
        };
        assert!(with(&|_| {}).is_ok());
        assert!(
            with(&|e| e.token_env = None).is_ok(),
            "no secret, as a server of one's own"
        );
        assert!(
            with(&|e| e.url = "sc://spark.example:15002/;use_ssl=false".into()).is_err(),
            "a token over the network unencrypted"
        );
        assert!(
            with(&|e| e.url = "sc://127.0.0.1:15002".into()).is_ok(),
            "on this machine"
        );
        assert!(with(&|e| e.url = "sc://spark.example/;use_ssl=true".into()).is_ok());
        assert!(with(&|e| e.url = "https://spark.example:15002".into()).is_err());
        assert!(
            with(&|e| e.url = "sc://spark.example/;token=s".into()).is_err(),
            "a secret in the url"
        );
        assert!(with(&|e| e.password_env = Some("P".into())).is_err());
        assert!(with(&|e| e.catalog = Some("lake".into())).is_err());
        assert!(with(&|e| e.lake_url = Some("http://lake.example:8181".into())).is_ok());
        assert!(with(&|e| e.lake_url = Some("sc://lake.example".into())).is_err());
    }

    fn flink() -> EngineConfig {
        EngineConfig {
            kind: EngineKind::Flink,
            url: "http://127.0.0.1:8083".into(),
            user: None,
            token_env: None,
            password_env: None,
            catalog: None,
            lake_url: Some("http://127.0.0.1:8181".into()),
            mode: Some(RuntimeMode::Batch),
        }
    }

    #[test]
    fn a_flink_engine_reads_as_written() {
        let text = "type = \"flink\"\nurl = \"http://127.0.0.1:8083\"\nlake_url = \"http://127.0.0.1:8181\"\nmode = \"batch\"\n";
        let read: EngineConfig = toml::from_str(text).unwrap();
        assert_eq!(read, flink());
        assert_eq!(toml::to_string(&read).unwrap(), text);
        assert_eq!(read.catalog(), "the lake's, by their names");
    }

    #[test]
    fn what_flink_could_never_be_asked_is_refused() {
        let with = |f: &dyn Fn(&mut EngineConfig)| {
            let mut e = flink();
            f(&mut e);
            e.validate()
        };
        assert!(with(&|_| {}).is_ok());
        assert!(with(&|e| e.mode = None).is_ok(), "Flink's own default");
        assert!(with(&|e| e.url = "sc://127.0.0.1:8083".into()).is_err());
        assert!(with(&|e| e.token_env = Some("T".into())).is_ok(), "on this machine");
        assert!(
            with(&|e| {
                e.url = "http://flink.example:8083".into();
                e.token_env = Some("T".into());
            })
            .is_err(),
            "a token over the network unencrypted"
        );
        assert!(with(&|e| e.user = Some("ana".into())).is_err());
        assert!(
            with(&|e| e.url = "http://ana:s@127.0.0.1:8083".into()).is_err(),
            "a secret in the url"
        );
        assert!(with(&|e| e.url = "http://127.0.0.1:8083?token=s".into()).is_err());
        assert!(with(&|e| e.catalog = Some("lake".into())).is_err());
        assert!(RuntimeMode::parse("micro").is_err());
        let mut trino = trino();
        trino.mode = Some(RuntimeMode::Batch);
        assert!(trino.validate().is_err(), "a mode is Flink's");
    }

    #[test]
    fn a_catalog_is_created_quoted_its_type_first() {
        let properties = BTreeMap::from([
            ("uri".to_string(), "http://h:1".to_string()),
            ("type".to_string(), "iceberg".to_string()),
            ("token".to_string(), "it's".to_string()),
        ]);
        assert_eq!(
            create_catalog("default", &properties),
            "CREATE CATALOG `default` WITH ('type' = 'iceberg', 'token' = 'it''s', 'uri' = 'http://h:1')"
        );
    }

    #[test]
    fn a_name_using_takes_bare() {
        for good in ["trino_prod", "_t", "t2"] {
            assert!(check_engine_name(good).is_ok(), "{good}");
        }
        for bad in ["", "2t", "Trino", "trino-prod", "a.b", "metalake", "duckdb"] {
            assert!(check_engine_name(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn rows_never_show_a_secret() {
        let engines = Engines::from([("trino_prod".to_string(), trino())]);
        let (_, batch) = engine_rows(&engines).unwrap();
        assert_eq!(batch.num_rows(), 1);
        let auth = batch.column(4).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(auth.value(0), "token from $TRINO_TOKEN");
    }
}
