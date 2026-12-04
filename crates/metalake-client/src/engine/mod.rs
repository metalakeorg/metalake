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
pub use spark::Spark;
pub use trino::Trino;
pub use using::{OWN, Using, UsingOf, using_of};
pub(crate) use using::{Placed, place};

#[derive(Debug, Clone)]
pub enum Remote {
    Trino(Trino),
    Spark(Spark),
    Flink(Flink),
}

impl Remote {
    pub fn new(name: &str, config: &EngineConfig) -> Result<Self> {
        match config.kind {
            EngineKind::Trino => Ok(Self::Trino(Trino::new(name, config)?)),
            EngineKind::Spark => Ok(Self::Spark(Spark::new(name, config)?)),
            EngineKind::Flink => Ok(Self::Flink(Flink::new(name, config)?)),
        }
    }

    pub async fn sql(&self, text: &str) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        match self {
            Self::Trino(trino) => trino.sql(text).await,
            Self::Spark(spark) => spark.sql(text).await,
            Self::Flink(flink) => flink.sql(text).await,
        }
    }

    pub fn catalog(&self) -> &str {
        match self {
            Self::Trino(trino) => trino.catalog(),
            Self::Spark(_) | Self::Flink(_) => OWN_NAMES,
        }
    }

    pub async fn check(&self) -> Checked {
        if let Self::Flink(flink) = self {
            let engine = flink
                .sql("SHOW CATALOGS")
                .await
                .map(|_| "answers, and lets this side in".to_string())
                .map_err(|e| e.to_string());
            let lake = match &engine {
                Err(_) => Err("not asked: the engine is not reached".to_string()),
                Ok(_) => flink_check_lake(flink).await,
            };
            return Checked { engine, lake };
        }
        if let Self::Spark(spark) = self {
            let engine = spark
                .sql("select 1")
                .await
                .map(|_| "answers, and lets this side in".to_string())
                .map_err(|e| e.to_string());
            let lake = match &engine {
                Err(_) => Err("not asked: the engine is not reached".to_string()),
                Ok(_) => spark.check_lake().await,
            };
            return Checked { engine, lake };
        }
        let engine = self
            .sql("select 1")
            .await
            .map(|_| "answers, and lets this side in".to_string());
        let lake = match &engine {
            Err(_) => Err("not asked: the engine is not reached".to_string()),
            Ok(_) => match self.sql(&format!("show schemas from {}", self.catalog())).await {
                Ok((_, batches)) => {
                    let schemas: usize = batches.iter().map(RecordBatch::num_rows).sum();
                    Ok(format!("sees the lake as `{}`: {schemas} schemas", self.catalog()))
                }
                Err(e) => Err(e.to_string()),
            },
        };
        Checked {
            engine: engine.map_err(|e| e.to_string()),
            lake,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checked {
    pub engine: std::result::Result<String, String>,
    pub lake: std::result::Result<String, String>,
}

impl Checked {
    pub fn holds(&self) -> bool {
        self.engine.is_ok() && self.lake.is_ok()
    }

    pub fn rows(&self, name: &str) -> Result<(SchemaRef, RecordBatch)> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("link", DataType::Utf8, false),
            Field::new("holds", DataType::Boolean, false),
            Field::new("said", DataType::Utf8, false),
        ]));
        let links = [
            (format!("metalake -> {name}"), &self.engine),
            (format!("{name} -> lake"), &self.lake),
        ];
        let columns: Vec<ArrayRef> = vec![
            Arc::new(links.iter().map(|(l, _)| Some(l.clone())).collect::<StringArray>()),
            Arc::new(links.iter().map(|(_, r)| Some(r.is_ok())).collect::<BooleanArray>()),
            Arc::new(
                links
                    .iter()
                    .map(|(_, r)| {
                        Some(match r {
                            Ok(s) | Err(s) => s.clone(),
                        })
                    })
                    .collect::<StringArray>(),
            ),
        ];
        Ok((schema.clone(), RecordBatch::try_new(schema, columns)?))
    }
}

pub const CATALOG: &str = "lake";

const OWN_NAMES: &str = "the lake's, by their names";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EngineKind {
    Trino,
    Spark,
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
            other => Err(Error::usage(format!(
                "an engine of type `{other}`: the types are trino, spark, flink"
            ))),
        }
    }
}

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
            other => Err(Error::usage(format!(
                "a Flink engine's mode is streaming or batch, not `{other}`"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineConfig {
    #[serde(rename = "type")]
    pub kind: EngineKind,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lake_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<RuntimeMode>,
}

impl EngineConfig {
    pub fn validate(&self) -> Result<()> {
        match self.kind {
            EngineKind::Trino => {
                let url =
                    Url::parse(&self.url).map_err(|e| Error::usage(format!("an engine's url {}: {e}", self.url)))?;
                if !matches!(url.scheme(), "http" | "https") {
                    return Err(Error::usage(format!(
                        "an engine's url is http or https, not {}",
                        self.url
                    )));
                }
                if self.lake_url.is_some() {
                    return Err(Error::usage(
                        "Trino reaches the lake by the catalog its own server names: no lake url to give it",
                    ));
                }
            }
            EngineKind::Flink => {
                let url = Url::parse(&self.url)
                    .map_err(|e| Error::usage(format!("a Flink engine's url {}: {e}", self.url)))?;
                if !matches!(url.scheme(), "http" | "https") {
                    return Err(Error::usage(format!(
                        "a Flink engine's url is its SQL Gateway's, http or https, not {}",
                        self.url
                    )));
                }
                if !url.username().is_empty() || url.password().is_some() || url.query().is_some() {
                    return Err(Error::usage(
                        "a Flink engine's url is where its Gateway answers, nothing else: a token is never in it, but \
                         in the variable token_env names",
                    ));
                }
                let local = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
                if self.token_env.is_some() && url.scheme() != "https" && !local {
                    return Err(Error::usage(
                        "a Flink engine elsewhere is sent its token encrypted: its url is https",
                    ));
                }
                if self.password_env.is_some() || self.user.is_some() {
                    return Err(Error::usage(
                        "Flink's SQL Gateway asks no user: a proxy in front of it takes a token, token_env",
                    ));
                }
                if self.catalog.is_some() {
                    return Err(Error::usage(
                        "Flink is given each of the lake's catalogs by its own name: no catalog to name",
                    ));
                }
                lake_url(self.lake_url.as_deref())?;
            }
            EngineKind::Spark => {
                let endpoint = spark::Endpoint::parse(&self.url)?;
                if self.token_env.is_some() && !endpoint.tls() && !endpoint.is_local() {
                    return Err(Error::usage(
                        "a Spark engine elsewhere is sent its token encrypted: add ;use_ssl=true to its url",
                    ));
                }
                lake_url(self.lake_url.as_deref())?;
                if self.password_env.is_some() {
                    return Err(Error::usage("Spark Connect takes a token, not a password"));
                }
                if self.catalog.is_some() {
                    return Err(Error::usage(
                        "Spark is given each of the lake's catalogs by its own name: no catalog to name",
                    ));
                }
            }
        }
        if self.mode.is_some() && self.kind != EngineKind::Flink {
            return Err(Error::usage("a mode is Flink's: streaming or batch"));
        }
        if self.token_env.is_some() && self.password_env.is_some() {
            return Err(Error::usage("an engine signs in by a token or by a password, not both"));
        }
        if self.password_env.is_some() && self.user.is_none() {
            return Err(Error::usage("a password is a user's: name the user too"));
        }
        if self.kind == EngineKind::Trino && self.user.is_none() {
            return Err(Error::usage("Trino asks who runs a statement: name the user"));
        }
        for variable in [&self.token_env, &self.password_env].into_iter().flatten() {
            if variable.is_empty() || variable.contains('=') {
                return Err(Error::usage(format!("`{variable}` is not the name of a variable")));
            }
        }
        Ok(())
    }

    pub fn catalog(&self) -> &str {
        match self.kind {
            EngineKind::Trino => self.catalog.as_deref().unwrap_or(CATALOG),
            EngineKind::Spark | EngineKind::Flink => OWN_NAMES,
        }
    }

    pub fn auth(&self) -> String {
        match (&self.token_env, &self.password_env) {
            (Some(token), _) => format!("token from ${token}"),
            (None, Some(password)) => format!("password from ${password}"),
            (None, None) => "none".into(),
        }
    }
}

fn lake_url(lake_url: Option<&str>) -> Result<()> {
    let Some(lake_url) = lake_url else {
        return Ok(());
    };
    let parsed = Url::parse(lake_url).map_err(|e| Error::usage(format!("the lake's server url {lake_url}: {e}")))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(Error::usage(format!(
            "the lake's server url is http or https, not {lake_url}"
        )));
    }
    Ok(())
}

pub type Engines = BTreeMap<String, EngineConfig>;

pub(crate) type Remotes = Arc<std::sync::Mutex<BTreeMap<String, (EngineConfig, Remote)>>>;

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
        let named: Vec<&str> = engines.keys().map(String::as_str).collect();
        return Err(Error::usage(format!(
            "USING {}: no such engine; {} run here, and {}",
            using.engine,
            LOCAL.join(", "),
            match named.as_slice() {
                [] => "metalake.toml names none: `metalake engine add` names one".to_string(),
                named => format!("metalake.toml names {}", named.join(", ")),
            }
        )));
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
        // Trino's ref is fixed at connect time; we cannot switch it
        Remote::Trino(trino) => {
            if on != crate::MAIN {
                return Err(Error::usage(format!(
                    "USING {} reads the ref its own catalog is connected to, which is not this session's `{on}`: connect it with `metalake iceberg connect <engine> --ref {on}`",
                    using.engine
                )));
            }
            trino.sql(&using.sql).await?
        }
        Remote::Spark(spark) => {
            if on.contains('@') {
                return Err(Error::usage(format!(
                    "USING {} reads and writes a branch as it is now, and this session reads `{on}` at a point: USE BRANCH first",
                    using.engine
                )));
            }
            let catalogs = spark_catalogs(lake, on, config).await?;
            spark.sql_on(on, &catalogs, &using.sql).await?
        }
        Remote::Flink(flink) => {
            if on.contains('@') {
                return Err(Error::usage(format!(
                    "USING {} reads and writes a branch as it is now, and this session reads `{on}` at a point: \
                     USE BRANCH first",
                    using.engine
                )));
            }
            let catalogs = flink_catalogs(lake, on, config).await?;
            flink.sql_on(on, &catalogs, &using.sql).await?
        }
    };
    crate::Prepared::from_batches(schema, batches)
}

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
    names
        .into_iter()
        .map(|catalog| {
            let profile = crate::iceberg::profile(engine, &catalog, &target.clone().on(on).in_catalog(&catalog))?;
            Ok((catalog, profile))
        })
        .collect()
}

async fn flink_check_lake(flink: &Flink) -> std::result::Result<String, String> {
    let Some(lake_url) = flink.lake_url() else {
        return Err(
            "not asked: the engine names no lake_url, so Flink is given this lake's own server when a \
                    statement runs; `USING <engine> SHOW DATABASES IN `default`` asks it"
                .to_string(),
        );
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
            Ok(format!(
                "reaches the lake at {lake_url}: {databases} databases in `default`"
            ))
        }
        Err(e) => Err(e.to_string()),
    }
}

pub async fn sql_on_engine(lake: &crate::Lake, name: &str, text: &str) -> Result<crate::Prepared> {
    let using = Using {
        engine: name.to_string(),
        sql: text.to_string(),
    };
    run_using(lake, crate::MAIN, &using, &Remotes::default()).await
}

pub fn check_engine_name(name: &str) -> Result<()> {
    if LOCAL.contains(&name) {
        return Err(Error::usage(format!(
            "`{name}` is an engine that runs here, as `USING {name}` names it: an engine takes another name"
        )));
    }
    if name == using::OWN {
        return Err(Error::usage(format!(
            "`{name}` is the lake's own engine, as `USING {name}` names it: an engine takes another name"
        )));
    }
    let mut chars = name.chars();
    let first = chars.next().is_some_and(|c| c.is_ascii_lowercase() || c == '_');
    if first && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') {
        Ok(())
    } else {
        Err(Error::usage(format!(
            "an engine's name is lowercase letters, digits and `_`, not first a digit: `{name}`"
        )))
    }
}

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
    Ok((schema.clone(), RecordBatch::try_new(schema, columns)?))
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
        assert!(
            EngineKind::parse("oracle")
                .unwrap_err()
                .to_string()
                .contains("trino, spark, flink")
        );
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
