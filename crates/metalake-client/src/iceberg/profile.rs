use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use metalake_errors::{
    Cause, IcebergServerRefUpdateFailed, InternalErrorClient, InternalErrorIcebergServer, InvalidEngineCatalogName,
    InvalidEngineType, InvalidIcebergServerUrl, RefNotFound, UnsupportedWarehouseScheme, UrlParseFailed,
};
use serde::Serialize;
use url::Url;

use super::{Iceberg, duckdb, flink, jars, pyiceberg, spark, trino};
use crate::{Error, Result};

pub const ICEBERG_JAVA: &str = "1.11.0";
pub const SPARK: &str = "3.5";
pub const SCALA: &str = "2.12";
pub const HADOOP: &str = "3.4.1";
pub const FLINK: &str = "1.20";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Engine {
    PyIceberg,
    DuckDb,
    Spark,
    Flink,
    Trino,
}

impl Engine {
    pub const ALL: [Engine; 5] = [
        Engine::PyIceberg,
        Engine::DuckDb,
        Engine::Spark,
        Engine::Flink,
        Engine::Trino,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Engine::PyIceberg => "pyiceberg",
            Engine::DuckDb => "duckdb",
            Engine::Spark => "spark",
            Engine::Flink => "flink",
            Engine::Trino => "trino",
        }
    }
}

impl fmt::Display for Engine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Engine {
    type Err = Error;

    fn from_str(name: &str) -> Result<Self> {
        Engine::ALL
            .into_iter()
            .find(|engine| engine.as_str() == name)
            .ok_or_else(|| {
                let known: Vec<_> = Engine::ALL.iter().map(|e| e.as_str()).collect();
                Error::new(InvalidEngineType::new(name, known.iter().map(ToString::to_string)))
            })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Store {
    Local,
    S3,
    Gcs,
    Azure,
    Hdfs,
}

impl Store {
    pub fn of(warehouse: &str) -> Result<Store> {
        let url = Url::parse(warehouse).map_err(|e| Error::new(UrlParseFailed::new(Cause::of(e))))?;
        match url.scheme() {
            "file" => Ok(Store::Local),
            "s3" | "s3a" => Ok(Store::S3),
            "gs" => Ok(Store::Gcs),
            "abfs" | "abfss" => Ok(Store::Azure),
            "hdfs" | "viewfs" => Ok(Store::Hdfs),
            other => Err(Error::new(UnsupportedWarehouseScheme::new(warehouse, other))),
        }
    }
}

fn hadoop_conf() -> Option<String> {
    let var = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
    var("HADOOP_CONF_DIR").or_else(|| {
        var("HADOOP_HOME").map(|home| {
            std::path::Path::new(&home)
                .join("etc")
                .join("hadoop")
                .display()
                .to_string()
        })
    })
}

pub(super) const NO_QUOTA_PROJECT: &str = "-DGOOGLE_APPLICATION_CREDENTIALS=";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub uri: String,
    pub store: Store,
    pub warehouse: String,
    pub token: Option<String>,
    pub region: Option<String>,
    pub endpoint: Option<String>,
    pub hadoop_conf: Option<String>,
    pub on: Option<String>,
    pub catalog: Option<String>,
}

pub const SESSION: &str = "session:";

impl Target {
    pub fn on(mut self, on: &str) -> Target {
        self.on = (on != crate::MAIN).then(|| on.to_string());
        self
    }

    pub fn in_session(mut self, id: &str) -> Target {
        self.on = Some(format!("{SESSION}{id}"));
        self
    }

    pub fn in_catalog(mut self, catalog: &str) -> Target {
        self.catalog = (catalog != metalake::path::DEFAULT_CATALOG).then(|| catalog.to_string());
        self
    }

    pub fn asks(&self) -> Option<String> {
        let catalog = self.catalog.as_deref().unwrap_or(metalake::path::DEFAULT_CATALOG);
        match (&self.catalog, &self.on) {
            (None, None) => None,
            (Some(_), None) => Some(catalog.to_string()),
            (_, Some(on)) => Some(format!("{catalog}@{on}")),
        }
    }

    pub fn follows_a_session(&self) -> bool {
        self.on.as_deref().is_some_and(|on| on.starts_with(SESSION))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Artifact {
    pub group: &'static str,
    pub name: String,
    pub version: &'static str,
}

impl Artifact {
    pub fn iceberg(name: impl Into<String>) -> Artifact {
        Artifact {
            group: "org.apache.iceberg",
            name: name.into(),
            version: ICEBERG_JAVA,
        }
    }

    pub fn hadoop(name: &str) -> Artifact {
        Artifact {
            group: "org.apache.hadoop",
            name: name.into(),
            version: HADOOP,
        }
    }

    pub fn coordinate(&self) -> String {
        format!("{}:{}:{}", self.group, self.name, self.version)
    }

    pub fn file_name(&self) -> String {
        format!("{}-{}.jar", self.name, self.version)
    }

    pub fn path(&self) -> String {
        let group = self.group.replace('.', "/");
        format!("{group}/{}/{}/{}", self.name, self.version, self.file_name())
    }

    pub fn url(&self) -> String {
        format!("https://repo1.maven.org/maven2/{}", self.path())
    }
}

pub(crate) const DELEGATION: (&str, &str) = ("header.X-Iceberg-Access-Delegation", "vended-credentials");

impl Store {
    pub(crate) fn bundle(self) -> Option<Artifact> {
        match self {
            Store::Local | Store::Hdfs => None,
            Store::S3 => Some(Artifact::iceberg("iceberg-aws-bundle")),
            Store::Gcs => Some(Artifact::iceberg("iceberg-gcp-bundle")),
            Store::Azure => Some(Artifact::iceberg("iceberg-azure-bundle")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Profile {
    pub engine: Engine,
    pub name: String,
    pub properties: BTreeMap<String, String>,
    pub startup: BTreeMap<String, String>,
    pub artifacts: Vec<Artifact>,
    pub target: Target,
}

impl Profile {
    pub(super) fn new(engine: Engine, name: &str, target: &Target) -> Profile {
        Profile {
            engine,
            name: name.to_string(),
            properties: BTreeMap::new(),
            startup: BTreeMap::new(),
            artifacts: Vec::new(),
            target: target.clone(),
        }
    }

    pub fn render(&self) -> String {
        match self.engine {
            Engine::PyIceberg => pyiceberg::render(self),
            Engine::DuckDb => duckdb::render(self),
            Engine::Spark => spark::render(self),
            Engine::Trino => trino::render(self),
            Engine::Flink => flink::render(self),
        }
    }

    pub fn statements(&self) -> Vec<String> {
        match self.engine {
            Engine::DuckDb => duckdb::statements(self),
            Engine::PyIceberg | Engine::Spark | Engine::Trino => Vec::new(),
            Engine::Flink => flink::statements(self),
        }
    }
}

impl fmt::Display for Profile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.render().trim_end_matches('\n'))
    }
}

impl Serialize for Profile {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Shown<'a> {
            engine: &'static str,
            name: &'a str,
            uri: &'a str,
            properties: &'a BTreeMap<String, String>,
            startup: &'a BTreeMap<String, String>,
            artifacts: Vec<String>,
        }
        Shown {
            engine: self.engine.as_str(),
            name: &self.name,
            uri: &self.target.uri,
            properties: &self.properties,
            startup: &self.startup,
            artifacts: self.artifacts.iter().map(Artifact::coordinate).collect(),
        }
        .serialize(serializer)
    }
}

pub fn profile(engine: Engine, name: &str, target: &Target) -> Result<Profile> {
    let name = catalog_name(name)?;
    match engine {
        Engine::PyIceberg => Ok(pyiceberg::profile(name, target)),
        Engine::DuckDb => duckdb::profile(name, target),
        Engine::Spark => Ok(spark::profile(name, target)),
        Engine::Trino => Ok(trino::profile(name, target)),
        Engine::Flink => flink::profile(name, target),
    }
}

fn catalog_name(name: &str) -> Result<&str> {
    let mut chars = name.chars();
    let first = chars.next().is_some_and(|c| c.is_ascii_lowercase() || c == '_');
    if first && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') {
        Ok(name)
    } else {
        Err(Error::new(InvalidEngineCatalogName::new(name)))
    }
}

impl Iceberg<'_> {
    pub async fn target(&self) -> Result<Target> {
        let server = self.ensure().await?;
        self.target_of(server.url, Some(server.token))
    }

    pub fn target_at(&self, uri: &str) -> Result<Target> {
        let parsed = url::Url::parse(uri).map_err(|e| Error::new(UrlParseFailed::new(Cause::of(e))))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(Error::new(InvalidIcebergServerUrl::new(uri, uri)));
        }
        let token = std::env::var(crate::SHUTDOWN_TOKEN).ok().filter(|t| !t.is_empty());
        self.target_of(uri.trim_end_matches('/').to_string(), token)
    }

    fn target_of(&self, uri: String, token: Option<String>) -> Result<Target> {
        let warehouse = self.lake.warehouse()?;
        let store = Store::of(&warehouse)?;
        let var = |names: &[&str]| {
            names
                .iter()
                .find_map(|name| std::env::var(name).ok().filter(|value| !value.is_empty()))
        };
        let s3 = store == Store::S3;
        Ok(Target {
            uri,
            store,
            warehouse,
            token,
            region: s3.then(|| var(&["AWS_REGION", "AWS_DEFAULT_REGION"]).unwrap_or_else(|| "us-east-1".into())),
            endpoint: s3.then(|| var(&["AWS_ENDPOINT", "AWS_ENDPOINT_URL"])).flatten(),
            hadoop_conf: (store == Store::Hdfs).then(hadoop_conf).flatten(),
            on: None,
            catalog: None,
        })
    }

    pub async fn profile(&self, engine: Engine, name: &str) -> Result<Profile> {
        self.profile_on(engine, name, crate::MAIN, metalake::path::DEFAULT_CATALOG)
            .await
    }

    pub async fn profile_on(&self, engine: Engine, name: &str, on: &str, catalog: &str) -> Result<Profile> {
        catalog_name(name)?;
        let target = self.target().await?.on(on).in_catalog(catalog);
        self.profile_for(engine, name, &target).await
    }

    pub async fn profile_at(&self, engine: Engine, name: &str, uri: &str, on: &str, catalog: &str) -> Result<Profile> {
        catalog_name(name)?;
        let target = self.target_at(uri)?.on(on).in_catalog(catalog);
        self.profile_for(engine, name, &target).await
    }

    pub async fn profile_in_session(
        &self,
        engine: Engine,
        name: &str,
        id: &str,
        on: &str,
        catalog: &str,
    ) -> Result<Profile> {
        catalog_name(name)?;
        self.follow(id, on).await?;
        let target = self.target().await?.in_session(id).in_catalog(catalog);
        self.profile_for(engine, name, &target).await
    }

    pub async fn follow(&self, id: &str, on: &str) -> Result<()> {
        let server = self.ensure().await?;
        let mut url = url::Url::parse(&server.url).map_err(|e| {
            Error::new(InternalErrorClient::invalid_iceberg_server_url_with(|s| {
                s.cause(Cause::of(e))
            }))
        })?;
        url.path_segments_mut()
            .map_err(|()| Error::new(InternalErrorClient::invalid_iceberg_server_url()))?
            .extend(["metalake", "sessions", id]);
        let answer = reqwest::Client::new()
            .put(url)
            .bearer_auth(&server.token)
            .json(&serde_json::json!({"ref": on}))
            .send()
            .await
            .map_err(|e| {
                Error::new(IcebergServerRefUpdateFailed::new(on, 0, id.to_string(), Cause::of(e)).no_response())
            })?;
        if answer.status().is_success() {
            return Ok(());
        }
        let status = answer.status();
        Err(match status.as_u16() {
            404 => Error::new(RefNotFound::new(on).iceberg_server()),
            _ => Error::new(InternalErrorIcebergServer::ref_update_failed(
                id,
                on,
                i64::from(status.as_u16()),
            )),
        })
    }

    async fn profile_for(&self, engine: Engine, name: &str, target: &Target) -> Result<Profile> {
        let profile = profile(engine, name, target)?;
        if engine == Engine::Flink {
            jars::fetch(&profile.artifacts).await?;
        }
        Ok(profile)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn store_by_scheme() {
        let cases = [
            ("file:///tmp/lake/", Store::Local),
            ("file:///C:/lake/", Store::Local),
            ("s3://bucket/lake", Store::S3),
            ("s3a://bucket/lake", Store::S3),
            ("gs://bucket/lake", Store::Gcs),
            ("abfss://container@account.dfs.core.windows.net/lake", Store::Azure),
            ("hdfs://namenode:8020/lake", Store::Hdfs),
            ("hdfs://nameservice1/lake", Store::Hdfs),
            ("viewfs://cluster/lake", Store::Hdfs),
        ];
        for (warehouse, store) in cases {
            assert_eq!(Store::of(warehouse).unwrap(), store, "{warehouse}");
            assert_eq!(store.bundle().is_none(), matches!(store, Store::Local | Store::Hdfs));
        }
        assert!(Store::of("ftp://host/lake").is_err());
    }

    #[test]
    fn engine_names() {
        for engine in Engine::ALL {
            assert_eq!(engine.as_str().parse::<Engine>().unwrap(), engine);
        }
        let error = "hive".parse::<Engine>().unwrap_err();
        let r = &error;
        assert_eq!(r.condition().name(), "INVALID_ENGINE_TYPE");
        assert_eq!(r.param("engine_type").as_deref(), Some("hive"));
    }

    #[test]
    fn catalog_name_rules() {
        for name in ["lake", "_lake", "lake_2"] {
            assert!(catalog_name(name).is_ok(), "{name}");
        }
        for name in ["", "2lake", "Lake", "my-lake", "lake.db", "lake'"] {
            assert!(catalog_name(name).is_err(), "{name}");
        }
    }

    #[test]
    fn artifact_coordinates() {
        let runtime = Artifact::iceberg(format!("iceberg-spark-runtime-{SPARK}_{SCALA}"));
        assert_eq!(
            runtime.coordinate(),
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.11.0"
        );
        assert_eq!(
            runtime.url(),
            "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.11.0/\
             iceberg-spark-runtime-3.5_2.12-1.11.0.jar"
        );
    }

    #[test]
    fn i6_each_engine_asks_for_the_ref_as_its_warehouse() {
        let target = Target {
            uri: "http://127.0.0.1:8181".into(),
            store: Store::Gcs,
            warehouse: "gs://bucket/lake".into(),
            token: None,
            region: None,
            endpoint: None,
            hadoop_conf: None,
            on: None,
            catalog: None,
        };
        let asked = [
            (Engine::PyIceberg, "warehouse: \"workspace@ventas_ana\""),
            (Engine::DuckDb, "ATTACH 'workspace@ventas_ana' AS \"lake\" ("),
            (Engine::Spark, "spark.sql.catalog.lake.warehouse workspace@ventas_ana"),
            (Engine::Flink, "'warehouse' = 'workspace@ventas_ana'"),
            (Engine::Trino, "iceberg.rest-catalog.warehouse=workspace@ventas_ana"),
        ];
        for (engine, said) in asked {
            let on = profile(engine, "lake", &target.clone().on("ventas_ana"))
                .unwrap()
                .render();
            assert!(on.contains(said), "{engine:?}: {on}");
            let main = profile(engine, "lake", &target.clone().on("main")).unwrap().render();
            assert_eq!(main, profile(engine, "lake", &target).unwrap().render(), "{engine:?}");
            assert!(
                !main.contains("ventas_ana") && !main.contains("warehouse"),
                "{engine:?}: {main}"
            );
        }
        let quoted = profile(Engine::DuckDb, "lake", &target.on("ana's")).unwrap().render();
        assert!(quoted.contains("ATTACH 'workspace@ana''s' AS \"lake\""), "{quoted}");
    }

    #[test]
    fn i7_each_engine_asks_for_its_catalog() {
        let target = Target {
            uri: "http://127.0.0.1:8181".into(),
            store: Store::Local,
            warehouse: "file:///tmp/lake/".into(),
            token: None,
            region: None,
            endpoint: None,
            hadoop_conf: None,
            on: None,
            catalog: None,
        };
        assert_eq!(target.clone().in_catalog("ventas").asks().as_deref(), Some("ventas"));
        assert_eq!(
            target.clone().on("dev").in_catalog("ventas").asks().as_deref(),
            Some("ventas@dev")
        );
        assert_eq!(
            target.clone().in_session("k1").in_catalog("ventas").asks().as_deref(),
            Some("ventas@session:k1")
        );
        assert_eq!(target.clone().in_catalog("workspace").asks(), None);
        let duckdb = profile(Engine::DuckDb, "lake", &target.in_catalog("ventas"))
            .unwrap()
            .render();
        assert!(duckdb.contains("ATTACH 'ventas' AS \"lake\" ("), "{duckdb}");
    }

    #[test]
    fn i6_each_engine_follows_a_session_and_caches_no_table() {
        let target = Target {
            uri: "http://127.0.0.1:8181".into(),
            store: Store::Gcs,
            warehouse: "gs://bucket/lake".into(),
            token: None,
            region: None,
            endpoint: None,
            hadoop_conf: None,
            on: None,
            catalog: None,
        }
        .in_session("k1");
        assert!(target.follows_a_session());
        let asked = [
            (Engine::PyIceberg, "warehouse: \"workspace@session:k1\""),
            (Engine::DuckDb, "ATTACH 'workspace@session:k1' AS \"lake\" ("),
            (Engine::Spark, "spark.sql.catalog.lake.warehouse workspace@session:k1"),
            (Engine::Flink, "'warehouse' = 'workspace@session:k1'"),
            (Engine::Trino, "iceberg.rest-catalog.warehouse=workspace@session:k1"),
        ];
        for (engine, said) in asked {
            let rendered = profile(engine, "lake", &target).unwrap().render();
            assert!(rendered.contains(said), "{engine:?}: {rendered}");
        }
        let spark = profile(Engine::Spark, "lake", &target).unwrap().render();
        assert!(spark.contains("spark.sql.catalog.lake.cache-enabled false"), "{spark}");
        let flink = profile(Engine::Flink, "lake", &target).unwrap().render();
        assert!(flink.contains("'cache-enabled' = 'false'"), "{flink}");
        let pinned = profile(Engine::Spark, "lake", &target.clone().on("dev"))
            .unwrap()
            .render();
        assert!(
            !pinned.contains("cache-enabled"),
            "a ref, which does not move, keeps Iceberg's default: {pinned}"
        );
    }
}
