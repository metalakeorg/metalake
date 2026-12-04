use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::Duration;

use arroyo_rpc::var_str::VarStr;
use arroyo_rpc::{ConnectorOptions, FromOpts};
use chrono::{DateTime, SecondsFormat, Utc};
use datafusion::common::{plan_datafusion_err, plan_err};
use datafusion::error::DataFusionError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
#[schemars(title = "MetaLake catalog")]
pub struct MetaLakeProfile {
    pub postgres: VarStr,
    pub schema: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub storage: BTreeMap<String, VarStr>,
}

impl FromOpts for MetaLakeProfile {
    fn from_opts(opts: &mut ConnectorOptions) -> Result<Self, DataFusionError> {
        let keys: Vec<String> = opts.keys_with_prefix("storage.").cloned().collect();
        let mut storage = BTreeMap::new();
        for key in keys {
            let value = opts.pull_str(&key)?;
            storage.insert(key["storage.".len()..].to_string(), VarStr::new(value));
        }
        Ok(Self {
            postgres: VarStr::new(opts.pull_str("catalog.postgres")?),
            schema: opts.pull_str("catalog.schema")?,
            auth: auth(opts.pull_opt_str("catalog.auth")?)?,
            storage,
        })
    }
}

fn auth(named: Option<String>) -> Result<Option<String>, DataFusionError> {
    if let Some(name) = &named {
        metalake::Auth::named(Some(name)).map_err(|e| plan_datafusion_err!("catalog.auth: {e}"))?;
    }
    Ok(named)
}

impl MetaLakeProfile {
    pub fn auth(&self) -> metalake::Result<metalake::Auth> {
        metalake::Auth::named(self.auth.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
#[schemars(title = "MetaLake table")]
pub struct MetaLakeTable {
    #[serde(default = "main_branch")]
    pub branch: String,
    pub namespace: Vec<String>,
    pub table: String,
    pub table_type: MetaLakeTableType,
}

fn main_branch() -> String {
    "main".to_string()
}

impl MetaLakeTable {
    pub fn qualified_name(&self) -> String {
        format!("{}:{}.{}", self.branch, write_namespace(&self.namespace), self.table)
    }
}

impl FromOpts for MetaLakeTable {
    fn from_opts(opts: &mut ConnectorOptions) -> Result<Self, DataFusionError> {
        let namespace = opts.pull_str("namespace")?;
        Ok(Self {
            branch: opts.pull_opt_str("branch")?.unwrap_or_else(main_branch),
            namespace: parse_namespace(&namespace).map_err(|e| plan_datafusion_err!("invalid 'namespace': {e}"))?,
            table: opts.pull_str("table")?,
            table_type: match opts.pull_str("type")?.as_str() {
                "source" => MetaLakeTableType::Source(opts.pull_struct()?),
                "sink" => MetaLakeTableType::Sink(opts.pull_struct()?),
                _ => return plan_err!("type must be one of 'source' or 'sink'"),
            },
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[schemars(title = "Table type")]
pub enum MetaLakeTableType {
    Source(MetaLakeSource),
    Sink(MetaLakeSink),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
#[schemars(title = "Source")]
pub struct MetaLakeSource {
    #[serde(default)]
    pub start: StartMode,
    pub from: Option<String>,
    pub poll_interval_ms: Option<u64>,
}

impl MetaLakeSource {
    pub fn from_time(&self) -> anyhow::Result<Option<DateTime<Utc>>> {
        self.from.as_deref().map(parse_time).transpose()
    }

    pub fn stamp(&mut self, now: DateTime<Utc>) {
        self.from
            .get_or_insert_with(|| now.to_rfc3339_opts(SecondsFormat::Micros, true));
    }
}

impl FromOpts for MetaLakeSource {
    fn from_opts(opts: &mut ConnectorOptions) -> Result<Self, DataFusionError> {
        let poll_interval = opts.pull_opt_duration("source.poll_interval")?;
        Ok(Self {
            start: opts.pull_opt_parsed("source.start")?.unwrap_or_default(),
            from: opts.pull_opt_str("source.from")?,
            poll_interval_ms: poll_interval.map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
        })
    }
}

fn parse_time(text: &str) -> anyhow::Result<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(text)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|e| anyhow::anyhow!("'{text}' is not an RFC 3339 time: {e}"))
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum StartMode {
    #[default]
    Snapshot,
    Latest,
}

impl FromStr for StartMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "snapshot" => Ok(Self::Snapshot),
            "latest" => Ok(Self::Latest),
            _ => Err(format!("'{s}' is not one of 'snapshot' or 'latest'")),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
#[schemars(title = "Sink")]
pub struct MetaLakeSink {
    pub intent_ttl_seconds: Option<u64>,
    #[serde(default)]
    pub key: Vec<String>,
}

const INTENT_TTL: Duration = Duration::from_secs(24 * 3600);
const MIN_INTENT_TTL: Duration = Duration::from_secs(10 * 60);

impl MetaLakeSink {
    pub fn intent_ttl(&self) -> Duration {
        self.intent_ttl_seconds.map_or(INTENT_TTL, Duration::from_secs)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        if self.intent_ttl() < MIN_INTENT_TTL {
            anyhow::bail!(
                "'sink.intent_ttl' is {:?}, and must be at least {:?}: a file waits that long for its commit, which a                  restart may delay",
                self.intent_ttl(),
                MIN_INTENT_TTL
            );
        }
        Ok(())
    }
}

impl FromOpts for MetaLakeSink {
    fn from_opts(opts: &mut ConnectorOptions) -> Result<Self, DataFusionError> {
        Ok(Self {
            intent_ttl_seconds: opts.pull_opt_duration("sink.intent_ttl")?.map(|d| d.as_secs()),
            key: Vec::new(),
        })
    }
}

pub fn parse_namespace(text: &str) -> Result<Vec<String>, String> {
    let mut levels = Vec::new();
    let mut chars = text.chars().peekable();
    loop {
        let mut level = String::new();
        if chars.peek() == Some(&'"') {
            chars.next();
            loop {
                match chars.next() {
                    Some('"') if chars.peek() == Some(&'"') => {
                        chars.next();
                        level.push('"');
                    }
                    Some('"') => break,
                    Some(c) => level.push(c),
                    None => return Err(format!("{text}: a quote is not closed")),
                }
            }
            if !matches!(chars.peek(), None | Some('.')) {
                return Err(format!("{text}: a quoted level is followed by more than a dot"));
            }
        } else {
            while let Some(&c) = chars.peek() {
                match c {
                    '.' => break,
                    '"' => return Err(format!("{text}: a quote inside a level that isn't quoted")),
                    _ => level.push(c),
                }
                chars.next();
            }
        }
        if level.is_empty() {
            return Err(format!("{text}: a level is empty"));
        }
        levels.push(level);
        if chars.next().is_none() {
            return Ok(levels);
        }
    }
}

pub fn write_namespace(levels: &[String]) -> String {
    let level = |l: &String| {
        if l.contains(['.', '"']) {
            format!("\"{}\"", l.replace('"', "\"\""))
        } else {
            l.clone()
        }
    };
    levels.iter().map(level).collect::<Vec<_>>().join(".")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(pairs: &[(&str, &str)]) -> ConnectorOptions {
        let mut opts = ConnectorOptions::new(&[], &None).unwrap();
        for (k, v) in pairs {
            opts.insert_str(*k, *v).unwrap();
        }
        opts
    }

    #[test]
    fn ns1_namespace_quoting_round_trips() {
        let levels = |l: &[&str]| Ok(l.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        assert_eq!(parse_namespace("shop"), levels(&["shop"]));
        assert_eq!(parse_namespace("shop.eu"), levels(&["shop", "eu"]));
        assert_eq!(parse_namespace(r#""a.b".c"#), levels(&["a.b", "c"]));
        assert_eq!(parse_namespace(r#"x."say ""hi""""#), levels(&["x", r#"say "hi""#]));
        for bad in ["", "a.", ".a", "a..b", r#""a"#, r#""a"b"#, r#"a"b"#] {
            assert!(parse_namespace(bad).is_err(), "{bad}");
        }
        for levels in [vec!["shop", "eu"], vec!["a.b", "c"], vec![r#"say "hi""#]] {
            let levels: Vec<String> = levels.into_iter().map(String::from).collect();
            assert_eq!(parse_namespace(&write_namespace(&levels)), Ok(levels));
        }
    }

    #[test]
    fn source_options() {
        let mut opts = options(&[
            ("namespace", "shop.eu"),
            ("table", "orders"),
            ("type", "source"),
            ("source.start", "latest"),
            ("source.from", "2026-11-08T09:00:00Z"),
            ("source.poll_interval", "250 milliseconds"),
        ]);
        let table: MetaLakeTable = opts.pull_struct().unwrap();
        assert!(opts.is_empty(), "every option is taken");
        assert_eq!(table.branch, "main");
        assert_eq!(table.qualified_name(), "main:shop.eu.orders");
        let MetaLakeTableType::Source(source) = table.table_type else {
            panic!("a source")
        };
        assert_eq!(source.start, StartMode::Latest);
        assert_eq!(source.poll_interval_ms, Some(250));
        assert_eq!(
            source.from_time().unwrap().unwrap().to_rfc3339(),
            "2026-11-08T09:00:00+00:00"
        );
    }

    #[test]
    fn sink_and_profile_options() {
        let mut opts = options(&[
            ("catalog.postgres", "host=pg user={{ PG_USER }}"),
            ("catalog.schema", "lake"),
            ("storage.aws_region", "eu-west-1"),
            ("branch", "dev"),
            ("namespace", "shop"),
            ("table", "orders"),
            ("type", "sink"),
        ]);
        let profile: MetaLakeProfile = opts.pull_struct().unwrap();
        let table: MetaLakeTable = opts.pull_struct().unwrap();
        assert!(opts.is_empty());
        assert_eq!(profile.schema, "lake");
        assert_eq!(profile.storage.keys().collect::<Vec<_>>(), ["aws_region"]);
        assert_eq!(table.table_type, MetaLakeTableType::Sink(MetaLakeSink::default()));
        assert_eq!(table.qualified_name(), "dev:shop.orders");
    }

    #[test]
    fn profile_auth_option() {
        let profile = |auth: Option<&str>| {
            let mut pairs = vec![("catalog.postgres", "host=pg"), ("catalog.schema", "lake")];
            pairs.extend(auth.map(|a| ("catalog.auth", a)));
            options(&pairs).pull_struct::<MetaLakeProfile>()
        };
        let unset = profile(None).unwrap();
        assert_eq!(unset.auth, None);
        assert_eq!(unset.auth().unwrap(), metalake::Auth::Password);
        let gcp = profile(Some("gcp-iam")).unwrap();
        assert_eq!(gcp.auth().unwrap(), metalake::Auth::GcpIam);
        assert!(
            profile(Some("kerberos"))
                .unwrap_err()
                .to_string()
                .contains("catalog.auth")
        );
        let json = serde_json::to_value(&unset).unwrap();
        assert!(json.get("auth").is_none());
        let back: MetaLakeProfile = serde_json::from_value(serde_json::to_value(&gcp).unwrap()).unwrap();
        assert_eq!(back, gcp);
    }

    #[test]
    fn invalid_table_options_refused() {
        let table = |pairs: &[(&str, &str)]| options(pairs).pull_struct::<MetaLakeTable>();
        let base = [("namespace", "shop"), ("table", "orders")];
        assert!(
            table(&[base[0], base[1], ("type", "lookup")]).is_err(),
            "a type it doesn't have"
        );
        assert!(table(&[base[0], base[1], ("type", "source"), ("source.start", "now")]).is_err());
        assert!(table(&[("namespace", "a..b"), base[1], ("type", "sink")]).is_err());
        assert!(table(&[base[1], ("type", "sink")]).is_err(), "no namespace");
    }

    #[test]
    fn chg5_start_time_stamp_is_idempotent() {
        let mut source = MetaLakeSource {
            start: StartMode::Snapshot,
            from: None,
            poll_interval_ms: None,
        };
        let now = Utc::now();
        source.stamp(now);
        let stamped = source.from_time().unwrap().unwrap();
        assert_eq!(stamped.timestamp_micros(), now.timestamp_micros());
        source.stamp(now + chrono::Duration::hours(1));
        assert_eq!(source.from_time().unwrap(), Some(stamped), "a time it has stays");
        source.from = Some("yesterday".into());
        assert!(source.from_time().is_err());
    }

    #[test]
    fn sink_intent_ttl() {
        assert_eq!(MetaLakeSink::default().intent_ttl(), Duration::from_secs(24 * 3600));
        let mut opts = options(&[("sink.intent_ttl", "2 hours")]);
        let sink: MetaLakeSink = opts.pull_struct().unwrap();
        assert_eq!(sink.intent_ttl(), Duration::from_secs(7200));
        assert!(sink.validate().is_ok());
        let short = MetaLakeSink {
            intent_ttl_seconds: Some(60),
            ..Default::default()
        };
        assert!(short.validate().unwrap_err().to_string().contains("at least"));
    }

    #[test]
    fn table_config_json_round_trips() {
        let json = serde_json::json!({
            "namespace": ["a.b", "c"],
            "table": "t",
            "table_type": {"type": "source", "start": "latest"},
        });
        let table: MetaLakeTable = serde_json::from_value(json).unwrap();
        assert_eq!(table.branch, "main");
        assert_eq!(table.qualified_name(), r#"main:"a.b".c.t"#);
        assert_eq!(
            serde_json::from_value::<MetaLakeTable>(serde_json::to_value(&table).unwrap()).unwrap(),
            table
        );
        let unknown = serde_json::json!({"namespace": ["a"], "table": "t", "table_type": {"type": "sink"}, "extra": 1});
        assert!(serde_json::from_value::<MetaLakeTable>(unknown).is_err());
    }
}
