use super::profile::{Engine, Profile, Store, Target};
use crate::{Error, Result};

const TYPE: &str = "TYPE";

pub(super) fn profile(name: &str, target: &Target) -> Result<Profile> {
    if target.store == Store::Hdfs {
        return Err(Error::usage(format!(
            "DuckDB reads no HDFS, where the lake's files are ({}): connect Spark, Trino, Flink or PyIceberg",
            target.warehouse
        )));
    }
    let mut profile = Profile::new(Engine::DuckDb, name, target);
    profile.properties.insert(TYPE.into(), "iceberg".into());
    profile.properties.insert("ENDPOINT".into(), target.uri.clone());
    match &target.token {
        Some(token) => profile.properties.insert("TOKEN".into(), token.clone()),
        None => profile.properties.insert("AUTHORIZATION_TYPE".into(), "none".into()),
    };
    Ok(profile)
}

pub(super) fn statements(profile: &Profile) -> Vec<String> {
    let kind = profile.properties.get(TYPE).map(|kind| format!("{TYPE} {kind}"));
    let options = kind
        .into_iter()
        .chain(
            profile
                .properties
                .iter()
                .filter(|(key, _)| *key != TYPE)
                .map(|(key, value)| format!("{key} {}", literal(value))),
        )
        .collect::<Vec<_>>()
        .join(", ");
    vec![
        "INSTALL iceberg".into(),
        "LOAD iceberg".into(),
        format!(
            "ATTACH {} AS {} ({options})",
            literal(&profile.target.asks().unwrap_or_default()),
            profile.name
        ),
    ]
}

pub(super) fn render(profile: &Profile) -> String {
    statements(profile)
        .iter()
        .map(|statement| format!("{statement};\n"))
        .collect()
}

fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

#[cfg(test)]
mod tests {
    use super::super::profile::{Store, profile};
    use super::*;

    fn target(store: Store, warehouse: &str) -> Target {
        Target {
            uri: "http://127.0.0.1:8181".into(),
            store,
            warehouse: warehouse.into(),
            token: None,
            region: None,
            endpoint: None,
            hadoop_conf: None,
            on: None,
            catalog: None,
        }
    }

    #[test]
    fn duckdb_profile_local() {
        let profile = profile(Engine::DuckDb, "lake", &target(Store::Local, "file:///tmp/lake/")).unwrap();
        assert_eq!(profile.properties.len(), 3);
        assert!(profile.startup.is_empty() && profile.artifacts.is_empty());
        assert_eq!(
            profile.statements(),
            [
                "INSTALL iceberg",
                "LOAD iceberg",
                "ATTACH '' AS lake (TYPE iceberg, AUTHORIZATION_TYPE 'none', ENDPOINT 'http://127.0.0.1:8181')",
            ]
        );
        assert_eq!(
            profile.render(),
            "INSTALL iceberg;\nLOAD iceberg;\n\
             ATTACH '' AS lake (TYPE iceberg, AUTHORIZATION_TYPE 'none', ENDPOINT 'http://127.0.0.1:8181');\n"
        );
    }

    #[test]
    fn duckdb_refuses_hdfs() {
        let refused = profile(Engine::DuckDb, "lake", &target(Store::Hdfs, "hdfs://nameservice1/lake")).unwrap_err();
        let message = refused.to_string();
        assert!(
            message.contains("DuckDB reads no HDFS") && message.contains("hdfs://nameservice1/lake"),
            "{message}"
        );
    }

    #[test]
    fn duckdb_profile_object_store() {
        let local = profile(Engine::DuckDb, "lake", &target(Store::Local, "file:///tmp/lake/")).unwrap();
        let s3 = profile(Engine::DuckDb, "lake", &target(Store::S3, "s3://bucket/lake")).unwrap();
        assert_eq!(
            (s3.properties, s3.startup, s3.artifacts),
            (local.properties, local.startup, local.artifacts),
            "it asks for credentials by default"
        );
    }

    #[test]
    fn duckdb_profile_token() {
        let mut target = target(Store::Local, "file:///tmp/lake/");
        target.token = Some("the-token".into());
        let profile = profile(Engine::DuckDb, "lake", &target).unwrap();
        assert!(!profile.properties.contains_key("AUTHORIZATION_TYPE"));
        let attach = &profile.statements()[2];
        assert!(attach.contains("TOKEN 'the-token'"), "{attach}");
    }

    #[test]
    fn duckdb_literal_quoting() {
        assert_eq!(literal("it's"), "'it''s'");
    }
}
