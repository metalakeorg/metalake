use metalake_errors::{Cause, InvalidArtifactPath};

use super::jars;
use super::profile::{Artifact, DELEGATION, Engine, FLINK, NO_QUOTA_PROJECT, Profile, Store, Target};
use crate::{Error, Result};

const TYPE: &str = "type";
pub const HADOOP_CLASSPATH: &str = "HADOOP_CLASSPATH";
pub const JVM_ARGS: &str = "JVM_ARGS";

pub(super) fn profile(name: &str, target: &Target) -> Result<Profile> {
    let mut profile = Profile::new(Engine::Flink, name, target);
    profile.artifacts = std::iter::once(Artifact::iceberg(format!("iceberg-flink-runtime-{FLINK}")))
        .chain(target.store.bundle())
        .chain([
            Artifact::hadoop("hadoop-client-api"),
            Artifact::hadoop("hadoop-client-runtime"),
        ])
        .collect();

    let directory = jars::directory()?;
    let paths = profile
        .artifacts
        .iter()
        .map(|artifact| jars::path(&directory, artifact));
    let classpath = std::env::join_paths(paths)
        .map_err(|e| Error::new(InvalidArtifactPath::new(directory.display().to_string(), Cause::of(e))))?;
    profile
        .startup
        .insert(HADOOP_CLASSPATH.into(), classpath.to_string_lossy().into_owned());

    if target.store == Store::Gcs {
        profile.startup.insert(JVM_ARGS.into(), NO_QUOTA_PROJECT.into());
    }

    profile.properties.insert(TYPE.into(), "iceberg".into());
    profile.properties.insert("catalog-type".into(), "rest".into());
    profile.properties.insert("uri".into(), target.uri.clone());
    if let Some(token) = &target.token {
        profile.properties.insert("token".into(), token.clone());
    }
    if let Some(warehouse) = target.asks() {
        profile.properties.insert("warehouse".into(), warehouse);
    }
    if target.follows_a_session() {
        profile.properties.insert("cache-enabled".into(), "false".into());
    }
    if target.store.bundle().is_some() {
        profile.properties.insert(DELEGATION.0.into(), DELEGATION.1.into());
    }
    Ok(profile)
}

pub(super) fn statements(profile: &Profile) -> Vec<String> {
    let properties = profile
        .properties
        .get_key_value(TYPE)
        .into_iter()
        .chain(profile.properties.iter().filter(|(key, _)| *key != TYPE))
        .map(|(key, value)| format!("{} = {}", literal(key), literal(value)))
        .collect::<Vec<_>>()
        .join(", ");
    vec![format!("CREATE CATALOG {} WITH ({properties})", profile.name)]
}

pub(super) fn render(profile: &Profile) -> String {
    let mut sql = String::new();
    if let Some(classpath) = profile.startup.get(HADOOP_CLASSPATH) {
        sql.push_str(&format!(
            "-- Flink starts with the lake's jars: {HADOOP_CLASSPATH}={classpath}\n"
        ));
    }
    if let Some(options) = profile.startup.get(JVM_ARGS) {
        sql.push_str(&format!(
            "-- and its JVM with {options} (env.java.opts.all on a cluster)\n"
        ));
    }
    for statement in statements(profile) {
        sql.push_str(&format!("{statement};\n"));
    }
    sql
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

    fn classpath(profile: &Profile) -> Vec<std::path::PathBuf> {
        std::env::split_paths(&profile.startup[HADOOP_CLASSPATH]).collect()
    }

    #[test]
    fn flink_profile_local() {
        let profile = profile(Engine::Flink, "lake", &target(Store::Local, "file:///tmp/lake/")).unwrap();
        let classpath = classpath(&profile);
        assert_eq!(classpath.len(), 3, "{classpath:?}");
        assert!(
            classpath[0].ends_with(".metalake/jars/iceberg-flink-runtime-1.20-1.11.0.jar"),
            "{classpath:?}"
        );
        assert!(classpath[1].ends_with("hadoop-client-api-3.4.1.jar"), "{classpath:?}");
        assert!(
            classpath[2].ends_with("hadoop-client-runtime-3.4.1.jar"),
            "{classpath:?}"
        );
        assert_eq!(profile.startup.len(), 1, "the classpath alone: {:?}", profile.startup);
        assert_eq!(profile.artifacts.len(), 3, "each fetched");

        assert_eq!(
            profile.statements(),
            ["CREATE CATALOG lake WITH ('type' = 'iceberg', 'catalog-type' = 'rest', 'uri' = 'http://127.0.0.1:8181')"]
        );
        let rendered = profile.render();
        assert!(
            rendered.starts_with("-- Flink starts with the lake's jars: HADOOP_CLASSPATH="),
            "{rendered}"
        );
        assert!(rendered.ends_with("'uri' = 'http://127.0.0.1:8181');\n"), "{rendered}");
    }

    #[test]
    fn flink_profile_hdfs_as_local() {
        let local = profile(Engine::Flink, "lake", &target(Store::Local, "file:///tmp/lake/")).unwrap();
        let hdfs = profile(Engine::Flink, "lake", &target(Store::Hdfs, "hdfs://nameservice1/lake")).unwrap();
        assert_eq!(
            hdfs.artifacts, local.artifacts,
            "Iceberg's runtime and Hadoop's client, no bundle"
        );
        assert_eq!((&hdfs.startup, &hdfs.properties), (&local.startup, &local.properties));
    }

    #[test]
    fn flink_profile_object_store() {
        let profile = profile(Engine::Flink, "lake", &target(Store::S3, "s3://bucket/lake")).unwrap();
        let classpath = classpath(&profile);
        assert_eq!(classpath.len(), 4);
        assert!(classpath[1].ends_with("iceberg-aws-bundle-1.11.0.jar"), "{classpath:?}");
        let statements = profile.statements();
        assert!(
            statements[0].contains("'header.X-Iceberg-Access-Delegation' = 'vended-credentials'"),
            "{statements:?}"
        );
    }

    #[test]
    fn flink_profile_gcs_bills_no_project() {
        let gcs = profile(Engine::Flink, "lake", &target(Store::Gcs, "gs://bucket/lake")).unwrap();
        assert_eq!(gcs.startup[JVM_ARGS], "-DGOOGLE_APPLICATION_CREDENTIALS=");
        assert!(
            gcs.render().contains("-DGOOGLE_APPLICATION_CREDENTIALS="),
            "{}",
            gcs.render()
        );
        let s3 = profile(Engine::Flink, "lake", &target(Store::S3, "s3://bucket/lake")).unwrap();
        assert!(!s3.startup.contains_key(JVM_ARGS));
    }

    #[test]
    fn flink_profile_token() {
        let mut target = target(Store::Local, "file:///tmp/lake/");
        target.token = Some("the-token".into());
        let profile = profile(Engine::Flink, "lake", &target).unwrap();
        assert!(
            profile.statements()[0].contains("'token' = 'the-token'"),
            "{:?}",
            profile.statements()
        );
    }

    #[test]
    fn flink_profile_name() {
        let profile = profile(Engine::Flink, "prod", &target(Store::Local, "file:///tmp/lake/")).unwrap();
        assert!(profile.statements()[0].starts_with("CREATE CATALOG prod WITH"));
    }
}
