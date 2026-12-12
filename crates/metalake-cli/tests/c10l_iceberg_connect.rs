//! C10l: `metalake iceberg connect`, an engine's profile for the lake, in the engine's own form: printed alone on stdout
//! so that a redirection writes it, naming the lake's server, which it starts on the lake's own port and reuses; as a
//! record in `json`; under the catalog's name asked for. Flink's, which fetches its jars, is connected in CI's engines.

mod common;

use common::{lake, metalake, text};
use metalake_client::server::PORTS;

/// What `connect` prints, and what it says apart.
fn connect(dir: &std::path::Path, args: &[&str]) -> (String, String) {
    let output = metalake(dir).args(["iceberg", "connect"]).args(args).output().unwrap();
    assert!(output.status.success(), "{args:?}: {}", text(&output.stderr));
    (text(&output.stdout), text(&output.stderr))
}

/// The server's URI, as `connect` says it apart.
fn uri(said: &str) -> String {
    let start = said.find("http://").expect(said);
    said[start..].split(':').take(3).collect::<Vec<_>>().join(":")
}

#[test]
fn connect_profile_per_engine() {
    let (dir, _) = lake();
    let (_, said) = connect(&dir, &["pyiceberg"]);
    let uri = uri(&said);
    let port: u16 = uri.rsplit(':').next().unwrap().parse().unwrap();
    assert!(PORTS.contains(&port), "the lake's own port: {uri}");

    // The lake's token, which each engine bears as its bearer (REST-11).
    let (json, _) = connect(&dir, &["pyiceberg", "--format", "json"]);
    let profile: serde_json::Value = serde_json::from_str(json.trim()).unwrap();
    let token = profile["properties"]["token"]
        .as_str()
        .expect("the lake's token")
        .to_string();
    assert_eq!(token.len(), 64, "{token}");

    let cases = [
        (
            "pyiceberg",
            vec![format!(
                "    token: \"{token}\"\n    type: \"rest\"\n    uri: \"{uri}\"\n"
            )],
        ),
        ("duckdb", vec![format!("ENDPOINT '{uri}'"), format!("TOKEN '{token}'")]),
        (
            "spark",
            vec![
                format!("spark.sql.catalog.lake.uri {uri}\n"),
                format!("spark.sql.catalog.lake.token {token}\n"),
            ],
        ),
        (
            "trino",
            vec![
                format!("iceberg.rest-catalog.uri={uri}\n"),
                format!("iceberg.rest-catalog.oauth2.token={token}\n"),
            ],
        ),
    ];
    for (engine, expected) in cases {
        let (printed, said) = connect(&dir, &[engine]);
        for line in expected {
            assert!(printed.contains(&line), "{engine}: {line} in {printed}");
        }
        assert_eq!(self::uri(&said), uri, "{engine}: the same server");
    }
    common::ok(&dir, &["iceberg", "stop"]);
}

#[test]
fn connect_profile_json() {
    let (dir, _) = lake();
    let (printed, _) = connect(&dir, &["spark", "--name", "prod", "--format", "json"]);
    let profile: serde_json::Value = serde_json::from_str(printed.trim()).unwrap();
    assert_eq!(profile["engine"], "spark");
    assert_eq!(profile["name"], "prod");
    let uri = profile["uri"].as_str().unwrap();
    assert_eq!(profile["properties"]["spark.sql.catalog.prod.uri"], uri);
    assert_eq!(
        profile["artifacts"],
        serde_json::json!(["org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.11.0"])
    );
    common::ok(&dir, &["iceberg", "stop"]);
}

#[test]
fn connect_refuses_bad_names() {
    let (dir, _) = lake();
    let unknown = metalake(&dir).args(["iceberg", "connect", "hive"]).output().unwrap();
    assert!(!unknown.status.success());
    assert!(text(&unknown.stderr).contains("trino"), "{}", text(&unknown.stderr));

    let bad = metalake(&dir)
        .args(["iceberg", "connect", "duckdb", "--name", "my-lake"])
        .output()
        .unwrap();
    assert!(!bad.status.success());
    assert!(
        text(&bad.stderr).contains("INVALID_ENGINE_CATALOG_NAME"),
        "{}",
        text(&bad.stderr)
    );
}

/// For a server elsewhere (`--uri`): the profile names it and starts nothing here, bearing the token that server was
/// started with when this side has it, and saying the engine only reads when it does not.
#[test]
fn connect_profile_for_a_server_elsewhere() {
    let (dir, _) = lake();
    let with_token = metalake(&dir)
        .args(["iceberg", "connect", "trino", "--uri", "https://iceberg.example:8181/"])
        .env("METALAKE_ICEBERG_TOKEN", "the-servers-token")
        .output()
        .unwrap();
    assert!(with_token.status.success(), "{}", text(&with_token.stderr));
    let file = text(&with_token.stdout);
    assert!(
        file.contains("iceberg.rest-catalog.uri=https://iceberg.example:8181\n"),
        "{file}"
    );
    assert!(
        file.contains("iceberg.rest-catalog.oauth2.token=the-servers-token\n"),
        "{file}"
    );
    assert!(!text(&with_token.stderr).contains("runs at"), "nothing is started here");

    let without = metalake(&dir)
        .args(["iceberg", "connect", "trino", "--uri", "https://iceberg.example:8181"])
        .env_remove("METALAKE_ICEBERG_TOKEN")
        .output()
        .unwrap();
    assert!(without.status.success(), "{}", text(&without.stderr));
    assert!(
        !text(&without.stdout).contains("oauth2.token"),
        "{}",
        text(&without.stdout)
    );
    assert!(
        text(&without.stderr).contains("read only, variable METALAKE_ICEBERG_TOKEN"),
        "{}",
        text(&without.stderr)
    );

    let refused = metalake(&dir)
        .args(["iceberg", "connect", "trino", "--uri", "ftp://iceberg.example"])
        .output()
        .unwrap();
    assert!(!refused.status.success());
}
