//! `metalake credential` (the credentials of a lake's remote paths): named, listed and forgotten in the lake's file,
//! reaching nothing, a secret only as the variable that holds it. Run by
//! `CRATE=metalake-cli bash sql/test.sh --test c21_credentials`.

mod common;

use std::fs;

use common::{directory, ok, run};
use serde_json::Value;

#[test]
fn a_credential_is_named_listed_and_forgotten_with_nothing_running() {
    let dir = directory();
    fs::write(
        dir.join("metalake.toml"),
        "# the team's lake\npostgres = \"postgresql://nobody@127.0.0.1:1/none\"\n",
    )
    .unwrap();
    let added = ok(
        &dir,
        &[
            "credential",
            "add",
            "acme",
            "--option",
            "aws_region=eu-west-1",
            "--option-env",
            "aws_secret_access_key=ACME_SECRET",
            "--format",
            "json",
        ],
    );
    let row: Value = serde_json::from_str(added.lines().next().unwrap()).unwrap();
    assert_eq!(row["name"], "acme");
    assert_eq!(
        row["options"],
        "aws_region=eu-west-1, aws_secret_access_key=$ACME_SECRET"
    );

    let file = fs::read_to_string(dir.join("metalake.toml")).unwrap();
    assert!(file.starts_with("# the team's lake\n"), "{file}");
    assert!(file.contains("[credentials.acme]"), "{file}");
    assert!(
        file.contains("aws_secret_access_key = { env = \"ACME_SECRET\" }"),
        "{file}"
    );

    let listed = ok(&dir, &["credential", "list", "--format", "json"]);
    assert_eq!(listed.lines().count(), 1, "{listed}");

    let malformed = run(&dir, &["credential", "add", "acme", "--option", "aws_region"]);
    assert_eq!(malformed.status.code(), Some(2), "a usage error");

    ok(&dir, &["credential", "remove", "acme"]);
    assert!(!fs::read_to_string(dir.join("metalake.toml")).unwrap().contains("acme"));
    ok(&dir, &["credential", "remove", "acme"]);
}
