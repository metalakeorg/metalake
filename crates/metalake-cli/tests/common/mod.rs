#![allow(dead_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU32, Ordering};

static NEXT: AtomicU32 = AtomicU32::new(0);

pub fn unique() -> String {
    format!("cli_{}_{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed))
}

pub fn url() -> String {
    std::env::var("DATABASE_URL").expect("DATABASE_URL: run CRATE=metalake-cli bash sql/test.sh")
}

pub fn directory() -> PathBuf {
    let dir = std::env::temp_dir().join(unique());
    fs::create_dir_all(&dir).unwrap();
    dir
}

pub fn metalake(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_metalake"));
    command
        .current_dir(dir)
        .env_remove("METALAKE_POSTGRES")
        .env_remove("METALAKE_SCHEMA")
        .env_remove("PGPASSWORD");
    command
}

pub fn run(dir: &Path, args: &[&str]) -> Output {
    metalake(dir).args(args).output().unwrap()
}

pub fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

pub fn ok(dir: &Path, args: &[&str]) -> String {
    let output = run(dir, args);
    assert!(output.status.success(), "{args:?}: {}", text(&output.stderr));
    assert!(output.stderr.is_empty(), "{args:?}: {}", text(&output.stderr));
    text(&output.stdout)
}

pub fn lake() -> (PathBuf, String) {
    let dir = directory();
    let schema = unique();
    ok(&dir, &["init", &url(), "data", "--schema", &schema]);
    (dir, schema)
}

pub fn sql(dir: &Path, statements: &str, format: &str) -> String {
    ok(dir, &["sql", statements, "--format", format])
}

pub fn sql_on(dir: &Path, on: &str, statements: &str, format: &str) -> String {
    let all = sql(dir, &format!("{on}; {statements}"), format);
    let skip = if format == "json" { 1 } else { 2 };
    all.split_inclusive('\n').skip(skip).collect()
}

pub fn table() -> PathBuf {
    let (dir, _) = lake();
    sql(
        &dir,
        "create schema db;
         create table db.t (k bigint not null, s varchar, f double);
         insert into db.t values (1, 'a', 0.5), (2, null, 1.5);",
        "csv",
    );
    dir
}
