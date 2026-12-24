//! What a query reads: a join spares the larger table the files its keys cannot be in, and a result read again has the
//! same rows.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use datafusion::arrow::util::pretty::pretty_format_batches;
use futures_util::TryStreamExt;
use metalake_client::{Lake, Prepared, Session};

/// The days of a week are in one file of `sales`, and `days` says which week each is of.
const WEEK: &str = "select count(*) as c, sum(n) as n from demo.sales join demo.days using (day) where week = 'first'";

async fn rows(prepared: &Prepared) -> String {
    let batches: Vec<_> = prepared.read().unwrap().try_collect().await.unwrap();
    pretty_format_batches(&batches).unwrap().to_string()
}

async fn run(session: &Session, text: &str) -> Prepared {
    session.run(text).await.unwrap_or_else(|e| panic!("{text}: {e}"))
}

fn parquet(dir: &Path) -> BTreeSet<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return BTreeSet::new();
    };
    let paths = entries.map(|e| e.unwrap().path());
    paths
        .flat_map(|p| match p.is_dir() {
            true => parquet(&p),
            false => BTreeSet::from([p]),
        })
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .collect()
}

/// A lake whose `demo.sales` has 50,000 rows of each week, and the files of the second.
async fn lake(name: &str) -> (Session, BTreeSet<PathBuf>) {
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL: run CRATE=metalake-client bash sql/test.sh");
    let schema = format!("reads_sql_{name}_{}", std::process::id());
    let dir = std::env::temp_dir().join(&schema);
    let data = dir.join("data");
    let lake = Lake::create(&url, Some(&data.to_string_lossy()), Some(&schema), Some(&dir), Some(2))
        .await
        .expect("a lake");
    let session = Session::new(&lake).await.unwrap();
    for text in [
        "create schema demo",
        "create table demo.days (day bigint, week varchar)",
        "create table demo.sales (day bigint, n bigint)",
        "insert into demo.days select value, case when value <= 7 then 'first' else 'second' end
         from generate_series(1, 14)",
        "insert into demo.sales select 1 + value % 7, value from generate_series(1, 50000)",
    ] {
        run(&session, text).await;
    }
    let first = parquet(&data);
    run(
        &session,
        "insert into demo.sales select 8 + value % 7, value from generate_series(1, 50000)",
    )
    .await;
    let second: BTreeSet<_> = parquet(&data).difference(&first).cloned().collect();
    assert!(
        !first.is_empty() && !second.is_empty(),
        "each week is in files of its own"
    );
    (session, second)
}

#[tokio::test]
async fn a_join_skips_the_files_its_keys_are_not_in() {
    let (session, second) = lake("skip").await;
    let whole = rows(&run(&session, WEEK).await).await;
    assert!(whole.contains("50000"), "{whole}");
    // Without the second week's files, only a read that skips them has an answer.
    for file in second {
        std::fs::remove_file(file).unwrap();
    }
    let prepared = run(&session, WEEK).await;
    assert_eq!(rows(&prepared).await, whole);
    assert_eq!(rows(&prepared).await, whole, "nor does a second read open them");
}

#[tokio::test]
async fn a_result_read_again_has_the_same_rows() {
    let (session, _) = lake("again").await;
    let texts = [
        WEEK,
        "select min(n) as a, max(n) as z from demo.sales",
        "select day, n from demo.sales order by n desc, day limit 3",
    ];
    let mut read = Vec::new();
    for text in texts {
        let prepared = run(&session, text).await;
        let first = rows(&prepared).await;
        read.push((text, prepared, first));
    }
    run(&session, "insert into demo.sales values (1, -1), (1, 90000)").await;
    for (text, prepared, first) in read {
        assert_eq!(rows(&prepared).await, first, "{text}");
        assert_eq!(rows(&prepared).await, first, "{text}, a third time");
        assert_ne!(rows(&run(&session, text).await).await, first, "{text}, run again");
    }
}
