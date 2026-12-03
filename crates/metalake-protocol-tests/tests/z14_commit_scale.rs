//! Z14: a commit costs what it adds, not the size of its table (CMT-9). The same commit of 1,000 files into a table
//! that holds none and into one that holds 20,000 live files: their times stay within 4x of each other. A CMT-9
//! check that looks at every file the table sees, once per file added, takes 20,000,000 rows to the second commit,
//! seconds, against milliseconds; the check by path reads the few files that bear each path.

use std::time::Instant;

use metalake_protocol_tests::differential::{Commit, Outcome, TableChange, commit_protocol};
use metalake_protocol_tests::records::{FileAdd, stored_file};
use metalake_protocol_tests::{Error, connect, fresh_schema, install_protocol, quote_ident};
use serde_json::json;
use tokio_postgres::Client;
use uuid::Uuid;

const ADDED: i64 = 1_000;
const HELD: i64 = 20_000;
const RATIO: f64 = 4.0;

fn table() -> Uuid {
    Uuid::from_u128(0x14)
}

fn adds(prefix: &str) -> Vec<FileAdd> {
    (0..ADDED)
        .map(|i| stored_file(table(), format!("gs://lake/{prefix}-{i}.parquet"), 10, 1, i, i))
        .collect()
}

async fn commit(on: &Client, schema: &str, change: TableChange) -> Result<(), Error> {
    let c = Commit {
        ref_id: 1,
        operation: "append".into(),
        tables: vec![change],
        app: None,
        namespaces: None,
    };
    match commit_protocol(on, schema, &c).await?.outcome {
        Outcome::Committed(_) => Ok(()),
        Outcome::Refused(state) => Err(format!("the commit was refused: {state}").into()),
    }
}

/// A catalog whose table holds `held` live files on main.
async fn catalog(on: &Client, held: i64) -> Result<String, Error> {
    let schema = fresh_schema("z14");
    install_protocol(on, &schema).await?;
    let create = json!({
        "create": {"namespace": ["db"], "name": "t", "location": "gs://lake"},
        "fields": [{"field_id": 1, "new": true, "position": 1, "name": "k", "type": "long", "required": true}],
        "cluster_key": [1],
    });
    commit(
        on,
        &schema,
        TableChange {
            table_id: table(),
            definition: Some(create),
            ..TableChange::default()
        },
    )
    .await?;
    let p = quote_ident(&schema);
    on.batch_execute(&format!(
        "insert into {p}.data_file (table_id, file_id, ref_id, begin_seq, end_seq, path, spec_id, partition,
                                    record_count, file_size, footer_size)
         select '{t}', 1000000 + g, 1, (select max(snapshot_id) from {p}.snapshot), 9223372036854775807,
                'gs://lake/held-' || g || '.parquet', 0, '[]', 10, 1000, 100
           from generate_series(1, {held}) g;
         analyze {p}.data_file",
        t = table()
    ))
    .await?;
    Ok(schema)
}

#[tokio::test]
async fn commit_cost_does_not_grow_with_the_table() -> Result<(), Error> {
    let on = connect().await?;
    let mut times = Vec::new();
    for held in [0, HELD] {
        let schema = catalog(&on, held).await?;
        let start = Instant::now();
        commit(
            &on,
            &schema,
            TableChange {
                table_id: table(),
                adds: adds("added"),
                ..TableChange::default()
            },
        )
        .await?;
        times.push(start.elapsed().as_secs_f64());
        on.batch_execute(&format!("drop schema {} cascade", quote_ident(&schema)))
            .await?;
    }
    let (empty, full) = (times[0], times[1]);
    println!(
        "commit of {ADDED} files: {:.0} ms into an empty table, {:.0} ms into one of {HELD}",
        empty * 1e3,
        full * 1e3
    );
    // A floor of 50 ms keeps a fast first commit from making the bound too tight to hold on a loaded runner.
    assert!(
        full <= RATIO * empty.max(0.05),
        "a commit into a table of {HELD} files took {full:.3} s, more than {RATIO}x the {empty:.3} s into an empty one"
    );
    Ok(())
}
