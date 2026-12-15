//! Z15: a pruned plan reads what it selects, not the table (STA-10). A table of 100,000 live files whose statistics all
//! lead with the predicate's field: plan finds the one file a range selects through data_file_bound, and the files led
//! by another field through data_file_first_field, so it reads and discards next to none. A branch that asked whether
//! each file's first field is distinct from the predicate's could use no index, and read every file of the catalog on
//! every plan. A second range, on another field, is read of the files the first one selects.

use metalake_protocol_tests::differential::{Commit, Outcome, TableChange, commit_protocol};
use metalake_protocol_tests::{Error, connect, fresh_schema, install_protocol, quote_ident};
use serde_json::json;
use uuid::Uuid;

const HELD: i64 = 100_000;

fn table() -> Uuid {
    Uuid::from_u128(0x15)
}

#[tokio::test]
async fn plan_reads_what_it_selects() -> Result<(), Error> {
    let on = connect().await?;
    let schema = fresh_schema("z15");
    install_protocol(&on, &schema).await?;
    let create = Commit {
        ref_id: 1,
        operation: "append".into(),
        tables: vec![TableChange {
            table_id: table(),
            definition: Some(json!({
                "create": {"namespace": ["db"], "name": "t", "location": "gs://lake"},
                "fields": [{"field_id": 1, "new": true, "position": 1, "name": "k", "type": "long", "required": true},
                           {"field_id": 2, "new": true, "position": 2, "name": "v", "type": "long", "required": true}],
                "cluster_key": [1],
            })),
            ..TableChange::default()
        }],
        app: None,
        namespaces: None,
    };
    if let Outcome::Refused(state) = commit_protocol(&on, &schema, &create).await?.outcome {
        return Err(format!("the table was refused: {state}").into());
    }
    let p = quote_ident(&schema);
    // File g holds k in [10g, 10g + 9].
    on.batch_execute(&format!(
        "insert into {p}.data_file (table_id, file_id, ref_id, begin_seq, end_seq, path, spec_id, partition,
                                    record_count, file_size, footer_size, stat_field_ids, lower, upper, null_count, nan_count)
         select '{t}', g, 1, (select max(snapshot_id) from {p}.snapshot), 9223372036854775807,
                'gs://lake/f-' || g || '.parquet', 0, '[]', 10, 1000, 100, array[1, 2],
                array[{p}.encode_long(10 * g), {p}.encode_long(0)],
                array[{p}.encode_long(10 * g + 9), {p}.encode_long(0)], array[0, 0], array[0, 0]
           from generate_series(1, {HELD}) g;
         analyze {p}.data_file",
        t = table()
    ))
    .await?;
    let call = format!(
        "select * from {p}.plan(1, '{t}', 9223372036854775806, array[1, 2], \
                              array[{p}.encode_long(500), null], array[{p}.encode_long(509), {p}.encode_long(0)])",
        t = table()
    );
    let planned = on.query(&call, &[]).await?.len();
    let explained: Vec<String> = on
        .query(&format!("explain (analyze, costs off) {call}"), &[])
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    let text = explained.join("\n");
    on.batch_execute(&format!("drop schema {p} cascade")).await?;
    if planned != 1 {
        return Err(format!("plan selected {planned} files where the range holds 1").into());
    }
    // The rows a scan reads and discards: a branch that reads the table whole discards all of them.
    let discarded = text
        .lines()
        .filter_map(|line| line.trim().strip_prefix("Rows Removed by Filter: "))
        .filter_map(|n| n.parse::<i64>().ok())
        .max()
        .unwrap_or(0);
    if discarded >= HELD / 100 {
        return Err(format!("plan read and discarded {discarded} files of {HELD}:\n{text}").into());
    }
    Ok(())
}
