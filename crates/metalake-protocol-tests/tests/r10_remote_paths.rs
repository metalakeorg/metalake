use metalake_protocol_tests::differential::{Commit, Outcome, Pair, TableChange, clone_catalog};
use metalake_protocol_tests::records::stored_file;
use metalake_protocol_tests::{Error, connect, fresh_schema, install_protocol, install_reference, quote_ident};
use serde_json::{Value, json};
use uuid::Uuid;

const MAIN: i32 = 1;

async fn fresh() -> Result<Pair, Error> {
    let (protocol, reference) = (fresh_schema("p"), fresh_schema("r"));
    let on_protocol = connect().await?;
    let on_reference = connect().await?;
    install_protocol(&on_protocol, &protocol).await?;
    install_reference(&on_protocol, &reference).await?;
    on_reference
        .batch_execute(&format!("set search_path = {}", quote_ident(&reference)))
        .await?;
    clone_catalog(&on_protocol, &reference, &protocol).await?;
    let pair = Pair {
        protocol,
        reference,
        on_protocol,
        on_reference,
    };
    pair.same_rows().await?;
    Ok(pair)
}

fn change(t: Uuid, paths: &[&str], removes: &[i64], definition: Option<Value>) -> Commit {
    Commit {
        ref_id: MAIN,
        operation: if removes.is_empty() { "append" } else { "delete" }.into(),
        tables: vec![TableChange {
            table_id: t,
            adds: paths.iter().map(|p| stored_file(t, (*p).into(), 10, 1, 0, 9)).collect(),
            removes: removes.to_vec(),
            definition,
            ..TableChange::default()
        }],
        app: None,
        namespaces: None,
    }
}

fn create(name: &str, location: &str) -> Value {
    json!({
        "create": {"namespace": ["db"], "name": name, "location": location},
        "fields": [{"field_id": 1, "new": true, "position": 1, "name": "k", "type": "long", "required": true}],
    })
}

async fn refusals(pair: &Pair, call: &str) -> Result<(Option<String>, Option<String>), Error> {
    let by_protocol = pair
        .on_protocol
        .query(&format!("select {}.{call}", quote_ident(&pair.protocol)), &[])
        .await
        .err()
        .and_then(|e| e.as_db_error().and_then(|d| d.detail()).map(str::to_owned))
        .map(|detail| {
            let detail: Value = serde_json::from_str(&detail).unwrap_or_default();
            detail["condition"].as_str().unwrap_or("none").to_owned()
        });
    let by_reference = pair
        .on_reference
        .query(&format!("select {call}"), &[])
        .await
        .err()
        .and_then(|e| e.code().map(|c| c.code().to_string()));
    Ok((by_protocol, by_reference))
}

fn refused(condition: &str) -> (Option<String>, Option<String>) {
    (Some(condition.into()), Some("22023".into()))
}

#[tokio::test]
async fn rp1_to_rp5_match_reference() -> Result<(), Error> {
    let pair = fresh().await?;

    pair.both("select create_remote_path('acme', 's3://acme/datos/', 'acme-key')")
        .await?;
    pair.same_rows().await?;
    pair.both(
        "insert into meta values ('warehouse', 'gs://lake/wh') on conflict (key) do update set value = excluded.value",
    )
    .await?;
    let t0 = Uuid::from_u128(0xc10);
    let other = pair
        .commit(&change(t0, &[], &[], Some(create("o", "gs://other/o"))))
        .await?;
    assert!(matches!(other, Outcome::Committed(_)));
    for (call, condition) in [
        (
            "create_remote_path('a', 's3://acme/datos/ventas/', 'k')",
            "REMOTE_PATH_OVERLAP.REMOTE_PATH",
        ),
        (
            "create_remote_path('a', 's3://acme/', 'k')",
            "REMOTE_PATH_OVERLAP.REMOTE_PATH",
        ),
        (
            "create_remote_path('a', 'gs://lake/wh/raw/', 'k')",
            "REMOTE_PATH_OVERLAP.WAREHOUSE",
        ),
        (
            "create_remote_path('a', 'gs://other/', 'k')",
            "REMOTE_PATH_OVERLAP.TABLE_LOCATION",
        ),
        (
            "create_remote_path('a', 's3://acme/otros', 'k')",
            "INVALID_REMOTE_PATH_URL",
        ),
        (
            "create_remote_path('acme', 's3://other/', 'k')",
            "REMOTE_PATH_ALREADY_EXISTS",
        ),
        ("drop_remote_path('nadie')", "REMOTE_PATH_NOT_FOUND"),
    ] {
        assert_eq!(refusals(&pair, call).await?, refused(condition), "{call}");
    }
    let listed: Vec<(String, String, String)> = pair
        .on_protocol
        .query(
            &format!(
                "select name, url, credential from {}.remote_paths()",
                quote_ident(&pair.protocol)
            ),
            &[],
        )
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    assert_eq!(listed, [("acme".into(), "s3://acme/datos/".into(), "acme-key".into())]);

    let (a, t) = (Uuid::from_u128(0xa10), Uuid::from_u128(0xb10));
    for location in ["s3://acme/datos/a", "s3://acme"] {
        let created = pair.commit(&change(a, &[], &[], Some(create("a", location)))).await?;
        assert_eq!(created, Outcome::Refused("22023".into()), "{location}");
    }
    let committed = |o: Outcome| matches!(o, Outcome::Committed(_));
    let under = "s3://acme/datos/ventas/a.parquet";
    assert!(committed(
        pair.commit(&change(t, &[under], &[], Some(create("t", "gs://lake/t"))))
            .await?
    ));
    for prefix in ["s3://acme/datos/ventas", "s3://acme/"] {
        let adopted = pair
            .commit(&change(t, &[], &[], Some(json!({"own": [prefix]}))))
            .await?;
        assert_eq!(adopted, Outcome::Refused("22023".into()), "{prefix}");
    }

    assert_eq!(
        refusals(&pair, "drop_remote_path('acme')").await?,
        refused("REMOTE_PATH_IN_USE")
    );
    let id: i64 = pair
        .on_protocol
        .query_one(
            &format!(
                "select file_id from {}.data_file where path = $1",
                quote_ident(&pair.protocol)
            ),
            &[&under],
        )
        .await?
        .get(0);
    assert!(committed(pair.commit(&change(t, &[], &[id], None)).await?));
    assert_eq!(
        refusals(&pair, "drop_remote_path('acme')").await?,
        refused("REMOTE_PATH_IN_USE")
    );
    pair.both("select set_retention(1, min_snapshots => 0); select expire()")
        .await?;
    pair.both("select drop_remote_path('acme')").await?;
    pair.same_rows().await?;
    assert_eq!(
        refusals(&pair, "drop_remote_path('acme')").await?,
        refused("REMOTE_PATH_NOT_FOUND")
    );

    pair.drop().await
}
