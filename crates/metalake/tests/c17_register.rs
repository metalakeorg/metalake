//! C17: registering files in place. A Hive table's directory (Parquet with no field ids, `dt=` directories, `_SUCCESS`
//! and a `.crc`) becomes a table with one run: created with its name mapping, its files' rows and statistics, read
//! back with the partition column. A check commits nothing; a refused file stops the run before any commit; a second
//! run adds only what is new; adopting records the source as owned, and strays then lists it (RET-7b).

mod common;

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Int64Type};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use common::{fresh_schema, refused_as, url};
use futures_util::TryStreamExt;
use metalake::register::{BATCH, Register, register};
use metalake::{Catalog, CatalogConfig, Scan, Storage};
use object_store::memory::InMemory;
use parquet::arrow::ArrowWriter;
use serde_json::json;

fn hive_file(keys: &[i64]) -> Bytes {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Utf8, true),
    ]));
    let values: Vec<String> = keys.iter().map(|k| format!("v{k}")).collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(keys.to_vec())),
        Arc::new(StringArray::from(values)),
    ];
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema.clone(), None).unwrap();
    writer.write(&RecordBatch::try_new(schema, columns).unwrap()).unwrap();
    writer.close().unwrap();
    Bytes::from(bytes)
}

const SOURCE: &str = "memory:///wh/hive/ventas";

fn request<'a>(check: bool, adopt: bool) -> Register<'a> {
    Register {
        source: Some(SOURCE),
        namespace: &["db"],
        name: "ventas",
        partition: vec![("dt", "date")],
        adopt,
        location: None,
        check,
        batch: BATCH,
    }
}

async fn rows(catalog: &Catalog, storage: &Storage) -> Result<Vec<(i64, i32)>, Box<dyn std::error::Error>> {
    let table = catalog.branch("main").await?.table(&["db"], "ventas").await?;
    let scan = Scan::new(catalog, &table).columns(["k", "dt"])?;
    let batches: Vec<RecordBatch> = scan.read(scan.plan().await?, storage).try_collect().await?;
    let mut rows: Vec<(i64, i32)> = batches
        .iter()
        .flat_map(|b| {
            let (k, dt) = (
                b.column(0).as_primitive::<Int64Type>(),
                b.column(1).as_primitive::<Date32Type>(),
            );
            (0..b.num_rows()).map(|i| (k.value(i), dt.value(i))).collect::<Vec<_>>()
        })
        .collect();
    rows.sort();
    Ok(rows)
}

#[tokio::test]
async fn c17_register_a_hive_directory() -> Result<(), Box<dyn std::error::Error>> {
    let schema = fresh_schema();
    let catalog = Catalog::init(
        CatalogConfig::new(url(), schema.clone()).warehouse("memory:///wh"),
        None,
    )
    .await?;
    let storage = Storage::from_store("memory:///wh", Arc::new(InMemory::new()))?;
    let main = catalog.branch("main").await?;
    for (path, bytes) in [
        ("dt=2024-01-02/part-0.parquet", hive_file(&[1, 2])),
        ("dt=2024-01-03/part-0.parquet", hive_file(&[3])),
        ("_SUCCESS", Bytes::new()),
        ("dt=2024-01-02/.part-0.parquet.crc", Bytes::from_static(b"crc")),
    ] {
        storage.put(&format!("{SOURCE}/{path}"), bytes).await?;
    }

    // A check reports and commits nothing.
    let checked = register(&main, &storage, &request(true, false)).await?;
    assert_eq!(
        (checked.registered, checked.skipped_hidden, checked.rows),
        (2, 2, 3),
        "{checked:?}"
    );
    assert!(checked.commits.is_empty() && checked.refused.is_empty(), "{checked:?}");
    assert_eq!(
        refused_as(main.table(&["db"], "ventas").await).as_deref(),
        Some("TABLE_NOT_FOUND"),
        "no table yet"
    );

    // A file that is not Parquet stops the run before any commit.
    storage
        .put(
            &format!("{SOURCE}/dt=2024-01-04/notes.txt"),
            Bytes::from_static(b"not parquet"),
        )
        .await?;
    let refused = register(&main, &storage, &request(false, false)).await?;
    assert_eq!(refused.refused.len(), 1, "{refused:?}");
    assert_eq!(refused.refused[0].rule, "parquet");
    assert_eq!(
        refused.refused[0].condition, "INVALID_PARQUET_FILE.TOO_SMALL",
        "11 bytes"
    );
    assert!(refused.commits.is_empty());
    assert_eq!(
        refused_as(main.table(&["db"], "ventas").await).as_deref(),
        Some("TABLE_NOT_FOUND")
    );
    storage.delete(&format!("{SOURCE}/dt=2024-01-04/notes.txt")).await?;

    // The run: created, registered, read back with dt from the directories.
    let first = register(&main, &storage, &request(false, false)).await?;
    assert!(
        first.created && first.registered == 2 && first.commits.len() == 2,
        "{first:?}"
    );
    let (jan2, jan3, jan5) = (19724, 19725, 19727);
    assert_eq!(rows(&catalog, &storage).await?, [(1, jan2), (2, jan2), (3, jan3)]);
    let table = main.table(&["db"], "ventas").await?;
    assert!(table.properties().contains_key(metalake::mapping::PROPERTY));
    let planned: Vec<_> = Scan::new(&catalog, &table).plan().await?.try_collect().await?;
    assert!(
        planned
            .iter()
            .all(|t| t.path.as_deref().is_some_and(|p| p.starts_with(SOURCE))),
        "in place"
    );

    // Again, with one file more and adopting: only the new one, and the source is owned.
    storage
        .put(&format!("{SOURCE}/dt=2024-01-05/part-0.parquet"), hive_file(&[4]))
        .await?;
    let second = register(&main, &storage, &request(false, true)).await?;
    assert!(
        !second.created && second.registered == 1 && second.already == 2,
        "{second:?}"
    );
    assert_eq!(second.adopted.as_deref(), Some(SOURCE));
    assert_eq!(
        rows(&catalog, &storage).await?,
        [(1, jan2), (2, jan2), (3, jan3), (4, jan5)]
    );
    let pool = metalake_pg::Pool::new(&url(), 1)?;
    let owned = metalake_pg::Protocol::new(&schema)
        .owned_prefixes(&pool.get().await?, table.id())
        .await?;
    assert_eq!(owned, [SOURCE]);

    // Owned now, the source is listed by strays: what is there and was never registered, Hive's `_SUCCESS` and `.crc`
    // and a file it left, becomes expired intents for orphans to delete; the registered files do not.
    storage
        .put(&format!("{SOURCE}/dt=2024-01-02/old.orc"), Bytes::from_static(b"orc"))
        .await?;
    let table = main.table(&["db"], "ventas").await?;
    let strays = catalog
        .maintenance()
        .strays(&table, &storage, std::time::Duration::ZERO)
        .await?;
    assert_eq!(strays, 3);
    assert_eq!(rows(&catalog, &storage).await?.len(), 4);

    // A source on another store is refused, naming both.
    let elsewhere = Register {
        source: Some("s3://other/hive"),
        ..request(true, false)
    };
    let refused = register(&main, &storage, &elsewhere).await.unwrap_err();
    let report = &refused;
    assert_eq!(report.condition().name(), "WAREHOUSE_PATH_MISMATCH");
    assert_eq!(report.param("value").as_deref(), Some("s3://other/hive"));
    assert_eq!(report.param("warehouse").as_deref(), Some("memory://"));
    Ok(())
}

/// A table registered as a user says it: a path in the store, its partition found in its directories, and run again
/// with no source, from where it was registered.
#[tokio::test]
async fn c17_register_discovers_and_remembers() -> Result<(), Box<dyn std::error::Error>> {
    let catalog = Catalog::init(
        CatalogConfig::new(url(), fresh_schema()).warehouse("memory:///wh"),
        None,
    )
    .await?;
    let storage = Storage::from_store("memory:///wh", Arc::new(InMemory::new()))?;
    let main = catalog.branch("main").await?;
    let source = "memory:///wh/raw/pedidos";
    for path in ["year=2024/month=1/part-0.parquet", "year=2024/month=12/part-0.parquet"] {
        storage.put(&format!("{source}/{path}"), hive_file(&[1])).await?;
    }
    let found = |source| Register {
        source,
        namespace: &["ventas"],
        name: "pedidos",
        partition: vec![],
        adopt: false,
        location: None,
        check: false,
        batch: BATCH,
    };

    // A file laid out otherwise than the first is refused, saying how.
    storage
        .put(&format!("{source}/region=EU/part-0.parquet"), hive_file(&[9]))
        .await?;
    let refused = register(&main, &storage, &found(Some("/wh/raw/pedidos"))).await?;
    assert_eq!(refused.refused.len(), 1, "{refused:?}");
    assert_eq!(refused.refused[0].rule, "partition");
    assert!(
        refused.refused[0]
            .condition
            .starts_with("INVALID_REGISTER_PARTITION_FIELD."),
        "{refused:?}"
    );
    storage.delete(&format!("{source}/region=EU/part-0.parquet")).await?;

    // A path in the store, no partition said: both found.
    let first = register(&main, &storage, &found(Some("/wh/raw/pedidos/"))).await?;
    assert_eq!(first.source, source);
    assert_eq!(
        first.partition,
        [
            ("year".to_string(), "int".to_string()),
            ("month".to_string(), "int".to_string())
        ]
    );
    assert!(first.created && first.registered == 2, "{first:?}");
    let table = main.table(&["ventas"], "pedidos").await?;
    assert_eq!(
        table
            .properties()
            .get(metalake::register::SOURCE_PROPERTY)
            .map(String::as_str),
        Some(source)
    );

    // Again with no source: from the one it keeps, its partition its own.
    storage
        .put(&format!("{source}/year=2025/month=1/part-0.parquet"), hive_file(&[2]))
        .await?;
    let again = register(&main, &storage, &found(None)).await?;
    assert!(
        !again.created && again.registered == 1 && again.already == 2,
        "{again:?}"
    );
    assert_eq!(again.partition, first.partition);

    // A declared partition the table does not have is refused; nothing to register from, a new table says so.
    let other = Register {
        partition: vec![("year", "string")],
        ..found(None)
    };
    assert_eq!(
        refused_as(register(&main, &storage, &other).await).as_deref(),
        Some("REGISTER_PARTITION_CONFLICT")
    );
    let unknown = Register {
        name: "nada",
        ..found(None)
    };
    let said = register(&main, &storage, &unknown).await.unwrap_err();
    let report = &said;
    assert_eq!(report.condition().name(), "MISSING_REGISTER_SOURCE.TABLE_NOT_FOUND");
    assert_eq!(report.param("table").as_deref(), Some("ventas.nada"));

    // A table that keeps no source, as one registered by 0.9.0: run with one and nothing new, it keeps it by a commit
    // of its own, and from then on needs none.
    let table = main.table(&["ventas"], "pedidos").await?;
    let forgotten = json!({"properties": {metalake::register::SOURCE_PROPERTY: null}});
    main.transaction().define(table.id(), forgotten).commit().await?;
    let table = main.table(&["ventas"], "pedidos").await?;
    assert!(!table.properties().contains_key(metalake::register::SOURCE_PROPERTY));
    assert_eq!(
        refused_as(register(&main, &storage, &found(None)).await).as_deref(),
        Some("MISSING_REGISTER_SOURCE.NO_SOURCE"),
        "no source kept, none given"
    );
    let kept = register(&main, &storage, &found(Some("/wh/raw/pedidos"))).await?;
    assert!(kept.registered == 0 && kept.commits.len() == 1, "{kept:?}");
    let table = main.table(&["ventas"], "pedidos").await?;
    assert_eq!(
        table
            .properties()
            .get(metalake::register::SOURCE_PROPERTY)
            .map(String::as_str),
        Some(source)
    );
    assert!(
        table.properties().contains_key(metalake::mapping::PROPERTY),
        "the other properties stay"
    );
    let again = register(&main, &storage, &found(None)).await?;
    assert!(again.registered == 0 && again.commits.is_empty(), "{again:?}");
    Ok(())
}

/// A Hive database's directory registered as a schema: each prefix under it a table, by its name, its partition
/// found; one that refuses leaves the others registered; run again, a table new under it is registered and the
/// others take what is new. A prefix that is a table, partitioned or with files of its own, is refused.
#[tokio::test]
async fn c17_register_a_schema() -> Result<(), Box<dyn std::error::Error>> {
    use metalake::register::{RegisterSchema, register_schema};
    let catalog = Catalog::init(
        CatalogConfig::new(url(), fresh_schema()).warehouse("memory:///wh"),
        None,
    )
    .await?;
    let storage = Storage::from_store("memory:///wh", Arc::new(InMemory::new()))?;
    let main = catalog.branch("main").await?;
    let db = "memory:///wh/hive/curated.db";
    for (path, bytes) in [
        ("ventas/dt=2024-01-01/000000_0", hive_file(&[1, 2])),
        ("ventas/dt=2024-01-02/000000_0", hive_file(&[3])),
        ("clientes/000000_0", hive_file(&[7])),
        ("raros/000000_0", Bytes::from_static(b"ORC, not Parquet")),
        ("otra.db/t/000000_0", hive_file(&[9])),
        ("_tmp/x", Bytes::from_static(b"hidden")),
    ] {
        storage.put(&format!("{db}/{path}"), bytes).await?;
    }
    let schema = |source| RegisterSchema {
        source,
        namespace: &["curated"],
        adopt: false,
        check: false,
        batch: BATCH,
    };

    let first = register_schema(&main, &storage, &schema("/wh/hive/curated.db")).await?;
    let names: Vec<&str> = first.tables.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(names, ["clientes", "otra.db", "raros", "ventas"]);
    let table = |name: &str| first.tables.iter().find(|t| t.name == name).unwrap();
    let ventas = table("ventas").report.as_ref().unwrap();
    assert!(ventas.created && ventas.registered == 2, "{ventas:?}");
    assert_eq!(ventas.partition, [("dt".to_string(), "date".to_string())]);
    assert_eq!(table("clientes").report.as_ref().unwrap().registered, 1);
    assert_eq!(table("raros").report.as_ref().unwrap().refused[0].rule, "parquet");
    assert!(table("otra.db").error.as_deref().unwrap().contains("(hive database)"));
    assert!(main.table(&["curated"], "ventas").await.is_ok());
    assert_eq!(
        refused_as(main.table(&["curated"], "raros").await).as_deref(),
        Some("TABLE_NOT_FOUND"),
        "a refused table commits nothing"
    );

    // Again: a table new under the prefix is registered, the others take what is new.
    storage
        .put(&format!("{db}/productos/000000_0"), hive_file(&[5]))
        .await?;
    storage
        .put(&format!("{db}/ventas/dt=2024-01-03/000000_0"), hive_file(&[4]))
        .await?;
    let again = register_schema(&main, &storage, &schema(db)).await?;
    let table = |name: &str| {
        again
            .tables
            .iter()
            .find(|t| t.name == name)
            .unwrap()
            .report
            .clone()
            .unwrap()
    };
    assert!(table("productos").created && table("productos").registered == 1);
    assert!(!table("ventas").created && table("ventas").registered == 1 && table("ventas").already == 2);
    assert_eq!(table("clientes").registered, 0);

    // A table is not a schema.
    let parted = register_schema(&main, &storage, &schema("/wh/hive/curated.db/ventas")).await;
    let parted = parted.unwrap_err();
    let report = &parted;
    assert_eq!(report.condition().name(), "INVALID_REGISTER_SCHEMA_SOURCE.PARTITIONED");
    assert!(
        report.param("path").is_some_and(|p| p.starts_with("dt=")),
        "partitioned: {parted}"
    );
    let own = register_schema(&main, &storage, &schema("/wh/hive/curated.db/clientes")).await;
    let own = own.unwrap_err();
    let report = &own;
    assert_eq!(
        report.condition().name(),
        "INVALID_REGISTER_SCHEMA_SOURCE.FILES_AT_ROOT"
    );
    assert_eq!(report.param("path").as_deref(), Some("000000_0"), "files of its own");
    Ok(())
}

/// A file of two text columns that carries its own field ids, as an Iceberg writer leaves them.
fn file_with_ids(first: i32, second: i32) -> Bytes {
    let id = |id: i32| [("PARQUET:field_id".to_string(), id.to_string())].into_iter().collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("first", DataType::Utf8, true).with_metadata(id(first)),
        Field::new("second", DataType::Utf8, true).with_metadata(id(second)),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["is-first"])),
        Arc::new(StringArray::from(vec!["is-second"])),
    ];
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema.clone(), None).unwrap();
    writer.write(&RecordBatch::try_new(schema, columns).unwrap()).unwrap();
    writer.close().unwrap();
    Bytes::from(bytes)
}

/// Files that carry field ids are read by them (ENG-3, step 1): the table takes their ids, so each column reads as
/// itself. A file whose ids say other columns than the table's, or than another file's, is refused.
#[tokio::test]
async fn c17_register_keeps_the_files_field_ids() -> Result<(), Box<dyn std::error::Error>> {
    let catalog = Catalog::init(
        CatalogConfig::new(url(), fresh_schema()).warehouse("memory:///wh"),
        None,
    )
    .await?;
    let storage = Storage::from_store("memory:///wh", Arc::new(InMemory::new()))?;
    let main = catalog.branch("main").await?;
    let source = "memory:///wh/iceberg/crossed";
    let request = Register {
        source: Some(source),
        namespace: &["db"],
        name: "crossed",
        partition: vec![],
        adopt: false,
        location: None,
        check: false,
        batch: BATCH,
    };

    // Two files whose ids disagree on a column: nothing registered.
    storage.put(&format!("{source}/a.parquet"), file_with_ids(2, 1)).await?;
    storage.put(&format!("{source}/b.parquet"), file_with_ids(3, 1)).await?;
    let refused = register(&main, &storage, &request).await?;
    assert_eq!(refused.refused.len(), 1, "{refused:?}");
    assert_eq!(
        refused.refused[0].condition,
        "INVALID_REGISTER_FIELD_ID.COLUMN_CONFLICT"
    );
    storage.delete(&format!("{source}/b.parquet")).await?;

    // The table takes the files' ids, and each column reads its own values.
    let report = register(&main, &storage, &request).await?;
    assert!(report.created && report.refused.is_empty(), "{report:?}");
    let table = main.table(&["db"], "crossed").await?;
    let ids: Vec<(String, i32)> = table.fields().iter().map(|f| (f.name.clone(), f.field_id)).collect();
    assert_eq!(ids, [("first".to_string(), 2), ("second".to_string(), 1)]);
    let scan = Scan::new(&catalog, &table).columns(["first", "second"])?;
    let batches: Vec<RecordBatch> = scan.read(scan.plan().await?, &storage).try_collect().await?;
    let row: Vec<&str> = (0..2)
        .map(|c| batches[0].column(c).as_string::<i32>().value(0))
        .collect();
    assert_eq!(row, ["is-first", "is-second"]);

    // A later file whose ids cross the table's columns is refused, and the table holds what it held.
    storage.put(&format!("{source}/c.parquet"), file_with_ids(1, 2)).await?;
    let again = register(&main, &storage, &request).await?;
    assert_eq!(again.refused.len(), 1, "{again:?}");
    assert_eq!(again.refused[0].condition, "INVALID_REGISTER_FIELD_ID.NAME_MISMATCH");
    assert!(again.commits.is_empty());
    Ok(())
}

/// A table registered from under a remote path: its files stay in the remote store, read through it, and the lake
/// writes nothing there.
#[tokio::test]
async fn c17_register_from_a_remote_path() -> Result<(), Box<dyn std::error::Error>> {
    use metalake::RemotePath;
    use object_store::path::Path;
    use object_store::{ObjectStoreExt, PutPayload};

    let catalog = Catalog::init(
        CatalogConfig::new(url(), fresh_schema()).warehouse("memory:///wh"),
        None,
    )
    .await?;
    let remote = Arc::new(InMemory::new());
    for (path, bytes) in [
        ("datos/ventas/dt=2024-01-02/part-0.parquet", hive_file(&[1, 2])),
        ("datos/ventas/dt=2024-01-03/part-0.parquet", hive_file(&[3])),
    ] {
        remote.put(&Path::from(path), PutPayload::from(bytes)).await?;
    }
    let acme = RemotePath {
        id: uuid::Uuid::new_v4(),
        name: "acme".into(),
        url: "memory://acme/datos/".into(),
        credential: "acme".into(),
    };
    let storage =
        Storage::from_store("memory:///wh", Arc::new(InMemory::new()))?.with_remote_store(acme, remote.clone());
    let main = catalog.branch("main").await?;
    let report = register(
        &main,
        &storage,
        &Register {
            source: Some("memory://acme/datos/ventas"),
            ..request(false, false)
        },
    )
    .await?;
    assert!(report.created && report.registered == 2, "{report:?}");
    assert_eq!(rows(&catalog, &storage).await?, [(1, 19724), (2, 19724), (3, 19725)]);

    // The table's files are the remote store's own, where they were.
    let table = main.table(&["db"], "ventas").await?;
    let paths: Vec<String> = Scan::new(&catalog, &table)
        .list()
        .await?
        .map_ok(|f| f.path.unwrap_or_default())
        .try_collect()
        .await?;
    assert!(
        paths.iter().all(|p| p.starts_with("memory://acme/datos/ventas/")),
        "{paths:?}"
    );
    let refused = storage
        .put("memory://acme/datos/ventas/x.parquet", Bytes::from_static(b"x"))
        .await
        .unwrap_err();
    assert_eq!(common::condition(&refused).as_deref(), Some("REMOTE_PATH_READ_ONLY"));
    Ok(())
}
