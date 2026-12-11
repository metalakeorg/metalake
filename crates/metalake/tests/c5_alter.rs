//! C5c: a table's definition changed as `alter table` asks, on a branch: a column added, renamed, widened, made
//! optional and dropped, and the table renamed, each under the ids the format keeps (TYP-2, TYP-3, TBL-1). The rows
//! written before read under the new definition. What the format does not allow is refused, and changes nothing. A
//! table's partitioning evolves as Iceberg's does: a new default spec, the files written before keeping theirs (TBL-3).

mod common;

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use common::{fresh_schema, refused_as, url};
use futures_util::TryStreamExt;
use metalake::partition::Scalar;
use metalake::{
    Catalog, CatalogConfig, NewTable, PartitionTerm, Scan, Storage, TableChange, TableWriter, WriteOptions,
};
use serde_json::json;

#[tokio::test]
async fn alter_a_table_with_rows() -> Result<(), Box<dyn std::error::Error>> {
    let catalog = Catalog::init(
        CatalogConfig::new(url(), fresh_schema()).warehouse("memory:///wh"),
        None,
    )
    .await?;
    let storage = Storage::in_memory();
    let main = catalog.branch("main").await?;
    let shape = Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("s", DataType::Utf8, true),
        Field::new("gone", DataType::Utf8, true),
    ]);
    let (tx, _) = main.transaction().create_namespace(&["db"]).create_table(NewTable {
        namespace: &["db"],
        name: "t",
        schema: &shape,
        location: None,
        cluster_key: vec![],
        partitioning: vec![],
        properties: vec![],
    })?;
    tx.commit().await?;
    let t = main.table(&["db"], "t").await?;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![1, 2])),
        Arc::new(StringArray::from(vec![Some("a"), None])),
        Arc::new(StringArray::from(vec!["x", "y"])),
    ];
    let mut writer = TableWriter::new(&catalog, &t, storage.clone(), WriteOptions::default())?;
    writer
        .write(&RecordBatch::try_new(t.schema().clone(), columns)?)
        .await?;
    main.transaction().append(writer.finish().await?).commit().await?;

    // On a branch: main keeps its table as it was.
    let dev = main.create_branch("dev").await?;
    let t = dev.table(&["db"], "t").await?;
    let changes = [
        TableChange::Widen {
            column: "k".into(),
            ty: DataType::Int64,
        },
        TableChange::RenameColumn {
            from: "s".into(),
            to: "label".into(),
        },
        TableChange::DropNotNull("k".into()),
        TableChange::DropColumn("gone".into()),
        TableChange::AddColumn {
            name: "n".into(),
            ty: DataType::Int64,
            required: true,
            default: Some(json!(7)),
            doc: Some("added".into()),
        },
        TableChange::Rename {
            namespace: vec!["db".into()],
            name: "u".into(),
        },
    ];
    dev.transaction().alter(&t, &changes).await?.commit().await?;

    let u = dev.table(&["db"], "u").await?;
    let fields: Vec<(&str, &str, bool)> = u
        .fields()
        .iter()
        .map(|f| (f.name.as_str(), f.ty.as_str(), f.required))
        .collect();
    assert_eq!(
        fields,
        [("k", "long", false), ("label", "string", false), ("n", "long", true)]
    );
    assert_eq!(u.fields()[0].field_id, t.fields()[0].field_id, "a column keeps its id");
    assert_eq!(
        refused_as(dev.table(&["db"], "t").await).as_deref(),
        Some("TABLE_NOT_FOUND")
    );
    let main_t = main.table(&["db"], "t").await?;
    assert_eq!(main_t.fields().len(), 3, "main is as it was");

    // The rows written before, under the new definition: widened, renamed, the dropped column gone, the added one its
    // default.
    let scan = Scan::new(&catalog, &u);
    let batches: Vec<RecordBatch> = scan.read(scan.plan().await?, &storage).try_collect().await?;
    let batch = &batches[0];
    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        ["k", "label", "n"]
    );
    assert_eq!(batch.column(0).as_primitive::<Int64Type>().values().to_vec(), [1, 2]);
    assert_eq!(batch.column(2).as_primitive::<Int64Type>().values().to_vec(), [7, 7]);

    // Refused, and nothing changes.
    let refusals = [
        (
            TableChange::Widen {
                column: "k".into(),
                ty: DataType::Int32,
            },
            "CANNOT_CHANGE_COLUMN_TYPE",
        ),
        (
            TableChange::AddColumn {
                name: "r".into(),
                ty: DataType::Utf8,
                required: true,
                default: None,
                doc: None,
            },
            "MISSING_COLUMN_DEFAULT",
        ),
        (
            TableChange::RenameColumn {
                from: "k".into(),
                to: "label".into(),
            },
            "COLUMN_ALREADY_EXISTS",
        ),
        (TableChange::DropColumn("nope".into()), "COLUMN_NOT_FOUND"),
    ];
    for (change, condition) in refusals {
        let refused = dev.transaction().alter(&u, std::slice::from_ref(&change)).await;
        assert_eq!(refused_as(refused).as_deref(), Some(condition), "{change:?}");
    }
    assert_eq!(dev.table(&["db"], "u").await?.fields(), u.fields());
    Ok(())
}

/// The rows of a table, as a scan reads them, and the spec of each file it plans.
async fn planned(scan: &Scan, storage: &Storage) -> Result<(usize, Vec<i32>), Box<dyn std::error::Error>> {
    let tasks: Vec<metalake::ScanTask> = scan.plan().await?.try_collect().await?;
    let mut specs: Vec<i32> = tasks.iter().map(|t| t.spec_id).collect();
    specs.sort();
    let batches: Vec<RecordBatch> = scan
        .read(Box::pin(futures_util::stream::iter(tasks.into_iter().map(Ok))), storage)
        .try_collect()
        .await?;
    Ok((batches.iter().map(RecordBatch::num_rows).sum(), specs))
}

/// The microseconds from the epoch of a day, `2026-03-01`.
fn micros(day: &str) -> i64 {
    metalake::partition::days(day).expect("a date") * 86_400_000_000
}

#[tokio::test]
async fn partition_evolution() -> Result<(), Box<dyn std::error::Error>> {
    let catalog = Catalog::init(
        CatalogConfig::new(url(), fresh_schema()).warehouse("memory:///wh"),
        None,
    )
    .await?;
    let storage = Storage::in_memory();
    let main = catalog.branch("main").await?;
    let shape = Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]);
    let (tx, _) = main.transaction().create_namespace(&["db"]).create_table(NewTable {
        namespace: &["db"],
        name: "t",
        schema: &shape,
        location: None,
        cluster_key: vec![],
        partitioning: vec![("ts", "month")],
        properties: vec![],
    })?;
    tx.commit().await?;
    let write = |t: metalake::Table, days: [&'static str; 2]| {
        let (catalog, storage) = (catalog.clone(), storage.clone());
        async move {
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(TimestampMicrosecondArray::from(days.map(micros).to_vec()).with_timezone("+00:00")),
            ];
            let mut writer = TableWriter::new(&catalog, &t, storage, WriteOptions::default())?;
            writer
                .write(&RecordBatch::try_new(t.schema().clone(), columns)?)
                .await?;
            main_of(&catalog)
                .await?
                .transaction()
                .append(writer.finish().await?)
                .commit()
                .await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        }
    };
    write(main.table(&["db"], "t").await?, ["2026-01-15", "2026-02-15"]).await?;

    // month(ts) to day(ts): a new spec, its new field under an id drawn from the table's counter.
    let t = main.table(&["db"], "t").await?;
    let replace = TableChange::ReplacePartitionField {
        field: PartitionTerm::new("ts", "month"),
        with: PartitionTerm::new("ts", "day"),
    };
    main.transaction().alter(&t, &[replace]).await?.commit().await?;
    let t = main.table(&["db"], "t").await?;
    let ts = t.fields()[1].field_id;
    assert_eq!(t.spec_id(), Some(1));
    assert_eq!(
        t.specs()[&1],
        json!([{"source_ids": [ts], "field_id": 1001, "name": "ts_day", "transform": "day"}])
    );
    assert_eq!(t.specs()[&0][0]["field_id"], 1000, "spec 0 stays as it was");
    write(t.clone(), ["2026-03-01", "2026-03-02"]).await?;

    // The old files keep spec 0 and the new carry spec 1; a filter prunes either.
    let t = main.table(&["db"], "t").await?;
    assert_eq!(
        planned(&Scan::new(&catalog, &t), &storage).await?,
        (4, vec![0, 0, 1, 1])
    );
    let one_day = |day: &str| {
        (
            Some(Scalar::Long(micros(day))),
            Some(Scalar::Long(micros(day) + 3_600_000_000)),
        )
    };
    let (lo, hi) = one_day("2026-03-02");
    assert_eq!(
        planned(&Scan::new(&catalog, &t).filter("ts", lo, hi)?, &storage).await?,
        (1, vec![1])
    );
    let (lo, hi) = one_day("2026-02-15");
    assert_eq!(
        planned(&Scan::new(&catalog, &t).filter("ts", lo, hi)?, &storage).await?,
        (1, vec![0])
    );

    // Back to month(ts): its term keeps the id it had in spec 0, as Iceberg recycles one.
    let back = TableChange::SetPartitioning(vec![PartitionTerm::new("ts", "month").named("m")]);
    main.transaction()
        .alter(&t, std::slice::from_ref(&back))
        .await?
        .commit()
        .await?;
    // A spec built on a read the table has changed since conflicts, rather than replace the spec committed meanwhile.
    let stale = TableChange::AddPartitionField(PartitionTerm::new("k", "bucket[4]"));
    let conflict = main.transaction().alter(&t, &[stale]).await?.commit().await;
    assert!(
        matches!(&conflict, Err(e) if e.condition().kind() == metalake_errors::Kind::Conflict),
        "{conflict:?}"
    );
    let t = main.table(&["db"], "t").await?;
    assert_eq!(
        t.specs()[&2],
        json!([{"source_ids": [ts], "field_id": 1000, "name": "m", "transform": "month"}])
    );
    assert!(
        main.transaction().alter(&t, &[back]).await?.is_empty(),
        "the spec it has changes nothing"
    );

    // Refused, and nothing changes.
    let refusals = [
        (
            TableChange::AddPartitionField(PartitionTerm::new("ts", "day")),
            "DUPLICATE_TIME_TRANSFORM",
        ),
        (
            TableChange::AddPartitionField(PartitionTerm::new("ts", "month")),
            "DUPLICATE_PARTITION_FIELD",
        ),
        (
            TableChange::AddPartitionField(PartitionTerm::new("k", "hour")),
            "INVALID_PARTITION_FIELD.TRANSFORM_TYPE_MISMATCH",
        ),
        (
            TableChange::AddPartitionField(PartitionTerm::new("k", "bucket[0]")),
            "INVALID_PARTITION_TRANSFORM",
        ),
        (
            TableChange::AddPartitionField(PartitionTerm::new("k", "bucket[4]").named("ts")),
            "PARTITION_FIELD_ALREADY_EXISTS.COLUMN_NAME",
        ),
        (
            TableChange::AddPartitionField(PartitionTerm::new("k", "bucket[4]").named("m")),
            "PARTITION_FIELD_ALREADY_EXISTS.PARTITION_FIELD",
        ),
        (
            TableChange::DropPartitionField(PartitionTerm::new("ts", "day")),
            "PARTITION_FIELD_NOT_FOUND",
        ),
        (
            TableChange::DropPartitionField(PartitionTerm::new("nope", "identity")),
            "PARTITION_FIELD_NOT_FOUND",
        ),
        (
            TableChange::AddPartitionField(PartitionTerm::new("ts", "identity").named("at")),
            "UNSUPPORTED_PARTITION_SOURCE_TYPE",
        ),
        (
            TableChange::DropColumn("ts".into()),
            "CANNOT_DROP_PARTITION_SOURCE_COLUMN",
        ),
    ];
    for (change, condition) in refusals {
        let refused = main.transaction().alter(&t, std::slice::from_ref(&change)).await;
        assert_eq!(refused_as(refused).as_deref(), Some(condition), "{change:?}");
    }

    // A field dropped by its name, as a bare column names it: the table unpartitioned, spec 3.
    let drop = TableChange::DropPartitionField(PartitionTerm::new("m", "identity"));
    main.transaction().alter(&t, &[drop]).await?.commit().await?;
    let t = main.table(&["db"], "t").await?;
    assert_eq!((t.spec_id(), &t.specs()[&3]), (Some(3), &json!([])));
    assert_eq!(planned(&Scan::new(&catalog, &t), &storage).await?.0, 4);
    Ok(())
}

async fn main_of(catalog: &Catalog) -> metalake::Result<metalake::Ref> {
    catalog.branch("main").await
}
