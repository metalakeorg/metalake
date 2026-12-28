use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use futures_util::stream::{self, BoxStream, StreamExt, TryStreamExt};
use metalake::partition::Scalar;
use metalake::{Catalog, CatalogConfig, Error, NewTable, Scan, ScanTask, Storage, Table, TableWriter, WriteOptions};
use parquet::file::metadata::ParquetMetaDataReader;

mod common;

use common::{Counting, fresh_schema, refused_as, url};

fn batch(keys: Range<i64>) -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("d", DataType::Float64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new(
            "at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ]);
    let keys: Vec<i64> = keys.collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(keys.clone())),
        Arc::new(Float64Array::from_iter(keys.iter().map(|k| match k {
            k if k % 7 == 0 => None,
            k if k % 10 == 0 => Some(f64::NAN),
            k => Some(*k as f64 / 3.0),
        }))),
        Arc::new(StringArray::from_iter_values(
            keys.iter()
                .map(|k| format!("{:x}-{}", k.wrapping_mul(2_654_435_761), k * 7)),
        )),
        Arc::new(
            TimestampMicrosecondArray::from_iter_values(keys.iter().map(|k| 1_700_000_000_000_000 + k))
                .with_timezone("UTC"),
        ),
    ];
    RecordBatch::try_new(Arc::new(schema), columns).unwrap()
}

async fn setup() -> Result<(Catalog, Arc<Counting>, Storage), Box<dyn std::error::Error>> {
    let catalog = Catalog::init(
        CatalogConfig::new(url(), fresh_schema()).warehouse("memory:///wh"),
        None,
    )
    .await?;
    let main = catalog.branch("main").await?;
    let columns = Schema::new(
        batch(0..1)
            .schema()
            .fields()
            .iter()
            .map(|f| match f.data_type() {
                DataType::Timestamp(u, Some(_)) => {
                    Field::new(f.name(), DataType::Timestamp(*u, Some("+00:00".into())), true)
                }
                _ => f.as_ref().clone(),
            })
            .collect::<Vec<_>>(),
    );
    let (tx, _) = main.transaction().create_namespace(&["db"]).create_table(NewTable {
        namespace: &["db"],
        name: "events",
        schema: &columns,
        location: None,
        cluster_key: vec!["k"],
        partitioning: vec![],
        properties: vec![],
    })?;
    tx.commit().await?;
    let store = Arc::new(Counting::default());
    let storage = Storage::from_store("memory:///", store.clone())?;
    Ok((catalog, store, storage))
}

async fn table(catalog: &Catalog) -> Result<Table, Error> {
    catalog.branch("main").await?.table(&["db"], "events").await
}

async fn write(
    catalog: &Catalog,
    storage: &Storage,
    batches: Vec<RecordBatch>,
    options: WriteOptions,
) -> Result<(), Error> {
    let t = table(catalog).await?;
    let mut writer = TableWriter::new(catalog, &t, storage.clone(), options)?;
    for b in &batches {
        writer.write(b).await?;
    }
    let files = writer.finish().await?;
    catalog
        .branch("main")
        .await?
        .transaction()
        .append(files)
        .commit()
        .await?;
    Ok(())
}

async fn tasks(scan: &Scan) -> Result<Vec<ScanTask>, Error> {
    scan.plan().await?.try_collect().await
}

fn replay(tasks: &[ScanTask]) -> BoxStream<'static, metalake::Result<ScanTask>> {
    let tasks: Vec<_> = tasks.iter().cloned().map(Ok).collect();
    stream::iter(tasks).boxed()
}

fn keys(batches: &[RecordBatch], column: usize) -> Vec<i64> {
    let mut keys: Vec<i64> = batches
        .iter()
        .flat_map(|b| b.column(column).as_primitive::<Int64Type>().values().to_vec())
        .collect();
    keys.sort_unstable();
    keys
}

fn row_groups(task: &ScanTask) -> usize {
    ParquetMetaDataReader::decode_metadata(task.footer.as_ref().expect("a footer"))
        .unwrap()
        .num_row_groups()
}

#[tokio::test]
async fn scan_round_trip_without_footer() -> Result<(), Box<dyn std::error::Error>> {
    let (catalog, store, storage) = setup().await?;
    write(&catalog, &storage, vec![batch(0..10)], WriteOptions::default()).await?;
    let rolled = WriteOptions {
        row_group_rows: 20_000,
        target_file_size: Some(256 * 1024),
        ..Default::default()
    };
    let chunks = (10..200_010).step_by(20_000).map(|s| batch(s..s + 20_000)).collect();
    write(&catalog, &storage, chunks, rolled).await?;
    let t = table(&catalog).await?;
    let scan = Scan::new(&catalog, &t);

    let planned = tasks(&scan).await?;
    let (inline, uploaded): (Vec<_>, Vec<_>) = planned.iter().partition(|t| t.content.is_some());
    assert_eq!(inline.len(), 1);
    assert!(inline[0].path.is_none() && inline[0].footer.is_none());
    assert!(uploaded.len() > 1, "{} files", uploaded.len());
    for task in &uploaded {
        let footer = task.footer.as_ref().expect("the commit carried the footer");
        assert_eq!(footer.len(), task.footer_size as usize);
    }
    let json = serde_json::to_string(&planned[0])?;
    assert_eq!(serde_json::from_str::<ScanTask>(&json)?, planned[0]);

    store.take();
    let started = Instant::now();
    let mut stream = scan.read(replay(&planned), &storage);
    let first = stream.try_next().await?.expect("a first batch");
    let first_batch = started.elapsed();
    let mut batches = vec![first];
    batches.extend(stream.try_collect::<Vec<_>>().await?);
    let groups: usize = uploaded.iter().map(|t| row_groups(t)).sum();
    assert_eq!(store.take(), groups, "one GET per row group, none for a footer");
    eprintln!(
        "first batch in {first_batch:?}, {} files, {groups} row groups",
        planned.len()
    );
    assert_eq!(batches[0].schema(), *scan.schema());
    assert_eq!(keys(&batches, 0), (0..200_010).collect::<Vec<_>>());
    let all = arrow_select::concat::concat_batches(scan.schema(), &batches)?;
    let expected = batch(0..200_010);
    let by_key: Vec<usize> = all
        .column(0)
        .as_primitive::<Int64Type>()
        .values()
        .iter()
        .map(|k| *k as usize)
        .collect();
    let d = all.column(1).as_primitive::<Float64Type>();
    let want_d = expected.column(1).as_primitive::<Float64Type>();
    let s = all.column(2).as_string::<i32>();
    let want_s = expected.column(2).as_string::<i32>();
    let at = all.column(3).as_primitive::<TimestampMicrosecondType>();
    let want_at = expected.column(3).as_primitive::<TimestampMicrosecondType>();
    for (row, k) in by_key.iter().enumerate() {
        assert_eq!(d.is_null(row), want_d.is_null(*k), "d of {k}");
        if d.is_valid(row) {
            assert_eq!(d.value(row).to_bits(), want_d.value(*k).to_bits(), "d of {k}");
        }
        assert_eq!(s.value(row), want_s.value(*k), "s of {k}");
        assert_eq!(at.value(row), want_at.value(*k), "at of {k}");
    }

    let sized: Vec<ScanTask> = planned
        .iter()
        .cloned()
        .map(|t| ScanTask { footer: None, ..t })
        .collect();
    let rows: usize = scan
        .read(replay(&sized), &storage)
        .try_fold(0, |n, b| async move { Ok(n + b.num_rows()) })
        .await?;
    assert_eq!(rows, 200_010);
    assert_eq!(store.take(), groups + uploaded.len());

    let projected = Scan::new(&catalog, &t).columns(["s", "k"])?;
    let names: Vec<&str> = projected.schema().fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["s", "k"]);
    let batches: Vec<RecordBatch> = projected.read(replay(&planned), &storage).try_collect().await?;
    assert_eq!(keys(&batches, 1), (0..200_010).collect::<Vec<_>>());
    for b in &batches {
        let (s, k) = (b.column(0).as_string::<i32>(), b.column(1).as_primitive::<Int64Type>());
        for row in 0..b.num_rows() {
            assert_eq!(s.value(row), want_s.value(k.value(row) as usize));
        }
    }
    assert_eq!(
        refused_as(Scan::new(&catalog, &t).columns(["nope"])).as_deref(),
        Some("COLUMN_NOT_FOUND")
    );

    let none = Scan::new(&catalog, &t).columns(Vec::<&str>::new())?;
    let counted: usize = none
        .read(replay(&planned), &storage)
        .try_fold(0, |n, b| async move { Ok(n + b.num_rows()) })
        .await?;
    assert_eq!(counted, 200_010);
    Ok(())
}

#[tokio::test]
async fn scan_range_pruning() -> Result<(), Box<dyn std::error::Error>> {
    let (catalog, store, storage) = setup().await?;
    let groups = WriteOptions {
        row_group_rows: 5_000,
        ..Default::default()
    };
    write(&catalog, &storage, vec![batch(0..200_000)], groups.clone()).await?;
    write(&catalog, &storage, vec![batch(1_000_000..1_010_000)], groups).await?;
    let t = table(&catalog).await?;
    let on = &storage;
    let read = |scan: Scan| async move {
        let planned = tasks(&scan).await?;
        let batches: Vec<RecordBatch> = scan.read(replay(&planned), on).try_collect().await?;
        Ok::<_, Error>((planned, batches))
    };

    store.take();
    let (planned, batches) =
        read(Scan::new(&catalog, &t).filter("k", Some(Scalar::Long(12_000)), Some(Scalar::Long(13_000)))?).await?;
    assert_eq!(planned.len(), 1);
    assert_eq!(row_groups(&planned[0]), 40);
    assert_eq!(keys(&batches, 0), (10_000..15_000).collect::<Vec<_>>());
    assert_eq!(store.take(), 1);

    let (planned, batches) = read(Scan::new(&catalog, &t).filter("k", Some(Scalar::Long(197_000)), None)?).await?;
    assert_eq!(planned.len(), 2);
    let want: Vec<i64> = (195_000..200_000).chain(1_000_000..1_010_000).collect();
    assert_eq!(keys(&batches, 0), want);
    assert_eq!(store.take(), 3);

    let (planned, batches) =
        read(Scan::new(&catalog, &t).filter("k", Some(Scalar::Long(300_000)), Some(Scalar::Long(400_000)))?).await?;
    assert!(planned.is_empty() && batches.is_empty());

    assert_eq!(
        refused_as(Scan::new(&catalog, &t).filter("k", Some(Scalar::String("a")), None)).as_deref(),
        Some("FILTER_VALUE_TYPE_MISMATCH")
    );
    assert_eq!(
        refused_as(Scan::new(&catalog, &t).filter("nope", None, None)).as_deref(),
        Some("COLUMN_NOT_FOUND")
    );

    let mut nulls = batch(3_000_000..3_010_000);
    let empty = arrow_array::new_null_array(&DataType::Float64, nulls.num_rows());
    let mut columns = nulls.columns().to_vec();
    columns[1] = empty;
    nulls = RecordBatch::try_new(nulls.schema(), columns)?;
    write(
        &catalog,
        &storage,
        vec![nulls],
        WriteOptions {
            row_group_rows: 5_000,
            ..Default::default()
        },
    )
    .await?;
    let t = table(&catalog).await?;
    let (planned, batches) =
        read(Scan::new(&catalog, &t).filter("d", Some(Scalar::Double(0.0)), Some(Scalar::Double(1.0)))?).await?;
    assert_eq!(planned.len(), 2);
    let want: Vec<i64> = (0..5_000).chain(3_000_000..3_010_000).collect();
    assert_eq!(keys(&batches, 0), want);

    Ok(())
}

#[tokio::test]
async fn scan_ranges_on_two_columns() -> Result<(), Box<dyn std::error::Error>> {
    const AT: i64 = 1_700_000_000_000_000;
    let (catalog, _, storage) = setup().await?;
    let groups = WriteOptions {
        row_group_rows: 5_000,
        ..Default::default()
    };
    for (file, at) in [
        (0..20_000, 0),
        (20_000..40_000, 0),
        (50_000..51_000, 17_000),
        (20_000..21_000, 1_000),
    ] {
        let rows = file.end - file.start;
        let b = batch(file);
        let mut columns = b.columns().to_vec();
        let ats = (0..rows).map(|i| AT + at + i);
        columns[3] = Arc::new(TimestampMicrosecondArray::from_iter_values(ats).with_timezone("UTC"));
        let b = RecordBatch::try_new(b.schema(), columns)?;
        write(&catalog, &storage, vec![b], groups.clone()).await?;
    }
    let t = table(&catalog).await?;
    let on_k = |scan: Scan| scan.filter("k", Some(Scalar::Long(15_000)), Some(Scalar::Long(25_000)));
    let on_at = |scan: Scan| scan.filter("at", Some(Scalar::Long(AT + 17_000)), None);
    assert_eq!(tasks(&on_k(Scan::new(&catalog, &t))?).await?.len(), 3);
    assert_eq!(tasks(&on_at(Scan::new(&catalog, &t))?).await?.len(), 3);
    for scan in [
        on_at(on_k(Scan::new(&catalog, &t))?)?,
        on_k(on_at(Scan::new(&catalog, &t))?)?,
    ] {
        let planned = tasks(&scan).await?;
        assert_eq!(planned.len(), 2);
        let batches: Vec<RecordBatch> = scan.read(replay(&planned), &storage).try_collect().await?;
        assert_eq!(keys(&batches, 0), (15_000..20_000).collect::<Vec<_>>());
    }
    Ok(())
}
