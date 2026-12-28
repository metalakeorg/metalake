use std::sync::Arc;

use datafusion::common::stats::Precision;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::sink::DataSinkExec;
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::Result;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::repartition::RepartitionExec;
use futures_util::TryStreamExt;
use metalake::{Scan, ScanTask};

use crate::catalog::external;
use crate::merge::Merge;
use crate::sink::{Delete, Selection, Update};
use crate::source;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Measure {
    pub bytes: u64,
    pub rows: Option<u64>,
    pub scans: usize,
    pub shuffle: bool,
}

pub async fn measure(plan: &Arc<dyn ExecutionPlan>) -> Result<Measure> {
    let mut measure = Measure {
        rows: Some(0),
        ..Measure::default()
    };
    let mut held = Vec::new();
    visit(plan, &mut measure, &mut held);
    for read in held {
        let (bytes, rows) = match read {
            Held::Selection(selection) => selection.measure().await?,
            Held::Scan(scan) => {
                let tasks: Vec<_> = scan
                    .plan()
                    .await
                    .map_err(metalake_errors_transport::codec::datafusion::tunnel)?
                    .try_collect()
                    .await
                    .map_err(external)?;
                sizes(&tasks)
            }
        };
        measure.scans += 1;
        measure.bytes += bytes;
        measure.rows = measure.rows.map(|sum| sum + rows);
    }
    Ok(measure)
}

pub(crate) fn sizes(tasks: &[ScanTask]) -> (u64, u64) {
    let bytes = tasks.iter().map(|t| u64::try_from(t.file_size).unwrap_or(0)).sum();
    let rows = tasks
        .iter()
        .map(|t| {
            let deleted = t.vector.as_ref().map_or(0, |v| v.cardinality);
            u64::try_from(t.record_count - deleted).unwrap_or(0)
        })
        .sum();
    (bytes, rows)
}

enum Held<'a> {
    Selection(&'a Selection),
    Scan(Scan),
}

fn visit<'a>(plan: &'a Arc<dyn ExecutionPlan>, measure: &mut Measure, held: &mut Vec<Held<'a>>) {
    if let Some(config) = plan
        .downcast_ref::<DataSourceExec>()
        .and_then(|exec| exec.data_source().downcast_ref::<FileScanConfig>())
        && source::of(config).is_some()
    {
        read(config, measure);
    }
    if let Some(repartition) = plan.downcast_ref::<RepartitionExec>()
        && matches!(repartition.partitioning(), Partitioning::Hash(..))
    {
        measure.shuffle = true;
    }
    if let Some(sink) = plan.downcast_ref::<DataSinkExec>().map(DataSinkExec::sink) {
        if let Some(delete) = sink.downcast_ref::<Delete>() {
            held.push(Held::Selection(&delete.rows));
        }
        if let Some(update) = sink.downcast_ref::<Update>() {
            held.push(Held::Selection(&update.rows));
        }
        if let Some(merge) = sink.downcast_ref::<Merge>() {
            held.push(Held::Scan(Scan::new(&merge.table.catalog, &merge.table.table)));
            measure.shuffle = true;
            visit(&merge.source, measure, held);
        }
    }
    for child in plan.children() {
        visit(child, measure, held);
    }
}

fn read(config: &FileScanConfig, measure: &mut Measure) {
    measure.scans += 1;
    for group in &config.file_groups {
        for file in group.iter() {
            measure.bytes += match &file.range {
                Some(range) => u64::try_from(range.end - range.start).unwrap_or(0),
                None => file.object_meta.size,
            };
        }
        let rows = group.file_statistics(None).map(|s| s.num_rows);
        measure.rows = match (measure.rows, rows) {
            (Some(sum), Some(Precision::Exact(n) | Precision::Inexact(n))) => Some(sum + n as u64),
            _ => None,
        };
    }
}

#[cfg(test)]
mod tests {
    use metalake::TaskVector;

    use super::*;

    fn task(size: i64, rows: i64, deleted: Option<i64>) -> ScanTask {
        let mut task: ScanTask = serde_json::from_value(serde_json::json!({
            "file_id": 1, "path": "f", "content": null, "file_size": size, "footer_size": 0, "footer": null,
            "record_count": rows, "spec_id": 0, "partition": {}, "vector": null
        }))
        .expect("a task");
        task.vector = deleted.map(|cardinality| TaskVector {
            begin_seq: 0,
            path: None,
            offset: None,
            size: 0,
            cardinality,
            inline: None,
        });
        task
    }

    #[test]
    fn sizes_count_live_rows() {
        assert_eq!(sizes(&[task(100, 50, Some(20)), task(10, 5, None)]), (110, 35));
    }
}
