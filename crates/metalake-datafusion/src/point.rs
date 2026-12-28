use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use uuid::Uuid;

use datafusion::arrow::compute::kernels::cast_utils::string_to_timestamp_nanos;
use datafusion::catalog::default_table_source::{provider_as_source, source_as_provider};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::error::Result;
use datafusion::logical_expr::LogicalPlan;
use datafusion::optimizer::AnalyzerRule;
use metalake::{Error, LatestPoints, Ref};
use metalake_errors::{Cause, MalformedPoint};
use tokio::sync::OnceCell;

use crate::table::MetaTable;

#[derive(Debug)]
pub(crate) struct StatementPoint {
    #[cfg_attr(not(feature = "proto"), allow(dead_code))]
    pub id: Uuid,
    pub refs: Vec<i32>,
    pub points: OnceCell<LatestPoints>,
}

pub fn at(on: Ref, point: &str) -> metalake::Result<Ref> {
    if let Ok(seq) = point.parse() {
        return Ok(on.at(seq));
    }
    let nanos = string_to_timestamp_nanos(point)
        .map_err(|e| Error::new(MalformedPoint::new(point).cause(Cause::of(e)).ref_point()))?;
    Ok(on.as_of(UNIX_EPOCH + Duration::from_nanos(nanos.max(0) as u64)))
}

#[derive(Debug)]
pub(crate) struct OnePoint;

fn latest(node: &LogicalPlan) -> Option<MetaTable> {
    let LogicalPlan::TableScan(scan) = node else {
        return None;
    };
    let provider = source_as_provider(&scan.source).ok()?;
    let table = provider.downcast_ref::<MetaTable>()?;
    table.on.is_latest().then(|| table.clone())
}

impl AnalyzerRule for OnePoint {
    fn name(&self) -> &str {
        "metalake_one_point"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        let mut refs = Vec::new();
        plan.apply_with_subqueries(|node| {
            refs.extend(latest(node).map(|table| table.on.id()));
            Ok(TreeNodeRecursion::Continue)
        })?;
        if refs.len() < 2 {
            return Ok(plan);
        }
        refs.sort_unstable();
        refs.dedup();
        let point = Arc::new(StatementPoint {
            id: Uuid::new_v4(),
            refs,
            points: OnceCell::new(),
        });
        plan.transform_up_with_subqueries(|node| {
            let Some(table) = latest(&node) else {
                return Ok(Transformed::no(node));
            };
            let LogicalPlan::TableScan(mut scan) = node else {
                unreachable!("a table comes from a scan");
            };
            scan.source = provider_as_source(Arc::new(MetaTable {
                statement: Some(point.clone()),
                ..table
            }));
            Ok(Transformed::yes(LogicalPlan::TableScan(scan)))
        })
        .data()
    }
}
