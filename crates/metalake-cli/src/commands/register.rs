//! `metalake register`: the Parquet files under a prefix of the lake's store as a table's, in place. Its report is
//! printed whatever happened; refused files make it fail, having committed nothing.

use metalake_client::{Error, Lake, RegisterRequest, RegisterSchemaRequest};
use metalake_errors::{CannotRegisterRejectedFiles, SchemaTablesNotRegistered};

use crate::args::{Register, RegisterSchema};
use crate::out::Out;

pub async fn run(args: &Register, lake: &Lake, out: &Out) -> Result<(), Error> {
    let partition = args
        .partition
        .iter()
        .map(|text| RegisterRequest::partition_column(text))
        .collect::<Result<Vec<_>, _>>()?;
    let report = lake
        .register(&RegisterRequest {
            source: args.source.clone(),
            table: args.table.clone(),
            partition,
            adopt: args.adopt,
            location: args.location.clone(),
            check: args.check,
            on: args.on.clone(),
        })
        .await?;
    out.value(&report)?;
    match report.refused.len() {
        0 => Ok(()),
        n => Err(Error::condition(
            CannotRegisterRejectedFiles::new(report.refused[0].path.as_str(), i64::try_from(n).unwrap_or(i64::MAX))
                .problems(report.refused.iter().map(|r| format!("{}: {}", r.path, r.why))),
        )),
    }
}

/// `metalake register-schema`: each prefix under one a table of a schema. Its report is printed whatever happened; a
/// table refused or failing makes it fail, the others registered.
pub async fn schema(args: &RegisterSchema, lake: &Lake, out: &Out) -> Result<(), Error> {
    let report = lake
        .register_schema(&RegisterSchemaRequest {
            source: args.source.clone(),
            schema: args.schema.clone(),
            adopt: args.adopt,
            check: args.check,
            on: args.on.clone(),
        })
        .await?;
    out.value(&report)?;
    if report.clean() {
        return Ok(());
    }
    let unregistered = report
        .tables
        .iter()
        .filter(|t| t.error.is_some() || t.report.as_ref().is_some_and(|r| !r.refused.is_empty()))
        .count();
    Err(Error::condition(
        SchemaTablesNotRegistered::new(
            &report.schema,
            i64::try_from(unregistered).unwrap_or(i64::MAX),
            report
                .tables
                .iter()
                .filter(|t| t.error.is_some() || t.report.as_ref().is_some_and(|r| !r.refused.is_empty()))
                .map(|t| t.name.clone()),
        )
        .total(i64::try_from(report.tables.len()).unwrap_or(i64::MAX)),
    ))
}
