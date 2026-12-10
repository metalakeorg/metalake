//! What a pipeline's query reads and writes, by MetaLake's names. Arroyo reads the same query by the same rule when it
//! plans it (`names_of` in metalake-arroyo); this is the check a client makes first, so that a mistake is said at once,
//! and not later in a pipeline's log.

use datafusion::common::TableReference;
use datafusion::sql::parser::Statement as DFStatement;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::resolve::resolve_table_references;
use datafusion::sql::sqlparser::ast::{Statement, TableObject};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use metalake_errors::{CannotWritePipelineSource, Cause, MalformedPipelineStatement, UnsupportedPipelineStatement};

use crate::{Error, Result, TablePath};

/// Identifiers are normalized as Arroyo's planner normalizes them.
const NORMALIZE: bool = true;

/// The tables of the lake a pipeline reads, and those it writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Names {
    pub reads: Vec<TablePath>,
    pub writes: Vec<TablePath>,
}

/// What `query` reads and writes. A pipeline writes into at least one table, with `INSERT INTO t SELECT …`, names only
/// the lake's tables, and never reads one it writes, since it would feed itself.
pub fn names_of(query: &str, on: &str) -> Result<Names> {
    let statements = Parser::parse_sql(&GenericDialect {}, query)
        .map_err(|e| Error::new(MalformedPipelineStatement::new(query, Cause::of(e))))?;
    let mut reads: Vec<TablePath> = Vec::new();
    let mut writes: Vec<TablePath> = Vec::new();
    let add = |into: &mut Vec<TablePath>, path: TablePath| {
        if !into.contains(&path) {
            into.push(path);
        }
    };
    for statement in &statements {
        match statement {
            Statement::Insert(insert) => {
                let TableObject::TableName(name) = &insert.table else {
                    return Err(Error::new(
                        UnsupportedPipelineStatement::new(query).missing_target_table(),
                    ));
                };
                let reference = object_name_to_table_reference(name.clone(), NORMALIZE)
                    .map_err(metalake_errors_transport::codec::datafusion::report)?;
                add(&mut writes, path_of(&reference, on));
                if let Some(source) = &insert.source {
                    for read in relations(&Statement::Query(source.clone()), on)? {
                        add(&mut reads, read);
                    }
                }
            }
            Statement::CreateTable(_) => {
                return Err(Error::new(
                    UnsupportedPipelineStatement::new(statement.to_string()).table_declaration(),
                ));
            }
            other => {
                return Err(Error::new(
                    UnsupportedPipelineStatement::new(statement.to_string())
                        .cause(
                            other
                                .to_string()
                                .split_whitespace()
                                .take(2)
                                .collect::<Vec<_>>()
                                .join(" "),
                        )
                        .not_insert(),
                ));
            }
        }
    }
    if writes.is_empty() {
        return Err(Error::new(UnsupportedPipelineStatement::new(query).not_insert()));
    }
    if let Some(both) = reads.iter().find(|read| writes.contains(read)) {
        return Err(Error::new(CannotWritePipelineSource::new(both.to_string())));
    }
    Ok(Names { reads, writes })
}

/// The tables a statement reads, without the names of its CTEs.
fn relations(statement: &Statement, on: &str) -> Result<Vec<TablePath>> {
    let (relations, _ctes) = resolve_table_references(&DFStatement::Statement(Box::new(statement.clone())), NORMALIZE)
        .map_err(metalake_errors_transport::codec::datafusion::report)?;
    Ok(relations.iter().map(|r| path_of(r, on)).collect())
}

/// On the pipeline's ref `on`, which no name says (I7).
fn path_of(reference: &TableReference, on: &str) -> TablePath {
    TablePath::from_parts(on, reference.catalog(), reference.schema(), reference.table())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn paths(names: &[&str]) -> Vec<TablePath> {
        names.iter().map(|n| TablePath::parse(n).unwrap()).collect()
    }

    /// `default.shop.customers` is `shop.customers`: one table by two spellings (I7).
    #[test]
    fn i7_reads_and_writes() {
        let names = names_of(
            "INSERT INTO shop.totals SELECT o.customer, count(*) FROM shop.orders o              JOIN default.shop.customers c ON o.customer = c.name GROUP BY o.customer",
            "main",
        )
        .unwrap();
        assert_eq!(names.writes, paths(&["shop.totals"]));
        assert_eq!(names.reads, paths(&["shop.orders", "shop.customers"]));
    }

    /// Every table is on the pipeline's ref, which no name says.
    #[test]
    fn i7_on_the_pipelines_ref() {
        let names = names_of("INSERT INTO ventas.eu.totals SELECT * FROM s", "dev").unwrap();
        assert_eq!(names.writes, [TablePath::parse_on("ventas.eu.totals", "dev").unwrap()]);
        assert_eq!(names.reads, [TablePath::parse_on("s", "dev").unwrap()]);
    }

    #[test]
    fn ctes_are_not_tables() {
        let names = names_of(
            "INSERT INTO t WITH big AS (SELECT * FROM s WHERE x > 1) SELECT * FROM big",
            "main",
        )
        .unwrap();
        assert_eq!(names.reads, paths(&["s"]));
    }

    #[test]
    fn refusals() {
        for (query, condition, param) in [
            ("SELECT * FROM s", "UNSUPPORTED_PIPELINE_STATEMENT.NOT_INSERT", None),
            (
                "INSERT INTO s SELECT * FROM s",
                "CANNOT_WRITE_PIPELINE_SOURCE",
                Some(("table", "default.default.s")),
            ),
            (
                "INSERT INTO default.db.s SELECT * FROM db.s",
                "CANNOT_WRITE_PIPELINE_SOURCE",
                Some(("table", "default.db.s")),
            ),
            (
                "CREATE TABLE x (a int)",
                "UNSUPPORTED_PIPELINE_STATEMENT.TABLE_DECLARATION",
                None,
            ),
            (
                "INSERT INTO",
                "MALFORMED_PIPELINE_STATEMENT",
                Some(("value", "INSERT INTO")),
            ),
        ] {
            let refused = names_of(query, "main").unwrap_err();
            let r = &refused;
            assert_eq!(r.condition().name(), condition, "{query}");
            if let Some((param, value)) = param {
                assert_eq!(r.param(param).as_deref(), Some(value), "{query}");
            }
        }
    }
}
