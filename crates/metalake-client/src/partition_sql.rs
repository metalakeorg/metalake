//! A table's partitioning evolved in SQL, as Iceberg's SQL extensions for Spark write it: read by the client before
//! DataFusion, whose parser takes none of these, so no statement of its own is shadowed. `ALTER TABLE t ADD PARTITION
//! (…)` and `DROP PARTITION (…)`, Hive's, which DataFusion parses, stay DataFusion's.
//!
//! ```sql
//! ALTER TABLE db.events ADD PARTITION FIELD day(ts);
//! ALTER TABLE db.events ADD PARTITION FIELD bucket(16, id) AS shard;
//! ALTER TABLE db.events DROP PARTITION FIELD shard;                        -- by its name, or by its term
//! ALTER TABLE db.events REPLACE PARTITION FIELD month(ts) WITH day(ts) AS ts_day;
//! ```
//!
//! A term is a column (`identity`), `bucket(N, col)`, `truncate(W, col)`, `years(col)`, `months(col)`, `days(col)` or
//! `hours(col)`, each also in the singular, and `date(col)` and `date_hour(col)` for `days` and `hours`, as Iceberg reads
//! them. The files already written keep their spec; the next ones take the new one.

use datafusion::sql::sqlparser::tokenizer::Token;
use metalake::{PartitionTerm, TableChange};

use crate::words::Words;
use crate::{Error, Result};

const GRAMMAR: &str = "ALTER TABLE name ADD PARTITION FIELD term [AS name], DROP PARTITION FIELD term, or \
                       REPLACE PARTITION FIELD term WITH term [AS name]";

/// A change of a table's partitioning, as a statement says it.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionVerb {
    /// The table's name, part by part, each folded as SQL folds a name.
    pub table: Vec<String>,
    pub change: TableChange,
}

/// The partitioning change a text says, if it says one: none for every other statement, `ALTER TABLE` among them. One
/// that starts as one and goes on wrongly is refused, saying how it is written.
pub fn partition_verb_of(text: &str) -> Result<Option<PartitionVerb>> {
    let Some(mut words) = Words::of(text) else {
        return Ok(None);
    };
    if !(words.take("ALTER") && words.take("TABLE")) {
        return Ok(None);
    }
    let Ok(table) = parts(&mut words) else {
        return Ok(None);
    };
    let Some(action) = words
        .keyword()
        .filter(|a| matches!(a.as_str(), "ADD" | "DROP" | "REPLACE"))
    else {
        return Ok(None);
    };
    if !(words.take("PARTITION") && words.take("FIELD")) {
        return Ok(None);
    }
    let change = match action.as_str() {
        "ADD" => TableChange::AddPartitionField(named(&mut words)?),
        "DROP" => TableChange::DropPartitionField(term(&mut words)?),
        _ => {
            let field = term(&mut words)?;
            if !words.take("WITH") {
                return Err(Error::usage(GRAMMAR));
            }
            TableChange::ReplacePartitionField {
                field,
                with: named(&mut words)?,
            }
        }
    };
    words.end().map_err(|e| Error::usage(format!("{e}: {GRAMMAR}")))?;
    Ok(Some(PartitionVerb { table, change }))
}

/// A name of parts joined by `.`, each folded or kept as [`Words::name`] does.
fn parts(words: &mut Words) -> Result<Vec<String>> {
    let mut parts = vec![words.name("the table")?];
    while words.peek() == Some(Token::Period) {
        words.next();
        parts.push(words.name("the table")?);
    }
    Ok(parts)
}

/// A term, and the name `AS` gives its field.
fn named(words: &mut Words) -> Result<PartitionTerm> {
    let term = term(words)?;
    match words.take("AS") {
        true => Ok(term.named(words.name("the partition field")?)),
        false => Ok(term),
    }
}

/// A column, or a transform of one: `bucket(16, id)`, `days(ts)`.
fn term(words: &mut Words) -> Result<PartitionTerm> {
    let first = words.name("the partition field's column")?;
    if words.peek() == Some(Token::Period) {
        return Err(Error::usage(format!(
            "{first}.…: a partition field's source is a column of the table"
        )));
    }
    if words.peek() != Some(Token::LParen) {
        return Ok(PartitionTerm::new(first, "identity"));
    }
    words.next();
    let (mut column, mut width) = (None, None);
    loop {
        match words.peek() {
            Some(Token::Number(..)) if width.is_none() => width = Some(words.number(&first)?),
            Some(Token::Word(_)) if column.is_none() => column = Some(words.name(&first)?),
            _ => return Err(Error::usage(format!("{first}(…) takes a column{}", arity(&first)))),
        }
        match words.next() {
            Some(Token::Comma) => continue,
            Some(Token::RParen) => break,
            _ => return Err(Error::usage(format!("{first}(…) takes a column{}", arity(&first)))),
        }
    }
    let transform = match (first.as_str(), width) {
        ("bucket", Some(n)) => format!("bucket[{n}]"),
        ("truncate", Some(w)) => format!("truncate[{w}]"),
        ("year" | "years", None) => "year".into(),
        ("month" | "months", None) => "month".into(),
        ("day" | "days" | "date", None) => "day".into(),
        ("hour" | "hours" | "date_hour", None) => "hour".into(),
        (
            "bucket" | "truncate" | "year" | "years" | "month" | "months" | "day" | "days" | "date" | "hour" | "hours"
            | "date_hour",
            _,
        ) => return Err(Error::usage(format!("{first}(…) takes a column{}", arity(&first)))),
        (other, _) => {
            return Err(Error::usage(format!(
                "{other} is not a partition transform: bucket, truncate, years, months, days or hours"
            )));
        }
    };
    let column = column.ok_or_else(|| Error::usage(format!("{first}(…) takes a column{}", arity(&first))))?;
    Ok(PartitionTerm::new(column, transform))
}

/// What a transform takes besides its column.
fn arity(transform: &str) -> &'static str {
    match transform {
        "bucket" => " and a number of buckets, bucket(16, id)",
        "truncate" => " and a width, truncate(4, name)",
        _ => " alone",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn verb(text: &str) -> PartitionVerb {
        partition_verb_of(text).unwrap().unwrap()
    }

    #[test]
    fn partition_field_statements() {
        let added = verb("alter table db.Events add partition field bucket(16, id) as shard;");
        assert_eq!(added.table, ["db", "events"]);
        assert_eq!(
            added.change,
            TableChange::AddPartitionField(PartitionTerm::new("id", "bucket[16]").named("shard"))
        );
        assert_eq!(
            verb("ALTER TABLE t ADD PARTITION FIELD truncate(name, 4)").change,
            TableChange::AddPartitionField(PartitionTerm::new("name", "truncate[4]"))
        );
        assert_eq!(
            verb("ALTER TABLE t DROP PARTITION FIELD ts_month").change,
            TableChange::DropPartitionField(PartitionTerm::new("ts_month", "identity"))
        );
        assert_eq!(
            verb("ALTER TABLE \"T\" REPLACE PARTITION FIELD months(ts) WITH date(ts) AS ts_day").change,
            TableChange::ReplacePartitionField {
                field: PartitionTerm::new("ts", "month"),
                with: PartitionTerm::new("ts", "day").named("ts_day"),
            }
        );
        assert_eq!(verb("ALTER TABLE \"T\" DROP PARTITION FIELD hours(ts)").table, ["T"]);
    }

    #[test]
    fn other_statements_are_not_partition_verbs() {
        for text in [
            "ALTER TABLE t ADD PARTITION (dt = '2026')",
            "ALTER TABLE t DROP PARTITION (dt = '2026')",
            "ALTER TABLE t ADD COLUMN c int",
            "ALTER TABLE t RENAME TO u",
            "ALTER BRANCH dev RETAIN 3 DAYS",
            "SELECT 1",
        ] {
            assert!(partition_verb_of(text).unwrap().is_none(), "{text}");
        }
    }

    #[test]
    fn malformed_partition_fields_refused() {
        for text in [
            "ALTER TABLE t ADD PARTITION FIELD bucket(id)",
            "ALTER TABLE t ADD PARTITION FIELD days(ts, 3)",
            "ALTER TABLE t ADD PARTITION FIELD weeks(ts)",
            "ALTER TABLE t ADD PARTITION FIELD s.inner",
            "ALTER TABLE t REPLACE PARTITION FIELD months(ts) day(ts)",
            "ALTER TABLE t ADD PARTITION FIELD days(ts) extra",
        ] {
            assert!(partition_verb_of(text).is_err(), "{text}");
        }
    }
}
