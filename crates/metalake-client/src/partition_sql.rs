use datafusion::sql::sqlparser::ast::Ident;
use datafusion::sql::sqlparser::tokenizer::Token;
use metalake::{PartitionTerm, TableChange};
use metalake_errors::{Cause, InvalidPartitionFieldSyntax, InvalidPartitionTransform};

use crate::words::Words;
use crate::{Error, Result};

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionVerb {
    pub table: Vec<Ident>,
    action: Action,
}

#[derive(Debug, Clone, PartialEq)]
struct Term {
    column: Ident,
    transform: String,
    name: Option<Ident>,
}

#[derive(Debug, Clone, PartialEq)]
enum Action {
    Add(Term),
    Drop(Term),
    Replace(Term, Term),
}

impl PartitionVerb {
    pub fn change(&self, normalize: bool) -> TableChange {
        let term = |t: &Term| {
            let term = PartitionTerm::new(fold(&t.column, normalize), t.transform.clone());
            match &t.name {
                Some(name) => term.named(fold(name, normalize)),
                None => term,
            }
        };
        match &self.action {
            Action::Add(t) => TableChange::AddPartitionField(term(t)),
            Action::Drop(t) => TableChange::DropPartitionField(term(t)),
            Action::Replace(field, with) => TableChange::ReplacePartitionField {
                field: term(field),
                with: term(with),
            },
        }
    }
}

pub fn fold(ident: &Ident, normalize: bool) -> String {
    match (normalize, ident.quote_style) {
        (true, None) => ident.value.to_ascii_lowercase(),
        _ => ident.value.clone(),
    }
}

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
    let action = match action.as_str() {
        "ADD" => Action::Add(named(&mut words)?),
        "DROP" => Action::Drop(term(&mut words)?),
        _ => {
            let field = term(&mut words)?;
            if !words.take("WITH") {
                return Err(Error::new(
                    InvalidPartitionFieldSyntax::new().partition_field(text).found(text),
                ));
            }
            Action::Replace(field, named(&mut words)?)
        }
    };
    words.end().map_err(|e| {
        Error::new(
            InvalidPartitionFieldSyntax::new()
                .partition_field(text)
                .found(text)
                .cause(Cause::of(e)),
        )
    })?;
    Ok(Some(PartitionVerb { table, action }))
}

fn ident(words: &mut Words, part: &str) -> Result<Ident> {
    match words.next() {
        Some(Token::Word(w)) => Ok(Ident {
            value: w.value,
            quote_style: w.quote_style,
            span: datafusion::sql::sqlparser::tokenizer::Span::empty(),
        }),
        found => Err(Error::new(
            metalake_errors::InvalidPartitionFieldSyntax::new()
                .part(part)
                .found(found.map(|t| t.to_string()).unwrap_or_default())
                .expected_name(),
        )),
    }
}

fn parts(words: &mut Words) -> Result<Vec<Ident>> {
    let mut parts = vec![ident(words, "table")?];
    while words.peek() == Some(Token::Period) {
        words.next();
        parts.push(ident(words, "table")?);
    }
    Ok(parts)
}

fn named(words: &mut Words) -> Result<Term> {
    let mut term = term(words)?;
    if words.take("AS") {
        term.name = Some(ident(words, "partition_field")?);
    }
    Ok(term)
}

fn term(words: &mut Words) -> Result<Term> {
    let first = ident(words, "column")?;
    if words.peek() == Some(Token::Period) {
        return Err(Error::new(
            InvalidPartitionFieldSyntax::new()
                .partition_field(first.to_string())
                .found(first.to_string()),
        ));
    }
    if words.peek() != Some(Token::LParen) {
        return Ok(Term {
            column: first,
            transform: "identity".into(),
            name: None,
        });
    }
    words.next();
    let function = first.value.to_ascii_lowercase();
    let usage = || {
        Error::new(
            InvalidPartitionFieldSyntax::new()
                .partition_field(function.to_string())
                .function(function.to_string()),
        )
    };
    let (mut column, mut width) = (None, None);
    loop {
        match words.peek() {
            Some(Token::Number(..)) if width.is_none() => width = Some(words.number(&function)?),
            Some(Token::Word(_)) if column.is_none() => column = Some(ident(words, &function)?),
            _ => return Err(usage()),
        }
        match words.next() {
            Some(Token::Comma) => continue,
            Some(Token::RParen) => break,
            _ => return Err(usage()),
        }
    }
    let transform = match (function.as_str(), width) {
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
        ) => return Err(usage()),
        (other, _) => {
            return Err(Error::new(
                InvalidPartitionTransform::new(function.to_string()).value(other),
            ));
        }
    };
    Ok(Term {
        column: column.ok_or_else(usage)?,
        transform,
        name: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn verb(text: &str) -> PartitionVerb {
        partition_verb_of(text).unwrap().unwrap()
    }

    fn change(text: &str) -> TableChange {
        verb(text).change(true)
    }

    fn table(text: &str, normalize: bool) -> Vec<String> {
        verb(text).table.iter().map(|part| fold(part, normalize)).collect()
    }

    #[test]
    fn partition_field_statements() {
        let added = "alter table db.Events add partition field bucket(16, id) as shard;";
        assert_eq!(table(added, true), ["db", "events"]);
        assert_eq!(
            change(added),
            TableChange::AddPartitionField(PartitionTerm::new("id", "bucket[16]").named("shard"))
        );
        assert_eq!(
            change("ALTER TABLE t ADD PARTITION FIELD truncate(name, 4)"),
            TableChange::AddPartitionField(PartitionTerm::new("name", "truncate[4]"))
        );
        assert_eq!(
            change("ALTER TABLE t DROP PARTITION FIELD ts_month"),
            TableChange::DropPartitionField(PartitionTerm::new("ts_month", "identity"))
        );
        assert_eq!(
            change("ALTER TABLE \"T\" REPLACE PARTITION FIELD Months(ts) WITH date(ts) AS ts_day"),
            TableChange::ReplacePartitionField {
                field: PartitionTerm::new("ts", "month"),
                with: PartitionTerm::new("ts", "day").named("ts_day"),
            }
        );
        assert_eq!(table("ALTER TABLE \"T\" DROP PARTITION FIELD hours(ts)", true), ["T"]);
    }

    #[test]
    fn names_kept_without_normalization() {
        let text = "ALTER TABLE Db.Events ADD PARTITION FIELD days(Ts) AS Day";
        assert_eq!(table(text, false), ["Db", "Events"]);
        assert_eq!(
            verb(text).change(false),
            TableChange::AddPartitionField(PartitionTerm::new("Ts", "day").named("Day"))
        );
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
