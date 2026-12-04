//! `USING`: statements sent to an engine other than the lake's own, read by the session before DataFusion, which knows
//! nothing of them, as a pipeline's verbs are. Two forms:
//!
//! ```sql
//! USING duckdb SELECT count(*) FROM demo.orders;   -- this statement alone, on DuckDB
//!
//! USING duckdb;                                    -- the statements after it, until another USING, on DuckDB
//! INSERT INTO lake.demo.orders VALUES (1);
//! SELECT count(*) FROM demo.orders;
//! USING metalake;                                  -- back to the lake's own engine
//! DELETE FROM demo.orders WHERE id = 1;
//! ```
//!
//! An engine is chosen before the statements it runs, as `USE` chooses a catalog, and for one run of a text alone: the
//! next starts on the lake's own engine. A statement for an engine is in its own SQL, and goes to it as written. No
//! statement of SQL starts with `USING`, so a text that does is this and nothing else. A pipeline's verbs, and a ref's,
//! stay the client's whatever engine is chosen: they are MetaLake's, not SQL.

use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};

use super::check_engine_name;
use crate::{Error, Result};

pub const OWN: &str = "metalake";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Using {
    pub engine: String,
    pub sql: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UsingOf {
    Statement { engine: String, sql: String },
    Switch(String),
}

pub fn using_of(text: &str) -> Result<Option<UsingOf>> {
    let Ok(tokens) = Tokenizer::new(&GenericDialect {}, text).tokenize() else {
        return Ok(None);
    };
    let mut at = tokens
        .iter()
        .enumerate()
        .filter(|(_, t)| !matches!(t, Token::Whitespace(_)));
    match at.next() {
        Some((_, Token::Word(w))) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("using") => {}
        _ => return Ok(None),
    }
    let (named, engine) = match at.next() {
        Some((i, Token::Word(w))) if w.quote_style.is_none() => (i, w.value.to_ascii_lowercase()),
        _ => {
            return Err(Error::usage(
                "USING <engine> [statement]: as `USING duckdb SELECT 1`, or `USING duckdb` for the statements after it",
            ));
        }
    };
    if engine != OWN && !super::LOCAL.contains(&engine.as_str()) {
        check_engine_name(&engine)?;
    }
    let rest = &tokens[named + 1..];
    if rest.iter().all(|t| matches!(t, Token::Whitespace(_))) {
        return Ok(Some(UsingOf::Switch(engine)));
    }
    let sql: String = rest.iter().map(ToString::to_string).collect();
    Ok(Some(UsingOf::Statement {
        engine,
        sql: sql.trim().to_string(),
    }))
}

pub(crate) enum Placed {
    Own(String),
    Other(Using),
    Chosen(String),
}

pub(crate) fn place(piece: &str, chosen: &mut Option<String>) -> Result<Placed> {
    match using_of(piece)? {
        Some(UsingOf::Switch(engine)) => {
            *chosen = (engine != OWN).then(|| engine.clone());
            Ok(Placed::Chosen(engine))
        }
        Some(UsingOf::Statement { engine, sql }) if engine == OWN => Ok(Placed::Own(sql)),
        Some(UsingOf::Statement { engine, sql }) => Ok(Placed::Other(Using { engine, sql })),
        None => {
            let own = match crate::session::client_verb(piece)? {
                None | Some(crate::session::Step::Partition(_)) => false,
                Some(_) => true,
            };
            Ok(match chosen {
                Some(engine) if !own => Placed::Other(Using {
                    engine: engine.clone(),
                    sql: piece.trim().to_string(),
                }),
                _ => Placed::Own(piece.to_string()),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Session, Step};

    fn statement(engine: &str, sql: &str) -> Option<UsingOf> {
        Some(UsingOf::Statement {
            engine: engine.into(),
            sql: sql.into(),
        })
    }

    #[test]
    fn using_names_an_engine_and_keeps_its_statement_as_written() {
        assert_eq!(
            using_of("USING duckdb SELECT region, count(*) FROM demo.orders GROUP BY 1").unwrap(),
            statement("duckdb", "SELECT region, count(*) FROM demo.orders GROUP BY 1")
        );
        assert_eq!(
            using_of("  -- a sample\n using DuckDB\n  select 'a;b' as s ").unwrap(),
            statement("duckdb", "select 'a;b' as s"),
            "a comment before, a keyword in any case, a name folded, lines kept"
        );
    }

    #[test]
    fn using_alone_chooses_the_engine_for_what_follows() {
        assert_eq!(
            using_of("using duckdb").unwrap(),
            Some(UsingOf::Switch("duckdb".into()))
        );
        assert_eq!(
            using_of(" USING DuckDB  -- for the rest").unwrap(),
            Some(UsingOf::Switch("duckdb".into()))
        );
        assert_eq!(
            using_of("using metalake").unwrap(),
            Some(UsingOf::Switch("metalake".into()))
        );
    }

    #[test]
    fn any_other_statement_is_not_using() {
        for text in [
            "select 1",
            "select * from t join u using (k)",
            "create table t (a int)",
            "show pipelines",
        ] {
            assert_eq!(using_of(text).unwrap(), None, "{text}");
        }
    }

    #[test]
    fn using_with_no_engine_is_refused() {
        for text in [
            "using",
            "using 'duckdb' select 1",
            "using 2x select 1",
            "using -- nothing",
        ] {
            assert!(using_of(text).is_err(), "{text}");
        }
    }

    fn engines(text: &str) -> Vec<String> {
        Session::steps(text)
            .unwrap()
            .iter()
            .map(|step| match step {
                Step::Statement(_) => "metalake".to_string(),
                Step::Pipeline(_) => "pipeline".to_string(),
                Step::Ref(_) => "ref".to_string(),
                Step::Catalog(_) => "catalog".to_string(),
                Step::Register(_) => "register".to_string(),
                Step::Partition(_) => "partition".to_string(),
                Step::Using(using) => using.engine.clone(),
                Step::Choose(engine) => format!("choose {engine}"),
            })
            .collect()
    }

    #[test]
    fn each_statement_runs_where_the_text_chose_before_it() {
        assert_eq!(engines("insert into t values (1); select 1"), ["metalake", "metalake"]);
        assert_eq!(
            engines("insert into t values (1); using duckdb select 1; delete from t"),
            ["metalake", "duckdb", "metalake"],
            "a statement's own USING is that statement's alone"
        );
        assert_eq!(
            engines(
                "using duckdb; insert into lake.t values (1); insert into lake.t values (2); select 1; \
                 using metalake; delete from t where a = 1"
            ),
            [
                "choose duckdb",
                "duckdb",
                "duckdb",
                "duckdb",
                "choose metalake",
                "metalake"
            ],
            "a USING alone is a step that chooses for what follows, until another"
        );
        assert_eq!(
            engines("using duckdb; using metalake select 1; select 2; show pipelines"),
            ["choose duckdb", "metalake", "duckdb", "pipeline"],
            "the lake's own by name, for one statement; a pipeline's verbs stay the client's"
        );
        assert_eq!(
            engines("using duckdb; show branches; use branch dev; select 1"),
            ["choose duckdb", "ref", "ref", "duckdb"],
            "a ref's verbs stay the client's under USING, as a pipeline's do"
        );
        assert_eq!(
            engines(
                "alter table t add partition field days(ts); using spark; \
                 alter table lake.db.t add partition field days(ts)"
            ),
            ["partition", "choose spark", "spark"],
            "a partition field's change is Iceberg's SQL, which the chosen engine runs"
        );
    }

    #[test]
    fn a_statement_for_an_engine_is_kept_as_written_and_not_parsed() {
        let steps = Session::steps("using duckdb; select * from read_parquet('x.parquet') limit 2").unwrap();
        let Step::Using(using) = &steps[1] else {
            panic!("{:?}", steps[1])
        };
        assert_eq!(using.sql, "select * from read_parquet('x.parquet') limit 2");
    }

    #[test]
    fn each_step_keeps_its_text_and_says_its_engine() {
        let sourced = Session::sourced_steps(
            "using duckdb;
 select 1 ;
using metalake select 2; using metalake;
select 3; show pipelines",
        )
        .unwrap();
        let seen: Vec<(&str, Option<&str>)> = sourced.iter().map(|s| (s.text.as_str(), s.step.engine())).collect();
        assert_eq!(
            seen,
            [
                ("using duckdb", Some("duckdb")),
                ("select 1", Some("duckdb")),
                ("using metalake select 2", None),
                ("using metalake", None),
                ("select 3", None),
                ("show pipelines", None),
            ]
        );
    }
}
