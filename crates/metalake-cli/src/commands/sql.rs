//! `metalake sql`: statements, in order, each committed before the next is planned, up to the first that fails.

use std::io::{self, IsTerminal, Read};

use metalake_client::{Error, Lake, Session};
use metalake_errors::{Cause, MissingStatement, StatementFileReadFailed};

use crate::args::Sql;
use crate::out::Out;

pub async fn run(sql: &Sql, lake: &Lake, out: &Out) -> Result<(), Error> {
    let text = text(sql)?;
    // Parsed first, so that a text with a mistake runs none of it. A pipeline's verbs are among them, the client's.
    let steps = Session::steps(&text)?;
    if steps.is_empty() {
        return Err(Error::new(MissingStatement::new().empty_text()));
    }
    let session = Session::new(lake).await?;
    for step in steps {
        out.rows(session.step(step).await?.read()?).await?;
    }
    Ok(())
}

/// The statements, from the argument, the file or stdin.
fn text(sql: &Sql) -> Result<String, Error> {
    if let Some(text) = &sql.sql {
        return Ok(text.clone());
    }
    if let Some(file) = &sql.file {
        return std::fs::read_to_string(file)
            .map_err(|e| Error::new(StatementFileReadFailed::new(file.display().to_string(), Cause::of(e))));
    }
    let mut stdin = io::stdin();
    if stdin.is_terminal() {
        return Err(Error::new(MissingStatement::new().no_source()));
    }
    let mut text = String::new();
    stdin.read_to_string(&mut text).map_err(|e| {
        metalake_errors_transport::report::Report::new(metalake_errors::StatementFileReadFailed::new(
            "-",
            metalake_errors::Cause::of(e),
        ))
    })?;
    Ok(text)
}
