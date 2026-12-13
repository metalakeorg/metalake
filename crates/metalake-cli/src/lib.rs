//! MetaLake's command line (ADR 0003 §4): a client like any adapter. It turns arguments into calls and results into
//! text, and decides nothing. The Python package runs the same [`main`].
//!
//! stdout holds what was asked for, and stderr everything else. The process ends with 0, or with the code of an
//! [`Exit`]: 1 a failure, 2 a wrong use, 3 a conflict that left nothing changed, 4 a write whose fate is unknown.

mod args;
mod commands;
mod failure;
mod out;

use std::ffi::OsString;
use std::sync::Arc;

use clap::Parser;
use clap::error::{ContextKind, ContextValue, ErrorKind};
use metalake_client::{Error, Lake, RefKind};

pub use failure::Exit;

use args::{Cli, IcebergVerb, Verb};
use out::Out;

/// Runs a command line, its first argument being the program's name, and answers the code to exit with.
pub fn main<I, T>(args: I) -> i32
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let args: Vec<OsString> = args.into_iter().map(Into::into).collect();
    let cli = match Cli::try_parse_from(&args) {
        Ok(cli) => cli,
        // Help and the version are what was asked for, not a failure: clap prints them.
        Err(e) if !e.use_stderr() || e.kind() == ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand => {
            let _ = e.print();
            return e.exit_code();
        }
        Err(e) => return failure::report(&invalid_arguments(&e), format_asked(&args)),
    };
    let format = cli.format;
    let done = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| {
            Error::new(metalake_errors::InternalErrorClient::runtime_start_failed(
                metalake_errors::Cause::of(e),
            ))
        })
        .and_then(|runtime| runtime.block_on(run(cli)));
    match done {
        Ok(()) => 0,
        Err(failure) => failure::report(&failure, format),
    }
}

/// Arguments clap refuses, as INVALID_CLI_ARGUMENTS: the condition of a parser of our own (a duration) as its cause,
/// or else clap's own words, a foreign error's.
fn invalid_arguments(e: &clap::Error) -> Error {
    let mut invalid = metalake_errors::InvalidCliArguments::new();
    // The flag or subcommand as given: `--interval`, not clap's `--interval <DURATION>`.
    let named = e
        .get(ContextKind::InvalidArg)
        .or_else(|| e.get(ContextKind::InvalidSubcommand));
    if let Some(ContextValue::String(argument)) = named {
        invalid = invalid.argument(argument.split_whitespace().next().unwrap_or(argument));
    }
    if let Some(ours) = std::error::Error::source(e).and_then(|s| s.downcast_ref::<Error>()) {
        return Error::with_cause(invalid, ours.clone());
    }
    // clap's message, without its `error: ` and the usage it prints after.
    let said = e.to_string();
    let said = said.split("\n\nUsage:").next().unwrap_or_default();
    let said = said.trim().trim_start_matches("error: ").to_string();
    Error::new(invalid.cause(metalake_errors::Cause::foreign(said)))
}

/// The format asked for, read by hand when clap refused the arguments: `--format json` or `--format=json`.
fn format_asked(args: &[OsString]) -> Option<out::Format> {
    let args: Vec<&str> = args.iter().filter_map(|a| a.to_str()).collect();
    let json = args.windows(2).any(|w| w[0] == "--format" && w[1] == "json") || args.contains(&"--format=json");
    json.then_some(out::Format::Json)
}

async fn run(cli: Cli) -> Result<(), Error> {
    let out = Out::new(cli.format);
    let dir = cli.lake.as_deref();
    match &cli.verb {
        Verb::Init(init) => commands::init::run(init, dir, &out).await,
        Verb::Status => commands::status::run(&Lake::open(dir).await?, &out).await,
        Verb::Sql(sql) => commands::sql::run(sql, &Lake::open(dir).await?, &out).await,
        Verb::Refs => commands::refs::list(&Lake::open(dir).await?, &out, None).await,
        Verb::Branch { verb } => commands::refs::run(verb, RefKind::Branch, &Lake::open(dir).await?, &out).await,
        Verb::Tag { verb } => commands::refs::run(verb, RefKind::Tag, &Lake::open(dir).await?, &out).await,
        Verb::Merge(merge) => commands::merge::run(merge, &Lake::open(dir).await?, &out).await,
        Verb::Migrate => commands::migrate::run(dir, &out).await,
        Verb::Retain(retain) => commands::retain::run(retain, &Lake::open(dir).await?, &out).await,
        Verb::Maintain(maintain) => commands::maintain::run(maintain, &Lake::open(dir).await?, &out).await,
        Verb::Register(register) => commands::register::run(register, &Lake::open(dir).await?, &out).await,
        Verb::RegisterSchema(register) => commands::register::schema(register, &Lake::open(dir).await?, &out).await,
        Verb::Stop => commands::stop::run(dir, &out).await,
        Verb::Ui(ui) => commands::ui::run(ui, Lake::open(dir).await?).await,
        Verb::Log(log) => commands::log::run(log, &Lake::open(dir).await?, &out).await,
        // Stopping a server reaches no catalog, as stopping the lake's Postgres does not.
        Verb::Iceberg {
            verb: IcebergVerb::Stop,
        } => commands::iceberg::stop(dir, &out).await,
        Verb::Iceberg { verb } => commands::iceberg::run(verb, &Lake::open(dir).await?, &out).await,
        Verb::Changes(changes) => commands::changes::run(changes, &Lake::open(dir).await?, &out).await,
        Verb::Follow(follow) => commands::follow::run(follow, &Lake::open(dir).await?, cli.format).await,
        Verb::Ingest(ingest) => commands::ingest::run(ingest, Arc::new(Lake::open(dir).await?)).await,
        Verb::Pipeline { verb } => commands::pipeline::run(verb, &Lake::open(dir).await?, &out).await,
        // Engines are named in the lake's file: no catalog is reached.
        Verb::Engine { verb } => commands::engine::run(verb, dir, &out).await,
        // Credentials are named in the lake's file: no catalog is reached.
        Verb::Credential { verb } => commands::credential::run(verb, dir, &out).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(args: &[&str]) -> clap::Error {
        Cli::try_parse_from(args).expect_err("clap refuses them")
    }

    #[test]
    fn an_unknown_flag_is_invalid_cli_arguments_with_clap_s_words() {
        let error = invalid_arguments(&refused(&["metalake", "status", "--fromat", "json"]));
        assert_eq!(error.condition().name(), "INVALID_CLI_ARGUMENTS");
        assert_eq!(error.param("argument").as_deref(), Some("--fromat"));
        let cause = error.param("cause").unwrap_or_default();
        assert!(cause.starts_with("unexpected argument '--fromat'"), "{cause}");
        assert!(!cause.contains("Usage:"), "{cause}");
    }

    #[test]
    fn a_malformed_interval_keeps_its_condition_as_the_cause() {
        let error = invalid_arguments(&refused(&["metalake", "follow", "t", "--interval", "5xms"]));
        assert_eq!(error.condition().name(), "INVALID_CLI_ARGUMENTS");
        assert_eq!(error.param("argument").as_deref(), Some("--interval"));
        let cause = error.cause().expect("our parser's condition");
        assert_eq!(cause.condition().name(), "MALFORMED_DURATION");
        assert_eq!(cause.param("value").as_deref(), Some("5xms"));
    }

    #[test]
    fn json_is_asked_even_when_clap_refuses() {
        let args = |a: &[&str]| a.iter().map(OsString::from).collect::<Vec<_>>();
        assert_eq!(
            format_asked(&args(&["metalake", "--format", "json", "x"])),
            Some(out::Format::Json)
        );
        assert_eq!(
            format_asked(&args(&["metalake", "x", "--format=json"])),
            Some(out::Format::Json)
        );
        assert_eq!(format_asked(&args(&["metalake", "x", "--format", "csv"])), None);
    }
}
