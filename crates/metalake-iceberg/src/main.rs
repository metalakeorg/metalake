//! The server, as a process: where the catalog is, where to listen, and how to stop.

use std::process::ExitCode;

use clap::Parser;
use metalake_errors::{Cause, IcebergServerStartFailed};
use metalake_iceberg::{State, serve};
use tokio::net::TcpListener;

/// MetaLake's Iceberg REST server.
#[derive(Parser)]
#[command(name = "metalake-iceberg", version)]
struct Args {
    /// The catalog's Postgres: a libpq connection string or URL.
    #[arg(long, env = "METALAKE_POSTGRES", hide_env_values = true)]
    postgres: String,
    /// How the server signs in to it: `aws-iam`, `gcp-iam` or `azure-entra`, a token of the server's own cloud
    /// identity; the connection string's password otherwise.
    #[arg(long, env = "METALAKE_POSTGRES_AUTH", default_value = "password",
          value_parser = ["password", "aws-iam", "gcp-iam", "azure-entra"])]
    auth: String,
    /// The catalog's schema in it.
    #[arg(long, default_value = "metalake")]
    schema: String,
    /// Where to listen; port 0 takes a free one, which the first line says.
    #[arg(long, default_value = "127.0.0.1:8181")]
    listen: String,
    /// Whether this process materializes the tables marked `on-commit` after each commit, when it leads the catalog's
    /// processes; one leads, whatever their number.
    #[arg(long, env = "METALAKE_MATERIALIZE", value_enum, default_value_t = Switch::On)]
    materialize: Switch,
}

#[derive(Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum Switch {
    On,
    Off,
}

/// Ctrl-C, or, where there is one, the signal a service manager stops a process with.
async fn stopped() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).expect("a signal handler installs");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let run = async {
        let auth = metalake::Auth::parse(&args.auth)?;
        let mut state = State::connect_with(&args.postgres, &args.schema, auth).await?;
        if args.materialize == Switch::On {
            state = state.materializing();
        }
        // What stops the server from serving, as the CLI's `iceberg serve` says it.
        let failed = |e: std::io::Error| metalake::Error::new(IcebergServerStartFailed::new(Cause::of(e)));
        let listener = TcpListener::bind(&args.listen).await.map_err(failed)?;
        println!("listening on {}", listener.local_addr().map_err(failed)?);
        serve(listener, state, stopped()).await.map_err(failed)?;
        Ok::<_, metalake::Error>(())
    };
    match run.await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("metalake-iceberg: {error}");
            ExitCode::FAILURE
        }
    }
}
