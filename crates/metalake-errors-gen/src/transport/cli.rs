//! `metalake-errors-gen transport --write | --check` — the transport's outputs, written or checked (D4).
//!
//! ```text
//! transport --write|--check --conditions F --vocabulary F --transport F --concepts F --glossary F
//!           [--rust DIR] [--python F] [--ts F] [--sql F] [--vectors F]
//! ```
//!
//! `--write` writes each output it is given a destination for. `--check` writes nothing: it fails, with the list,
//! when a destination differs from what the contract gives (CI's drift check, as `ui.yml` does for `schema.d.ts`).
//! A problem of the contract stops both, with every problem. Exit codes: 0 fine, 1 a problem or a drift, 2 usage.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use crate::model;
use crate::transport::validate::Severity;
use crate::transport::{Inputs, generate};

const USAGE: &str = "usage: transport --write|--check --conditions F --vocabulary F --transport F --concepts F \
                     --glossary F [--rust DIR] [--python F] [--ts F] [--sql F] [--vectors F]";

fn arg<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .map(String::as_str)
}

fn read(path: &str) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))
}

/// Runs the subcommand on its arguments (those after `transport`).
#[must_use = "its exit code is the command's result"]
pub fn run(args: &[String]) -> ExitCode {
    let write = args.iter().any(|a| a == "--write");
    let check = args.iter().any(|a| a == "--check");
    let names = [
        "--conditions",
        "--vocabulary",
        "--transport",
        "--concepts",
        "--glossary",
    ];
    let given: Option<Vec<&str>> = names.iter().map(|n| arg(args, n)).collect();
    let (Some(given), true) = (given, write != check) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let texts: Result<Vec<String>, String> = given.iter().map(|p| read(p)).collect();
    let texts = match texts {
        Ok(t) => t,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::FAILURE;
        }
    };
    let catalog = match model::read(&texts[0], &texts[1]) {
        Ok(c) => c,
        Err(problems) => {
            for p in &problems {
                eprintln!("{p}");
            }
            return ExitCode::FAILURE;
        }
    };
    let inputs = Inputs {
        transport: &texts[2],
        concepts: &texts[3],
        glossary: &texts[4],
    };
    let (outputs, found) = match generate(inputs, &catalog) {
        Ok(o) => o,
        Err(problems) => {
            for p in &problems {
                eprintln!("{p}");
            }
            eprintln!("transport.toml: el contrato tiene errores; no se genera nada");
            return ExitCode::FAILURE;
        }
    };
    for p in found.iter().filter(|p| p.severity == Severity::Warning) {
        eprintln!("{p}");
    }
    let mut files: Vec<(PathBuf, &str)> = Vec::new();
    if let Some(dir) = arg(args, "--rust") {
        files.extend(
            outputs
                .rust
                .iter()
                .map(|(name, text)| (Path::new(dir).join(name), text.as_str())),
        );
    }
    for (flag, text) in [
        ("--python", &outputs.python),
        ("--ts", &outputs.ts),
        ("--sql", &outputs.sql),
        ("--vectors", &outputs.vectors),
    ] {
        if let Some(path) = arg(args, flag) {
            files.push((PathBuf::from(path), text.as_str()));
        }
    }
    let mut drift = Vec::new();
    for (path, text) in &files {
        if write {
            if let Some(dir) = path.parent() {
                let _ = std::fs::create_dir_all(dir);
            }
            if let Err(e) = std::fs::write(path, text) {
                eprintln!("{}: {e}", path.display());
                return ExitCode::FAILURE;
            }
        } else if std::fs::read_to_string(path).ok().as_deref() != Some(*text) {
            drift.push(path.display().to_string());
        }
    }
    if drift.is_empty() {
        println!("{} ficheros {}", files.len(), if write { "escritos" } else { "al día" });
        ExitCode::SUCCESS
    } else {
        eprintln!("no son lo que da el contrato (regenera con --write):");
        for d in &drift {
            eprintln!("  {d}");
        }
        ExitCode::FAILURE
    }
}
