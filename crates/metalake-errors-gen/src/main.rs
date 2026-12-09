//! `metalake-errors-gen <conditions.toml> <vocabulary.toml> [--out FILE] [--census]`, or
//! `metalake-errors-gen transport --write|--check …` (the transport's outputs: see `transport::cli`).
//!
//! Writes the generated Rust (to `--out`, or stdout), or with `--census` prints the shape of every condition and
//! which features no exemplar covers. Exit code 1 on any problem.

use std::collections::BTreeMap;
use std::process::ExitCode;

use metalake_errors_gen::{census, generate, model};

fn main() -> ExitCode {
    if std::env::args().nth(1).as_deref() == Some("transport") {
        let args: Vec<String> = std::env::args().skip(2).collect();
        return metalake_errors_gen::transport::cli::run(&args);
    }
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (Some(cond), Some(voc)) = (args.first(), args.get(1)) else {
        eprintln!("usage: metalake-errors-gen <conditions.toml> <vocabulary.toml> [--out FILE] [--census]");
        return ExitCode::from(2);
    };
    let read = |p: &str| std::fs::read_to_string(p).unwrap_or_else(|e| panic!("{p}: {e}"));
    let (c, v) = (read(cond), read(voc));
    if args.iter().any(|a| a == "--census") {
        let cat = match model::read(&c, &v) {
            Ok(cat) => cat,
            Err(problems) => {
                for p in &problems {
                    eprintln!("{p}");
                }
                return ExitCode::FAILURE;
            }
        };
        let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
        let mut uncovered = 0;
        for cond in &cat.conditions {
            for f in census::features(cond) {
                *counts.entry(f).or_default() += 1;
            }
            let u = census::uncovered(cond);
            if !u.is_empty() {
                uncovered += 1;
                println!("UNCOVERED {}: {}", cond.name, u.join(", "));
            }
        }
        for (f, n) in counts {
            let mark = if census::SUPPORTED.contains(&f) {
                "covered "
            } else {
                "MISSING "
            };
            println!("{mark} {n:4}  {f}");
        }
        println!(
            "{} conditions, {uncovered} with a shape no exemplar covers",
            cat.conditions.len()
        );
        return if uncovered == 0 {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }
    match generate(&c, &v) {
        Ok(code) => {
            match args.iter().position(|a| a == "--out").and_then(|i| args.get(i + 1)) {
                Some(out) => std::fs::write(out, code).unwrap_or_else(|e| panic!("{out}: {e}")),
                None => print!("{code}"),
            }
            ExitCode::SUCCESS
        }
        Err(problems) => {
            for p in &problems {
                eprintln!("{p}");
            }
            ExitCode::FAILURE
        }
    }
}
