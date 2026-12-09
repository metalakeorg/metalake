//! The command line: `--write` writes the outputs, `--check` finds them current, and a changed file is a drift.

use std::path::Path;
use std::process::Command;

fn repo(p: &str) -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(p)
        .display()
        .to_string()
}

fn run(mode: &str, out: &Path) -> (bool, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_metalake-errors-gen"))
        .args([
            "transport",
            mode,
            "--conditions",
            &repo("crates/metalake-errors/conditions.toml"),
            "--vocabulary",
            &repo("crates/metalake-errors/vocabulary.toml"),
        ])
        .args(["--transport", &repo("crates/metalake-errors-transport/transport.toml")])
        .args(["--concepts", &repo("crates/metalake-errors/concepts.toml")])
        .args(["--glossary", &repo("crates/metalake-errors-transport/glossary.toml")])
        .args(["--rust", &out.join("rust").display().to_string()])
        .args(["--python", &out.join("_conditions.py").display().to_string()])
        .args(["--ts", &out.join("conditions.ts").display().to_string()])
        .args(["--sql", &out.join("raise.sql").display().to_string()])
        .output()
        .expect("the binary runs");
    (
        o.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        ),
    )
}

#[test]
fn write_then_check_then_drift() {
    let out = std::env::temp_dir().join(format!("transport-cli-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&out);
    let (ok, said) = run("--check", &out);
    assert!(!ok && said.contains("regenera con --write"), "{said}");
    let (ok, said) = run("--write", &out);
    assert!(ok && said.contains("17 ficheros escritos"), "{said}");
    let (ok, said) = run("--check", &out);
    assert!(ok && said.contains("17 ficheros al día"), "{said}");
    std::fs::write(out.join("raise.sql"), "-- a mano\n").unwrap();
    let (ok, said) = run("--check", &out);
    assert!(!ok && said.contains("raise.sql"), "{said}");
    let _ = std::fs::remove_dir_all(&out);
}
