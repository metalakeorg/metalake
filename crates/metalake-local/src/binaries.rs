use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;

use metalake_errors::{Cause, HomeDirectoryNotFound, PostgresBinaryRunFailed, PostgresBinaryVersionMismatch};
use postgresql_archive::VersionReq;
use postgresql_archive::blocking::{extract, get_archive};
use postgresql_archive::configuration::theseus::URL;

use crate::{Error, Result};

pub const MAJOR: u32 = 17;

const ENVIRONMENT: &str = "METALAKE_POSTGRES_BIN";

#[derive(Debug, Clone)]
pub struct Binaries {
    bin: PathBuf,
}

impl Binaries {
    pub fn find() -> Result<Self> {
        if let Some(bin) = env::var_os(ENVIRONMENT) {
            return Self::at(PathBuf::from(bin));
        }
        let installed = home()?.join(".metalake").join("postgres").join(MAJOR.to_string());
        if !installed.is_dir() {
            let target = installed.clone();
            let fetched = thread::spawn(move || fetch(&target)).join();
            fetched.expect("fetching binaries does not panic")?;
        }
        Ok(Self {
            bin: installed.join("bin"),
        })
    }

    pub fn at(bin: PathBuf) -> Result<Self> {
        let binaries = Self { bin };
        let found = binaries.major()?;
        if found != MAJOR {
            return Err(Error::new(
                PostgresBinaryVersionMismatch::new(
                    binaries.bin.display().to_string(),
                    found.to_string(),
                    MAJOR.to_string(),
                )
                .other_major(),
            ));
        }
        Ok(binaries)
    }

    pub(crate) fn tool(&self, name: &str) -> Command {
        Command::new(self.bin.join(name))
    }

    pub fn directory(&self) -> &Path {
        &self.bin
    }

    fn major(&self) -> Result<u32> {
        let output = self
            .tool("pg_ctl")
            .arg("--version")
            .output()
            .map_err(|e| Error::new(PostgresBinaryRunFailed::new().cause(Cause::of(e))))?;
        let version = String::from_utf8_lossy(&output.stdout);
        let major = version
            .split_whitespace()
            .last()
            .and_then(|v| v.split('.').next())
            .and_then(|v| v.parse().ok());
        major.ok_or_else(|| {
            Error::new(
                PostgresBinaryVersionMismatch::new(self.bin.display().to_string(), version.trim(), MAJOR.to_string())
                    .unreadable(),
            )
        })
    }
}

fn fetch(target: &Path) -> Result<()> {
    let wanted = VersionReq::parse(&format!("={MAJOR}")).expect("a version requirement");
    let (_, archive) = get_archive(URL, &wanted).map_err(|e| {
        metalake_errors_transport::report::Report::new(metalake_errors::ArtifactDownloadFailed::new(
            URL,
            metalake_errors::Cause::of(e),
        ))
    })?;
    extract(URL, &archive, target).map_err(|e| {
        metalake_errors_transport::report::Report::new(metalake_errors::ArtifactDownloadFailed::new(
            URL,
            metalake_errors::Cause::of(e),
        ))
    })?;
    Ok(())
}

fn home() -> Result<PathBuf> {
    env::var_os("HOME")
        .or_else(|| env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .ok_or_else(|| Error::new(HomeDirectoryNotFound::new(ENVIRONMENT).binary()))
}
