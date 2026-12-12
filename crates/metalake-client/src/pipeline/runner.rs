//! How a pipeline runs: `arroyo run`, one process that plans the query and runs it, keeping its checkpoints in the
//! pipeline's state, and restoring from them when it starts again with the same query. It runs as a process of this
//! machine when Arroyo is installed (`METALAKE_ARROYO`, or `arroyo` on the path), and otherwise in a container of
//! Arroyo's image, which is how it runs on Windows and macOS. Either way it stops with a final checkpoint.
//!
//! What it needs is a client's own environment: where the catalog is, its schema, and the storage's credentials, which
//! reach it as variables and never as arguments.

use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use metalake_errors::{
    Cause, CertificateCopyFailed, HomeDirectoryNotFound, MalformedConnectionStringTls, PipelineRunnerCommandFailed,
    PipelineRunnerNotFound, PipelineRunnerStartFailed, UnsupportedPipelineOnLocalPostgres,
    UnsupportedPipelineRunnerPlatform,
};

use crate::hash::fnv;
use crate::pipeline::record::{Handle, RunnerKind};
use crate::{Error, Result};

/// The binary of Arroyo to run a pipeline with.
pub const ARROYO: &str = "METALAKE_ARROYO";
/// The image of Arroyo to run a pipeline in, when there is no binary.
pub const ARROYO_IMAGE: &str = "METALAKE_ARROYO_IMAGE";
const DEFAULT_IMAGE: &str = "ghcr.io/describeloai/arroyo-metalake:acd3762c8a29a99f81529616e21edecc2bca83ad";

/// How long a pipeline has to take its final checkpoint when it stops.
const STOPPING: Duration = Duration::from_secs(90);
/// The lines of its log a failed pipeline says.
const TAIL: usize = 40;

/// What starts a pipeline here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Runner {
    Process { binary: PathBuf },
    Docker { image: String },
}

/// What a pipeline is started with.
pub struct Launch<'a> {
    pub name: &'a str,
    pub query: &'a str,
    pub parallelism: u32,
    /// Its state's URL.
    pub state: &'a str,
    /// Its variables: the catalog's, and the storage's.
    pub env: Vec<(String, String)>,
    /// A directory of this machine for its query and its log.
    pub home: &'a Path,
    /// The warehouse's directory, when it is one of this machine, which a container must see where it is.
    pub warehouse: Option<PathBuf>,
    /// Whether the catalog is the lake's own Postgres, which only this machine reaches.
    pub own_postgres: bool,
    /// Whether it signs in as a Google identity, to the catalog or to a store.
    pub google: bool,
}

impl Runner {
    /// Arroyo's binary if there is one, and otherwise Docker.
    pub fn find() -> Result<Self> {
        if let Some(binary) = env::var_os(ARROYO) {
            return Ok(Self::Process { binary: binary.into() });
        }
        if cfg!(unix) && which("arroyo") {
            return Ok(Self::Process {
                binary: "arroyo".into(),
            });
        }
        if which("docker") {
            let image = env::var(ARROYO_IMAGE).unwrap_or_else(|_| DEFAULT_IMAGE.to_string());
            return Ok(Self::Docker { image });
        }
        Err(Error::new(PipelineRunnerNotFound::new("arroyo")))
    }

    pub fn start(&self, launch: &Launch<'_>) -> Result<Handle> {
        fs::create_dir_all(launch.home).map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::PipelineRunnerStartFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?;
        fs::write(launch.home.join(QUERY), launch.query).map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::PipelineRunnerStartFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?;
        // Its variables as it must be given them, where it sees its home: there, as a process; at `/pipeline`, in a
        // container.
        let variables = |seen: &str| -> Result<Vec<(String, String)>> {
            launch
                .env
                .iter()
                .map(|(name, value)| match name == metalake::environment::POSTGRES {
                    true => Ok((name.clone(), rooted(value, launch.home, seen)?)),
                    false => Ok((name.clone(), value.clone())),
                })
                .collect()
        };
        let host = host();
        match self {
            Self::Process { binary } => {
                if cfg!(windows) {
                    return Err(Error::new(UnsupportedPipelineRunnerPlatform::new("arroyo")));
                }
                let log = fs::File::create(launch.home.join(LOG)).map_err(|e| {
                    metalake_errors_transport::report::Report::new(metalake_errors::PipelineRunnerStartFailed::new(
                        metalake_errors::Cause::of(e),
                    ))
                })?;
                let mut command = Command::new(binary);
                command
                    .args(arguments(launch, &launch.home.join(QUERY).to_string_lossy()))
                    .envs(variables(&launch.home.to_string_lossy())?)
                    .stdin(Stdio::null())
                    .stdout(log.try_clone().map_err(|e| {
                        metalake_errors_transport::report::Report::new(metalake_errors::PipelineRunnerStartFailed::new(
                            metalake_errors::Cause::of(e),
                        ))
                    })?)
                    .stderr(log);
                // Its own group, so that a terminal's Ctrl-C does not stop it with the command that started it.
                #[cfg(unix)]
                std::os::unix::process::CommandExt::process_group(&mut command, 0);
                let child = command.spawn().map_err(|e| {
                    Error::new(
                        PipelineRunnerStartFailed::new(Cause::of(e))
                            .binary(binary.display().to_string())
                            .process(),
                    )
                })?;
                Ok(Handle {
                    kind: RunnerKind::Process,
                    id: child.id().to_string(),
                    host,
                })
            }
            Self::Docker { image } => {
                let postgres = launch
                    .env
                    .iter()
                    .find(|(name, _)| name == metalake::environment::POSTGRES)
                    .map(|(_, value)| value.as_str())
                    .unwrap_or_default();
                // A lake's own Postgres listens on a socket in the lake (Linux, macOS) or on the loopback (Windows): a
                // container reaches the socket, mounted where it is, only where Docker shares a socket, on Linux.
                let socket = match (launch.own_postgres, socket_of(postgres)) {
                    (false, _) => None,
                    (true, Some(socket)) if cfg!(target_os = "linux") => Some(socket),
                    (true, _) => {
                        return Err(Error::new(UnsupportedPipelineOnLocalPostgres::new("arroyo")));
                    }
                };
                let container = container(launch.name, launch.state);
                let _ = docker(&["rm", "-f", &container]);
                let mut command = Command::new("docker");
                command.args(["run", "-d", "--name", &container]);
                command.args(["--add-host", "host.docker.internal:host-gateway"]);
                // As the user that starts it, so that what it writes in a local warehouse is that user's to drop.
                if let Some(user) = user() {
                    command.args(["--user", &user]);
                }
                command.arg("-v").arg(format!("{}:/pipeline:ro", launch.home.display()));
                if let Some(socket) = &socket {
                    command.arg("-v").arg(format!("{socket}:{socket}"));
                }
                if let Some(warehouse) = &launch.warehouse {
                    command.arg("-v").arg(format!("{0}:{0}", warehouse.display()));
                }
                // By name only: the values stay in this process's environment, out of any listing of processes.
                // A credential that is a file of this machine, seen read only where the variable naming it says.
                let mut variables = variables("/pipeline")?;
                let gcloud = if launch.google {
                    metalake::credential::gcloud_default_file()
                } else {
                    None
                };
                for mount in identity(&variables, gcloud) {
                    command
                        .arg("-v")
                        .arg(format!("{}:{}:ro", mount.file.display(), mount.seen));
                    variables.retain(|(name, _)| *name != mount.variable);
                    variables.push((mount.variable.to_string(), mount.seen));
                }
                for (name, value) in variables {
                    command.arg("-e").arg(&name);
                    command.env(&name, in_container(&name, &value));
                }
                command.arg(image);
                command.args(arguments(launch, "/pipeline/query.sql"));
                let output = command
                    .output()
                    .map_err(|e| Error::new(PipelineRunnerStartFailed::new(Cause::of(e)).container_command()))?;
                check(&output, "start")?;
                Ok(Handle {
                    kind: RunnerKind::Docker,
                    id: container,
                    host,
                })
            }
        }
    }
}

impl Handle {
    /// Whether it is on this machine, where it can be asked about and stopped; or in the cluster this client runs its
    /// pipelines in.
    pub fn here(&self) -> bool {
        match self.kind {
            RunnerKind::Remote => super::remote::Remote::from_env()
                .ok()
                .flatten()
                .is_some_and(|own| own.url() == self.host.trim_end_matches('/')),
            _ => self.host == host(),
        }
    }

    /// Whether its process or container runs: a cluster's pipeline is asked about through its API, never here.
    pub fn alive(&self) -> bool {
        match self.kind {
            RunnerKind::Remote => false,
            // A process that ended is a zombie until its parent reaps it, which a long-lived parent, as a Python
            // program, may never do: it still answers a signal, and is not running.
            RunnerKind::Process => {
                cfg!(unix)
                    && Command::new("ps")
                        .args(["-o", "stat=", "-p", &self.id])
                        .stderr(Stdio::null())
                        .output()
                        .is_ok_and(|o| {
                            let stat = String::from_utf8_lossy(&o.stdout);
                            let stat = stat.trim();
                            o.status.success() && !stat.is_empty() && !stat.starts_with('Z')
                        })
            }
            RunnerKind::Docker => docker(&["inspect", "-f", "{{.State.Running}}", &self.id])
                .is_ok_and(|o| o.status.success() && String::from_utf8_lossy(&o.stdout).trim() == "true"),
        }
    }

    /// Stops it with a final checkpoint, and waits for it; past the time it has for one, it is killed.
    pub fn stop(&self) -> Result<()> {
        match self.kind {
            RunnerKind::Remote => Ok(()),
            RunnerKind::Process => {
                let _ = Command::new("kill").args(["-TERM", &self.id]).status();
                let since = Instant::now();
                while self.alive() && since.elapsed() < STOPPING {
                    std::thread::sleep(Duration::from_millis(200));
                }
                if self.alive() {
                    let _ = Command::new("kill").args(["-KILL", &self.id]).status();
                }
                Ok(())
            }
            RunnerKind::Docker => {
                let output = docker(&["stop", "-t", &STOPPING.as_secs().to_string(), &self.id])?;
                // A container already gone is stopped.
                if !output.status.success() && self.alive() {
                    check(&output, "stop")?;
                }
                Ok(())
            }
        }
    }

    /// What is left of it on this machine.
    pub fn remove(&self) {
        if self.kind == RunnerKind::Docker {
            let _ = docker(&["rm", "-f", &self.id]);
        }
    }

    /// The last lines of its log.
    pub fn log(&self, home: &Path) -> String {
        let text = match self.kind {
            RunnerKind::Remote => String::new(),
            RunnerKind::Process => fs::read_to_string(home.join(LOG)).unwrap_or_default(),
            RunnerKind::Docker => docker(&["logs", "--tail", &TAIL.to_string(), &self.id])
                .map(|o| {
                    format!(
                        "{}{}",
                        String::from_utf8_lossy(&o.stdout),
                        String::from_utf8_lossy(&o.stderr)
                    )
                })
                .unwrap_or_default(),
        };
        let lines: Vec<&str> = text.lines().collect();
        lines[lines.len().saturating_sub(TAIL)..].join("\n")
    }
}

/// How recent an error at the end of a pipeline's log is for it to be retrying still: longer than Arroyo's longest
/// wait between two tries.
const RETRYING: Duration = Duration::from_secs(60);

/// Whether a pipeline that runs is retrying what fails: its log ends in an error of the last [`RETRYING`], as Arroyo
/// writes one each time it tries again (`<RFC 3339 time> ERROR …`). One that got past it writes no more of them.
pub fn retrying(log: &str, now: SystemTime) -> bool {
    let plain = without_escapes(log);
    let Some(last) = plain.lines().rev().find(|line| !line.trim().is_empty()) else {
        return false;
    };
    let mut words = last.split_whitespace();
    let (Some(at), Some("ERROR")) = (words.next().and_then(seconds_of), words.next()) else {
        return false;
    };
    let now = now.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    now.saturating_sub(at) <= RETRYING.as_secs()
}

/// A log without the terminal's colours, `ESC [ … m`, which Arroyo writes to a container's.
fn without_escapes(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// The Unix seconds of a UTC time as a log writes it, `2026-11-14T17:56:51.466700Z`.
fn seconds_of(time: &str) -> Option<u64> {
    let time = time.strip_suffix('Z')?;
    let (date, clock) = time.split_once('T')?;
    let mut date = date.splitn(3, '-').map(|p| p.parse::<i64>().ok());
    let (year, month, day) = (date.next()??, date.next()??, date.next()??);
    let mut clock = clock.split(['.', ':']).map(|p| p.parse::<i64>().ok());
    let (hour, minute, second) = (clock.next()??, clock.next()??, clock.next()??);
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    // Days since 1970-01-01 of a proleptic Gregorian date (Howard Hinnant's `days_from_civil`).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    u64::try_from(days * 86_400 + hour * 3_600 + minute * 60 + second).ok()
}

const QUERY: &str = "query.sql";
const LOG: &str = "pipeline.log";

/// `arroyo run`'s arguments for a pipeline.
fn arguments(launch: &Launch<'_>, query: &str) -> Vec<String> {
    vec![
        "run".into(),
        "--name".into(),
        launch.name.into(),
        "--parallelism".into(),
        launch.parallelism.to_string(),
        "--state-dir".into(),
        launch.state.into(),
        query.into(),
    ]
}

/// A pipeline's container: by its name and its state, so that two lakes' pipelines of one name are two containers.
pub fn container(name: &str, state: &str) -> String {
    format!("metalake-pipeline-{name}-{:08x}", fnv(state) as u32)
}

/// A pipeline's directory on this machine, for its query and its log.
pub fn home(state: &str) -> Result<PathBuf> {
    let home = env::var_os("HOME")
        .or_else(|| env::var_os("USERPROFILE"))
        .ok_or_else(|| Error::new(HomeDirectoryNotFound::new("HOME").pipeline()))?;
    Ok(PathBuf::from(home)
        .join(".metalake")
        .join("pipelines")
        .join(format!("{:016x}", fnv(state))))
}

/// The variables that name a credential's file, which a container sees only mounted: Google's service account or
/// user, and a web identity's or a workload identity's token.
const CREDENTIAL_FILES: [&str; 5] = [
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GOOGLE_SERVICE_ACCOUNT",
    "GOOGLE_SERVICE_ACCOUNT_PATH",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AZURE_FEDERATED_TOKEN_FILE",
];

/// The variables that name a Google identity, which gcloud's default credentials then do not stand for.
const GOOGLE_NAMED: [&str; 4] = [
    "GOOGLE_SERVICE_ACCOUNT_KEY",
    "GOOGLE_SERVICE_ACCOUNT",
    "GOOGLE_SERVICE_ACCOUNT_PATH",
    "GOOGLE_APPLICATION_CREDENTIALS",
];

/// Where a container sees the credentials mounted in it.
const IDENTITY: &str = "/identity";

/// A credential of this machine's that a container sees: the file, where it sees it, and the variable that names it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Mount {
    file: PathBuf,
    seen: String,
    variable: &'static str,
}

/// What a container must see of this machine to sign in as its client does: each credential file a variable names,
/// and, when nothing names a Google identity, gcloud's default credentials, `gcloud`, if the pipeline needs one. A
/// credential the variables hold, or the machine's own identity (its metadata server, its role), needs nothing.
fn identity(variables: &[(String, String)], gcloud: Option<PathBuf>) -> Vec<Mount> {
    let seen = |variable: &str| format!("{IDENTITY}/{}", variable.to_ascii_lowercase());
    let mut mounts: Vec<Mount> = CREDENTIAL_FILES
        .iter()
        .filter_map(|&variable| {
            let (_, value) = variables.iter().find(|(name, _)| name == variable)?;
            let file = PathBuf::from(value);
            file.is_file().then(|| Mount {
                file,
                seen: seen(variable),
                variable,
            })
        })
        .collect();
    let named = variables
        .iter()
        .any(|(name, value)| GOOGLE_NAMED.contains(&name.as_str()) && !value.is_empty());
    if let (false, Some(file)) = (named, gcloud) {
        let variable = "GOOGLE_APPLICATION_CREDENTIALS";
        mounts.push(Mount {
            file,
            seen: seen(variable),
            variable,
        });
    }
    mounts
}

/// The file a pipeline's roots are copied to, in its home.
const ROOTS: &str = "root.crt";

/// The catalog's connection string as a pipeline is given it: roots that are a file of this machine, which a container
/// does not see, copied into its home, and named where the pipeline sees that home, `seen`.
fn rooted(postgres: &str, home: &Path, seen: &str) -> Result<String> {
    let invalid = |e: metalake_pg::Error| Error::new(MalformedConnectionStringTls::new(Cause::of(e)).catalog());
    let (rest, mut tls) = metalake_pg::tls::split(postgres).map_err(invalid)?;
    let metalake_pg::tls::Roots::File(file) = &tls.roots else {
        return Ok(postgres.to_string());
    };
    fs::copy(file, home.join(ROOTS))
        .map_err(|e| Error::new(CertificateCopyFailed::new(file.display().to_string(), Cause::of(e))))?;
    tls.roots = metalake_pg::tls::Roots::File(PathBuf::from(format!("{}/{ROOTS}", seen.trim_end_matches('/'))));
    Ok(tls.written(&rest))
}

/// A variable as a container must see it: the machine's own Postgres is `host.docker.internal` from inside.
fn in_container(name: &str, value: &str) -> String {
    if name != metalake::environment::POSTGRES {
        return value.to_string();
    }
    let mut value = value.to_string();
    for local in ["localhost", "127.0.0.1"] {
        value = value
            .replace(&format!("@{local}"), "@host.docker.internal")
            .replace(&format!("host={local}"), "host=host.docker.internal")
            .replace(&format!("//{local}"), "//host.docker.internal");
    }
    value
}

/// The directory of a Postgres socket a connection string names, `host=/path` or `host='/path'`, if it names one.
fn socket_of(postgres: &str) -> Option<String> {
    let (_, rest) = postgres.split_once("host=")?;
    let host = match rest.strip_prefix('\'') {
        Some(quoted) => {
            let mut host = String::new();
            let mut chars = quoted.chars();
            while let Some(c) = chars.next() {
                match c {
                    '\\' => host.extend(chars.next()),
                    '\'' => break,
                    c => host.push(c),
                }
            }
            host
        }
        None => rest.split_whitespace().next().unwrap_or_default().to_string(),
    };
    host.starts_with('/').then_some(host)
}

/// A name of this machine.
pub fn host() -> String {
    env::var("HOSTNAME")
        .or_else(|_| env::var("COMPUTERNAME"))
        .ok()
        .or_else(|| {
            Command::new("hostname")
                .output()
                .ok()
                .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        })
        .filter(|h| !h.is_empty())
        .unwrap_or_else(|| "localhost".to_string())
}

/// `uid:gid` of this process, on a system that has them.
fn user() -> Option<String> {
    if !cfg!(unix) {
        return None;
    }
    let id = |flag: &str| {
        Command::new("id")
            .arg(flag)
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
    };
    Some(format!("{}:{}", id("-u")?, id("-g")?))
}

fn which(program: &str) -> bool {
    Command::new(program)
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn docker(args: &[&str]) -> Result<Output> {
    Command::new("docker")
        .args(args)
        .output()
        .map_err(|e| Error::new(PipelineRunnerCommandFailed::new(Cause::of(e))))
}

/// A docker command that ended failed: the runner's `action` (`start`, `stop`), docker's stderr its cause.
fn check(output: &Output, action: &str) -> Result<()> {
    if output.status.success() {
        return Ok(());
    }
    let said = String::from_utf8_lossy(&output.stderr).trim().to_string();
    Err(Error::new(
        metalake_errors::PipelineRunnerCommandFailed::new(Cause::foreign(said)).action(action),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_from_a_container() {
        let postgres = metalake::environment::POSTGRES;
        assert_eq!(
            in_container(postgres, "host=localhost port=5432 user=postgres"),
            "host=host.docker.internal port=5432 user=postgres"
        );
        assert_eq!(
            in_container(postgres, "postgresql://u:p@127.0.0.1:5432/db"),
            "postgresql://u:p@host.docker.internal:5432/db"
        );
        assert_eq!(in_container(postgres, "host=db.internal"), "host=db.internal");
        assert_eq!(
            in_container("AWS_REGION", "localhost"),
            "localhost",
            "only the catalog's"
        );
    }

    #[test]
    fn roots_copied_where_the_pipeline_sees_them() {
        let dir = env::temp_dir().join(format!("metalake-rooted-{}", std::process::id()));
        let (here, home) = (dir.join("here"), dir.join("home"));
        fs::create_dir_all(&here).unwrap();
        fs::create_dir_all(&home).unwrap();
        let ca = here.join("server ca.pem");
        fs::write(&ca, "-----BEGIN CERTIFICATE-----").unwrap();
        let named = ca.to_string_lossy().replace('\\', "/");

        let url = format!(
            "postgresql://u%40x.com@h/db?sslmode=verify-ca&sslrootcert={}",
            named.replace(' ', "%20")
        );
        assert_eq!(
            rooted(&url, &home, "/pipeline").unwrap(),
            "postgresql://u%40x.com@h/db?sslmode=verify-ca&sslrootcert=/pipeline/root.crt"
        );
        assert_eq!(
            fs::read_to_string(home.join(ROOTS)).unwrap(),
            "-----BEGIN CERTIFICATE-----"
        );

        let pairs = format!("host=h user=u sslmode=verify-full sslrootcert='{named}'");
        assert_eq!(
            rooted(&pairs, &home, "/home/me/p/").unwrap(),
            "host='h' user='u' sslmode='verify-full' sslrootcert='/home/me/p/root.crt'"
        );

        // Nothing of this machine's to copy: given as it is.
        for kept in [
            "postgresql://u@h/db?sslmode=require",
            "postgresql://u@h/db?sslrootcert=system",
            "host=h",
        ] {
            assert_eq!(rooted(kept, &home, "/pipeline").unwrap(), kept);
        }
        let missing = rooted("host=h sslrootcert=/nowhere/ca.pem", &home, "/pipeline").unwrap_err();
        let r = &missing;
        assert_eq!(r.condition().name(), "CERTIFICATE_COPY_FAILED");
        assert_eq!(r.param("path").as_deref(), Some("/nowhere/ca.pem"));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn credential_files_mounted_where_their_variables_say() {
        let dir = env::temp_dir().join(format!("metalake-identity-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let (key, adc) = (dir.join("key.json"), dir.join("adc.json"));
        fs::write(&key, "{}").unwrap();
        fs::write(&adc, "{}").unwrap();
        let vars = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
            pairs.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect()
        };
        let key_named = key.to_string_lossy().into_owned();

        // gcloud's default, when nothing names a Google identity.
        assert_eq!(
            identity(&vars(&[("METALAKE_SCHEMA", "metalake")]), Some(adc.clone())),
            [Mount {
                file: adc.clone(),
                seen: "/identity/google_application_credentials".into(),
                variable: "GOOGLE_APPLICATION_CREDENTIALS",
            }]
        );
        // A file a variable names, in its place: gcloud's default does not stand for it.
        assert_eq!(
            identity(
                &vars(&[("GOOGLE_APPLICATION_CREDENTIALS", &key_named)]),
                Some(adc.clone())
            ),
            [Mount {
                file: key.clone(),
                seen: "/identity/google_application_credentials".into(),
                variable: "GOOGLE_APPLICATION_CREDENTIALS",
            }]
        );
        assert_eq!(
            identity(&vars(&[("AZURE_FEDERATED_TOKEN_FILE", &key_named)]), None),
            [Mount {
                file: key.clone(),
                seen: "/identity/azure_federated_token_file".into(),
                variable: "AZURE_FEDERATED_TOKEN_FILE",
            }]
        );
        // A key the variables hold, a path that is no file here, or no default: nothing to mount.
        assert!(identity(&vars(&[("GOOGLE_SERVICE_ACCOUNT_KEY", "{}")]), Some(adc.clone())).is_empty());
        assert!(identity(&vars(&[("GOOGLE_SERVICE_ACCOUNT", "/nowhere/key.json")]), None).is_empty());
        assert!(identity(&vars(&[("AWS_ACCESS_KEY_ID", "AKIA")]), None).is_empty());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn seconds_of_a_log_time() {
        assert_eq!(seconds_of("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(seconds_of("2000-03-01T00:00:00.5Z"), Some(951_868_800));
        assert_eq!(seconds_of("2026-11-14T17:56:51.466700Z"), Some(1_794_679_011));
        for wrong in [
            "2026-11-14T17:56:51",
            "2026-13-01T00:00:00Z",
            "yesterday",
            "2026-11-14Z",
        ] {
            assert_eq!(seconds_of(wrong), None, "{wrong}");
        }
    }

    #[test]
    fn retrying_when_the_log_ends_in_a_recent_error() {
        let at = |s: u64| UNIX_EPOCH + Duration::from_secs(s);
        let error = "\u{1b}[2m2026-11-14T17:56:51.466700Z\u{1b}[0m \u{1b}[31mERROR\u{1b}[0m \u{1b}[2marroyo_storage\u{1b}[0m\u{1b}[2m:\u{1b}[0m Error: Generic GCS error … Retrying...";
        let log = format!("2026-11-14T17:55:20.000000Z  INFO arroyo: starting\n{error}\n");
        let then = 1_794_679_011;
        assert!(retrying(&log, at(then + 5)));
        assert!(retrying(&log, at(then + 60)));
        // An error long past, or one an info line followed: it got past it.
        assert!(!retrying(&log, at(then + 61)));
        let past = format!("{log}2026-11-14T17:56:52.000000Z  INFO arroyo: Pipeline running...\n");
        assert!(!retrying(&past, at(then + 5)));
        // A log of nothing, or of lines with no time: no sign of it.
        assert!(!retrying("", at(then)));
        assert!(!retrying("ERROR something", at(then)));
    }

    #[test]
    fn sockets() {
        assert_eq!(
            socket_of("host='/lake/postgres/run' port=5432 user=metalake").as_deref(),
            Some("/lake/postgres/run")
        );
        assert_eq!(socket_of(r"host='/a b/it\'s' port=1").as_deref(), Some("/a b/it's"));
        assert_eq!(socket_of("host=/run/pg port=1").as_deref(), Some("/run/pg"));
        assert_eq!(socket_of("host=127.0.0.1 port=1"), None);
        assert_eq!(socket_of("postgresql://u@db/x"), None);
    }

    #[test]
    fn names_by_lake() {
        assert_ne!(
            container("t", "s3://a/_pipelines/t/state"),
            container("t", "s3://b/_pipelines/t/state")
        );
        assert_eq!(container("t", "x"), container("t", "x"));
        assert!(container("totals", "x").starts_with("metalake-pipeline-totals-"));
        assert_eq!(fnv(""), 0xcbf29ce484222325, "the same everywhere");
    }

    #[test]
    fn run_arguments() {
        let home = PathBuf::from("/h");
        let launch = Launch {
            name: "totals",
            query: "q",
            parallelism: 2,
            state: "s3://l/_pipelines/totals/state",
            env: vec![],
            home: &home,
            warehouse: None,
            own_postgres: false,
            google: false,
        };
        assert_eq!(
            arguments(&launch, "/pipeline/query.sql"),
            [
                "run",
                "--name",
                "totals",
                "--parallelism",
                "2",
                "--state-dir",
                "s3://l/_pipelines/totals/state",
                "/pipeline/query.sql"
            ]
        );
    }
}
