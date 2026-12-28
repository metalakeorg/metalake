use std::ffi::OsString;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant};

use metalake::environment;
use metalake_errors::{
    BinaryNotFound, Cause, HomeDirectoryNotFound, IcebergServerNotStopped, IcebergServerStartFailed,
    InternalErrorClient,
};
use serde::{Deserialize, Serialize};

use crate::hash::fnv;
use crate::{Error, Result};

const STARTING: Duration = Duration::from_secs(20);
const STOPPING: Duration = Duration::from_secs(30);
const PROBE: Duration = Duration::from_secs(2);
const TAIL: usize = 20;

static LAUNCHER: OnceLock<Vec<OsString>> = OnceLock::new();

pub const METALAKE_BIN: &str = "METALAKE_BIN";

pub fn set_launcher(command: Vec<OsString>) {
    let _ = LAUNCHER.set(command);
}

fn launcher() -> Result<Vec<OsString>> {
    if let Some(command) = LAUNCHER.get() {
        return Ok(command.clone());
    }
    let found = resolve(std::env::var_os(METALAKE_BIN), std::env::var_os("PATH"));
    found
        .map(|path| vec![path.into_os_string()])
        .ok_or_else(|| Error::new(BinaryNotFound::new("metalake").variable(METALAKE_BIN)))
}

fn resolve(bin: Option<OsString>, path: Option<OsString>) -> Option<PathBuf> {
    if let Some(bin) = bin.filter(|bin| !bin.is_empty()) {
        return std::path::absolute(PathBuf::from(bin)).ok();
    }
    let name = format!("metalake{}", std::env::consts::EXE_SUFFIX);
    std::env::split_paths(&path?)
        .map(|directory| directory.join(&name))
        .find(|candidate| runnable(candidate))
        .and_then(|found| std::path::absolute(found).ok())
}

fn runnable(candidate: &Path) -> bool {
    let Ok(metadata) = fs::metadata(candidate) else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    metadata.is_file()
}

pub(crate) fn key(identity: &str, schema: &str) -> String {
    format!("{:016x}", fnv(&format!("{identity}\0{schema}")))
}

pub const PORTS: std::ops::Range<u16> = 18100..19000;

pub fn preferred_port(identity: &str, schema: &str) -> u16 {
    port_in(PORTS, identity, schema)
}

pub const UI_PORTS: std::ops::Range<u16> = 19100..20000;

pub(crate) fn port_in(ports: std::ops::Range<u16>, identity: &str, schema: &str) -> u16 {
    let count = u64::from(ports.end - ports.start);
    ports.start + (fnv(&format!("{identity}\0{schema}")) % count) as u16
}

struct Files {
    runtime: PathBuf,
    lock: PathBuf,
    log: PathBuf,
    token: PathBuf,
}

impl Files {
    fn of(key: &str) -> Result<Self> {
        let dir = directory()?;
        Ok(Self {
            runtime: dir.join(format!("{key}.json")),
            lock: dir.join(format!("{key}.lock")),
            log: dir.join(format!("{key}.log")),
            token: dir.join(format!("{key}.token")),
        })
    }

    fn locked(&self) -> Result<fs::File> {
        if let Some(dir) = self.lock.parent() {
            fs::create_dir_all(dir).map_err(|e| {
                metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
                    metalake_errors::Cause::of(e),
                ))
            })?;
        }
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&self.lock)
            .map_err(|e| {
                metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
                    metalake_errors::Cause::of(e),
                ))
            })?;
        file.lock().map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?;
        Ok(file)
    }

    fn tail(&self) -> String {
        let text = fs::read_to_string(&self.log).unwrap_or_default();
        let lines: Vec<&str> = text.lines().collect();
        lines[lines.len().saturating_sub(TAIL)..].join("\n")
    }
}

fn request(port: u16, method: &str, path: &str, bearer: Option<&str>) -> Option<u16> {
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    let mut stream = TcpStream::connect_timeout(&address, PROBE).ok()?;
    stream.set_read_timeout(Some(PROBE)).ok()?;
    stream.set_write_timeout(Some(PROBE)).ok()?;
    let authorization = bearer
        .map(|token| format!("Authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    let message = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{authorization}Content-Length: 0\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(message.as_bytes()).ok()?;
    let mut head = Vec::with_capacity(64);
    let mut piece = [0u8; 64];
    while !head.windows(2).any(|w| {
        w == b"
"
    }) && head.len() < 256
    {
        let read = stream.read(&mut piece).ok()?;
        if read == 0 {
            break;
        }
        head.extend_from_slice(&piece[..read]);
    }
    let line = String::from_utf8_lossy(&head);
    line.split_whitespace().nth(1)?.parse().ok()
}

fn answers(port: u16) -> bool {
    request(port, "GET", "/v1/config", None) == Some(200)
}

fn shut(runtime: &Runtime, path: &Path) -> Result<()> {
    request(runtime.port, "POST", "/metalake/shutdown", Some(&runtime.token));
    let since = Instant::now();
    let still = || Runtime::read(path).is_some_and(|on_file| on_file.start == runtime.start);
    while still() {
        if since.elapsed() > STOPPING {
            if answers(runtime.port) {
                return Err(Error::new(IcebergServerNotStopped::new(
                    runtime.url.to_string(),
                    runtime.url.to_string(),
                )));
            }
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    Ok(())
}

pub(crate) fn ensure(identity: &str, postgres: &str, schema: &str, auth: &str) -> Result<Runtime> {
    let files = Files::of(&key(identity, schema))?;
    let _turn = files.locked()?;
    if let Some(running) = Runtime::read(&files.runtime) {
        if answers(running.port) {
            if running.version == VERSION && running.auth == auth {
                return Ok(running);
            }
            shut(&running, &files.runtime)?;
        }
        let _ = fs::remove_file(&files.runtime);
    }
    let token = lake_token(&files.token)?;
    start(&files, postgres, schema, auth, preferred_port(identity, schema), &token)
}

fn lake_token(path: &Path) -> Result<String> {
    if let Ok(held) = fs::read_to_string(path)
        && !held.trim().is_empty()
    {
        return Ok(held.trim().to_string());
    }
    let token = format!("{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple());
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?;
    }
    let partial = path.with_extension("partial");
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&partial).map_err(|e| {
        metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
            metalake_errors::Cause::of(e),
        ))
    })?;
    file.write_all(token.as_bytes()).map_err(|e| {
        metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
            metalake_errors::Cause::of(e),
        ))
    })?;
    file.sync_all().map_err(|e| {
        metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
            metalake_errors::Cause::of(e),
        ))
    })?;
    drop(file);
    fs::rename(&partial, path).map_err(|e| {
        metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
            metalake_errors::Cause::of(e),
        ))
    })?;
    Ok(token)
}

pub const START: &str = "METALAKE_ICEBERG_START";

fn start(files: &Files, postgres: &str, schema: &str, auth: &str, port: u16, token: &str) -> Result<Runtime> {
    let started = uuid::Uuid::new_v4().simple().to_string();
    let command = launcher()?;
    let (program, prefix) = command
        .split_first()
        .ok_or_else(|| Error::new(InternalErrorClient::empty_launch_command()))?;
    let log = fs::File::create(&files.log).map_err(|e| {
        metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
            metalake_errors::Cause::of(e),
        ))
    })?;
    let mut serve = Command::new(program);
    serve
        .args(prefix)
        .args([
            "iceberg",
            "serve",
            "--listen",
            &format!("127.0.0.1:{port}"),
            "--or-any-port",
            "--runtime-file",
        ])
        .arg(&files.runtime)
        .env(environment::POSTGRES, postgres)
        .env(environment::SCHEMA, schema)
        .env(environment::POSTGRES_AUTH, auth)
        .env(SHUTDOWN_TOKEN, token)
        .env(START, &started)
        .current_dir(directory()?)
        .stdin(Stdio::null())
        .stdout(log.try_clone().map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?)
        .stderr(log);
    #[cfg(unix)]
    std::os::unix::process::CommandExt::process_group(&mut serve, 0);
    #[cfg(windows)]
    {
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        std::os::windows::process::CommandExt::creation_flags(&mut serve, DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
    }
    let spawned = {
        let _held = StdHandlesKept::now();
        serve.spawn()
    };
    let mut child = spawned.map_err(|e| {
        Error::new(
            IcebergServerStartFailed::new(Cause::of(e))
                .log(files.log.display().to_string())
                .spawn_failed(),
        )
    })?;
    let since = Instant::now();
    loop {
        if let Some(runtime) = Runtime::read(&files.runtime)
            && runtime.start == started
            && answers(runtime.port)
        {
            thread::spawn(move || {
                let _ = child.wait();
            });
            return Ok(runtime);
        }
        if let Some(exit) = child.try_wait().map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })? {
            return Err(Error::new(
                IcebergServerStartFailed::new(metalake_errors::Cause::foreign(files.tail().to_string()))
                    .exit_code(i64::from(exit.code().unwrap_or(-1)))
                    .log(files.log.display().to_string())
                    .exited(),
            ));
        }
        if since.elapsed() > STARTING {
            let _ = child.kill();
            return Err(Error::new(
                IcebergServerStartFailed::new(metalake_errors::Cause::foreign(files.tail().to_string()))
                    .log(files.log.display().to_string())
                    .wait(STARTING)
                    .timeout(),
            ));
        }
        thread::sleep(Duration::from_millis(100));
    }
}

struct StdHandlesKept {
    #[cfg(windows)]
    handles: Vec<windows_sys::Win32::Foundation::HANDLE>,
}

impl StdHandlesKept {
    fn now() -> Self {
        #[cfg(windows)]
        {
            use windows_sys::Win32::Foundation::{HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE, SetHandleInformation};
            use windows_sys::Win32::System::Console::{
                GetStdHandle, STD_ERROR_HANDLE, STD_INPUT_HANDLE, STD_OUTPUT_HANDLE,
            };
            let mut handles = Vec::new();
            for which in [STD_INPUT_HANDLE, STD_OUTPUT_HANDLE, STD_ERROR_HANDLE] {
                let handle = unsafe { GetStdHandle(which) };
                if !handle.is_null()
                    && handle != INVALID_HANDLE_VALUE
                    && unsafe { SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0) } != 0
                {
                    handles.push(handle);
                }
            }
            Self { handles }
        }
        #[cfg(not(windows))]
        Self {}
    }
}

impl Drop for StdHandlesKept {
    fn drop(&mut self) {
        #[cfg(windows)]
        for &handle in &self.handles {
            use windows_sys::Win32::Foundation::{HANDLE_FLAG_INHERIT, SetHandleInformation};
            unsafe { SetHandleInformation(handle, HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT) };
        }
    }
}

pub fn stop(identity: &str, schema: &str) -> Result<bool> {
    let files = Files::of(&key(identity, schema))?;
    if !files.lock.exists() {
        return Ok(false);
    }
    let _turn = files.locked()?;
    let Some(running) = Runtime::read(&files.runtime) else {
        return Ok(false);
    };
    let ran = answers(running.port);
    if ran {
        shut(&running, &files.runtime)?;
    }
    remove_if_mine(&files.runtime, running.pid);
    Ok(ran)
}

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub const SHUTDOWN_TOKEN: &str = "METALAKE_ICEBERG_TOKEN";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Runtime {
    pub url: String,
    pub port: u16,
    pub pid: u32,
    pub version: String,
    pub token: String,
    #[serde(default)]
    pub start: String,
    #[serde(default = "password")]
    pub auth: String,
}

fn password() -> String {
    "password".into()
}

impl Runtime {
    pub fn write(&self, path: &Path) -> Result<()> {
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir).map_err(|e| {
                metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
                    metalake_errors::Cause::of(e),
                ))
            })?;
        }
        let partial = path.with_extension("partial");
        let mut options = fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = options.open(&partial).map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?;
        file.write_all(
            &serde_json::to_vec_pretty(self)
                .map_err(|_| Error::new(InternalErrorClient::state_file_serialize_failed()))?,
        )
        .map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?;
        file.sync_all().map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?;
        drop(file);
        fs::rename(&partial, path).map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::IcebergServerStartFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?;
        Ok(())
    }

    pub fn read(path: &Path) -> Option<Self> {
        let bytes = fs::read(path).ok()?;
        serde_json::from_slice(&bytes).ok()
    }
}

pub fn remove_if_mine(path: &Path, pid: u32) {
    if Runtime::read(path).is_some_and(|runtime| runtime.pid == pid) {
        let _ = fs::remove_file(path);
    }
}

pub fn directory() -> Result<PathBuf> {
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .ok_or_else(|| Error::new(HomeDirectoryNotFound::new("HOME")))?;
    Ok(PathBuf::from(home).join(".metalake").join("iceberg"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_file_round_trip() {
        let dir = std::env::temp_dir().join(format!("metalake-server-{}", uuid::Uuid::new_v4().simple()));
        let path = dir.join("lake.json");
        assert_eq!(Runtime::read(&path), None);
        let runtime = Runtime {
            url: "http://127.0.0.1:1234".into(),
            port: 1234,
            pid: 42,
            version: VERSION.into(),
            token: "t".into(),
            start: "s".into(),
            auth: "password".into(),
        };
        runtime.write(&path).unwrap();
        assert_eq!(Runtime::read(&path), Some(runtime.clone()));
        assert!(!path.with_extension("partial").exists());

        remove_if_mine(&path, 7);
        assert!(path.exists(), "another server's file stays");
        remove_if_mine(&path, 42);
        assert!(!path.exists());

        fs::write(&path, "not json").unwrap();
        assert_eq!(Runtime::read(&path), None, "a file that does not read is no server");
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn lake_token_kept() {
        let dir = std::env::temp_dir().join(format!("metalake-token-{}", uuid::Uuid::new_v4().simple()));
        let path = dir.join("lake.token");
        let first = lake_token(&path).unwrap();
        assert_eq!(first.len(), 64, "{first}");
        assert_eq!(lake_token(&path).unwrap(), first, "the same at each start");
        assert_ne!(
            lake_token(&dir.join("other.token")).unwrap(),
            first,
            "each lake its own"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "readable by this user alone");
        }
        assert!(!path.with_extension("partial").exists());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn launcher_resolution() {
        let directory = std::env::temp_dir().join(format!("metalake-bin-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir_all(&directory).unwrap();
        let name = format!("metalake{}", std::env::consts::EXE_SUFFIX);
        let path = std::env::join_paths([directory.join("empty"), directory.clone()]).unwrap();

        assert_eq!(resolve(None, Some(path.clone())), None, "no metalake there");
        fs::write(directory.join(&name), b"").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let file = directory.join(&name);
            fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
            assert_eq!(
                resolve(None, Some(path.clone())),
                None,
                "one that cannot be run is passed over"
            );
            fs::set_permissions(&file, fs::Permissions::from_mode(0o755)).unwrap();
        }
        assert_eq!(
            resolve(None, Some(path.clone())),
            Some(directory.join(&name)),
            "the first on the PATH"
        );
        let named = std::path::absolute("/opt/metalake").unwrap();
        assert_eq!(
            resolve(Some(named.clone().into_os_string()), Some(path)),
            Some(named),
            "METALAKE_BIN first"
        );
        let relative = resolve(Some("bin/metalake".into()), None).unwrap();
        assert!(
            relative.is_absolute(),
            "a relative one is made absolute: {}",
            relative.display()
        );
        assert_eq!(relative, std::env::current_dir().unwrap().join("bin/metalake"));
        assert_eq!(resolve(Some("".into()), None), None);
        fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn preferred_port_by_lake() {
        let one = preferred_port("local:/home/a/lake", "metalake");
        assert!(PORTS.contains(&one));
        assert_eq!(
            one,
            preferred_port("local:/home/a/lake", "metalake"),
            "the same each time"
        );
        let ports: std::collections::HashSet<_> = (0..50)
            .map(|i| preferred_port(&format!("local:/lake{i}"), "metalake"))
            .collect();
        assert!(ports.len() > 40, "lakes spread over the range: {}", ports.len());
        let ui = port_in(UI_PORTS, "local:/home/a/lake", "metalake");
        assert!(UI_PORTS.contains(&ui) && !PORTS.contains(&ui), "{ui}");
    }

    #[test]
    fn key_by_identity_and_schema() {
        let one = key("catalog:host=db user=u dbname=x", "lake");
        assert_eq!(one, key("catalog:host=db user=u dbname=x", "lake"));
        assert_ne!(
            one,
            key("catalog:host=db user=u dbname=x", "other"),
            "a schema is a lake"
        );
        assert_ne!(one, key("catalog:host=db2 user=u dbname=x", "lake"));
        assert_eq!(one.len(), 16);
    }

    #[test]
    fn probe_closed_port() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        assert!(!answers(port), "nothing listens there now");
    }

    #[test]
    fn probe_status() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let served = thread::spawn(move || {
            for status in ["200 OK", "404 Not Found"] {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = [0u8; 256];
                let _ = stream.read(&mut request).unwrap();
                write!(stream, "HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n").unwrap();
            }
        });
        assert!(answers(port), "a status line sent in pieces");
        assert!(!answers(port), "another status is not Iceberg's config");
        served.join().unwrap();
    }
}
