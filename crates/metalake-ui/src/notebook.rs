use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::sync::Mutex;

use metalake_errors::{Cause, NotebookStartFailed};
use metalake_errors_transport::report::Report;

use crate::token::Token;

pub const PYTHON: &str = "METALAKE_PYTHON";

pub const EXTRA: &str = r#""metalake[notebook]""#;

pub const PREFIX: &str = "/jupyter/";

pub const KERNEL: &str = "metalake";
const KERNEL_SHOWN: &str = "MetaLake";

pub const SELECTOR: &str = "@metalake/jupyterlab-ref";

pub const LAKE: &str = "METALAKE_NOTEBOOK_LAKE";

pub(crate) const STARTUP: &str = r#"# MetaLake's kernel: `lake` is the lake `metalake ui` serves, on `main` until `lake.on("ref")`.
def _metalake_lake():
    import os

    class Unreachable:
        def __init__(self, why):
            self._why = why

        def __getattr__(self, name):
            raise RuntimeError(f"no lake: {self._why}")

        def __repr__(self):
            return f"<no lake: {self._why}>"

    try:
        import metalake
    except ImportError as e:
        return Unreachable(f"metalake is not installed in this Python ({e})")
    try:
        return metalake.connect(os.environ.get("METALAKE_NOTEBOOK_LAKE") or None)
    except Exception as e:
        return Unreachable(f"the lake could not be reached ({e})")


lake = _metalake_lake()
del _metalake_lake
"#;

static RUNS: AtomicU32 = AtomicU32::new(0);

const LOOK: Duration = Duration::from_secs(20);

const START: Duration = Duration::from_secs(90);

const END: Duration = Duration::from_secs(10);

const LAUNCH: &str = r#"
import os, sys, threading, time
def watch(pid):
    if os.name == "nt":
        import ctypes
        kernel32 = ctypes.windll.kernel32
        handle = kernel32.OpenProcess(0x00100000, False, pid)
        if handle:
            kernel32.WaitForSingleObject(handle, 0xFFFFFFFF)
    else:
        while True:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            except PermissionError:
                pass
            time.sleep(1)
    os._exit(0)
threading.Thread(target=watch, args=(int(os.environ["METALAKE_UI_PID"]),), daemon=True).start()
from jupyterlab.labapp import main
sys.argv = ["jupyter-lab", *sys.argv[1:]]
sys.exit(main())
"#;

#[derive(Debug, Default)]
pub struct Notebook {
    python: Option<PathBuf>,
    root: Option<PathBuf>,
    lake: Option<PathBuf>,
    running: Mutex<Option<Jupyter>>,
    ending: AtomicBool,
    watched: Option<u32>,
    #[cfg(test)]
    found: Option<bool>,
    #[cfg(test)]
    reaching: Option<u16>,
}

#[derive(Debug)]
struct Jupyter {
    child: Child,
    port: u16,
    token: Token,
    dir: PathBuf,
}

impl Notebook {
    pub fn from_environment() -> Self {
        let python = std::env::var_os(PYTHON).filter(|p| !p.is_empty()).map(PathBuf::from);
        Self::with_python(python)
    }

    pub fn with_python(python: Option<PathBuf>) -> Self {
        Self {
            python,
            ..Self::default()
        }
    }

    pub fn keeping(mut self, root: PathBuf) -> Self {
        self.root = Some(root);
        self
    }

    pub fn on_lake(mut self, directory: PathBuf) -> Self {
        self.lake = Some(directory);
        self
    }

    #[cfg(test)]
    pub(crate) fn answering(python: bool, found: bool) -> Self {
        Self {
            python: python.then(|| PathBuf::from("python")),
            found: Some(found),
            ..Self::default()
        }
    }

    pub fn python(&self) -> Option<&PathBuf> {
        self.python.as_ref()
    }

    pub fn root(&self) -> PathBuf {
        self.root
            .clone()
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")))
    }

    pub fn install(&self) -> String {
        match &self.python {
            Some(python) => format!(r#""{}" -m pip install {EXTRA}"#, python.display()),
            None => format!("pip install {EXTRA}"),
        }
    }

    pub async fn jupyterlab(&self) -> bool {
        #[cfg(test)]
        if let Some(found) = self.found {
            return found;
        }
        let Some(python) = &self.python else {
            return false;
        };
        let look = Command::new(python)
            .args(["-c", "import jupyterlab, jupyter_server, ipykernel"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .status();
        matches!(tokio::time::timeout(LOOK, look).await, Ok(Ok(status)) if status.success())
    }

    pub async fn running(&self) -> bool {
        let mut running = self.running.lock().await;
        if running.as_mut().is_some_and(Jupyter::ended)
            && let Some(gone) = running.take()
        {
            gone.forget();
        }
        running.is_some()
    }

    pub async fn start(&self) -> Result<(), Report> {
        let python = self
            .python
            .clone()
            .ok_or_else(|| Report::new(NotebookStartFailed::new().python_not_found()))?;
        let mut running = self.running.lock().await;
        if running.as_mut().is_some_and(Jupyter::ended)
            && let Some(gone) = running.take()
        {
            gone.forget();
        }
        if running.is_none() {
            let watched = self.watched.unwrap_or_else(std::process::id);
            let lake = self.lake.as_deref();
            *running = Some(Jupyter::start(&python, &self.root(), lake, watched, &self.ending).await?);
        }
        Ok(())
    }

    pub async fn stop(&self) {
        self.ending.store(true, Ordering::Relaxed);
        let jupyter = self.running.lock().await.take();
        if let Some(jupyter) = jupyter {
            jupyter.stop().await;
        }
    }

    pub(crate) async fn reach(&self) -> Option<(u16, String)> {
        #[cfg(test)]
        if let Some(port) = self.reaching {
            return Some((port, "test".to_owned()));
        }
        let running = self.running.lock().await;
        running.as_ref().map(|j| (j.port, j.token.as_str().to_owned()))
    }

    pub async fn open(&self) -> Option<String> {
        let (_, token) = self.reach().await?;
        Some(format!("{PREFIX}lab?token={token}"))
    }

    #[cfg(test)]
    pub(crate) fn reaching(mut self, port: u16) -> Self {
        self.reaching = Some(port);
        self
    }

    #[cfg(test)]
    pub(crate) fn watching(mut self, pid: u32) -> Self {
        self.watched = Some(pid);
        self
    }

    #[cfg(test)]
    pub(crate) async fn abandon(&self) -> Option<u16> {
        let jupyter = self.running.lock().await.take()?;
        let port = jupyter.port;
        let _ = std::fs::remove_dir_all(&jupyter.dir);
        std::mem::forget(jupyter.child);
        Some(port)
    }
}

impl Jupyter {
    async fn start(
        python: &Path,
        root: &Path,
        lake: Option<&Path>,
        watched: u32,
        ending: &AtomicBool,
    ) -> Result<Self, Report> {
        let failed = |e: &dyn std::fmt::Display, path: Option<&Path>| {
            let failed = NotebookStartFailed::new().cause(Cause::foreign(e.to_string()));
            Report::new(match path {
                Some(path) => failed.path(path.display().to_string()),
                None => failed,
            })
        };
        let token = Token::generate().map_err(|e| failed(&e, None))?;
        let dir = crate::browser::directory()?.join(format!(
            "jupyter-{}-{}",
            std::process::id(),
            RUNS.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        private(&dir).map_err(|e| failed(&e, Some(&dir)))?;
        for sub in ["runtime", "config", "settings", "workspaces"] {
            std::fs::create_dir_all(dir.join(sub)).map_err(|e| failed(&e, Some(&dir)))?;
        }
        std::fs::create_dir_all(root).map_err(|e| failed(&e, Some(root)))?;
        let notification = dir.join("settings").join("@jupyterlab").join("apputils-extension");
        std::fs::create_dir_all(&notification).map_err(|e| failed(&e, None))?;
        std::fs::write(
            notification.join("notification.jupyterlab-settings"),
            r#"{"fetchNews": "false"}"#,
        )
        .map_err(|e| failed(&e, None))?;
        kernel(&dir, python, lake).map_err(|e| failed(&e, Some(&dir)))?;
        let log = std::fs::File::create(dir.join("jupyter.log")).map_err(|e| failed(&e, None))?;
        let child = Command::new(python)
            .arg("-c")
            .arg(LAUNCH)
            .arg("--no-browser")
            .arg("--ServerApp.ip=127.0.0.1")
            .arg("--ServerApp.port=0")
            .arg(format!("--ServerApp.base_url={PREFIX}"))
            .arg(format!("--ServerApp.root_dir={}", root.display()))
            .arg("--ServerApp.terminals_enabled=False")
            .arg("--LabApp.extension_manager=readonly")
            .arg("--LabApp.news_url=None")
            .arg("--LabApp.check_for_updates_class=jupyterlab.NeverCheckForUpdate")
            .arg(format!("--KernelSpecManager.allowed_kernelspecs={KERNEL}"))
            .arg(format!("--MultiKernelManager.default_kernel_name={KERNEL}"))
            .env("METALAKE_UI_PID", watched.to_string())
            .env("JUPYTER_TOKEN", token.as_str())
            .env("JUPYTER_RUNTIME_DIR", dir.join("runtime"))
            .env("JUPYTER_CONFIG_DIR", dir.join("config"))
            .env("JUPYTERLAB_SETTINGS_DIR", dir.join("settings"))
            .env("JUPYTERLAB_WORKSPACES_DIR", dir.join("workspaces"))
            .env("JUPYTER_PATH", dir.join("data"))
            .stdin(Stdio::null())
            .stdout(log.try_clone().map_err(|e| failed(&e, None))?)
            .stderr(log)
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| {
                Report::new(
                    NotebookStartFailed::new()
                        .path(python.display().to_string())
                        .cause(Cause::of(e))
                        .spawn_failed(),
                )
            })?;
        let mut jupyter = Self {
            child,
            port: 0,
            token,
            dir,
        };
        match jupyter.ready(ending).await {
            Ok(port) => {
                jupyter.port = port;
                Ok(jupyter)
            }
            Err(e) => {
                let said = jupyter.said();
                jupyter.stop().await;
                let said = said.trim();
                Err(Report::new(if said.is_empty() {
                    *e
                } else {
                    e.cause(Cause::foreign(said.to_string()))
                }))
            }
        }
    }

    fn ended(&mut self) -> bool {
        !matches!(self.child.try_wait(), Ok(None))
    }

    async fn ready(&mut self, ending: &AtomicBool) -> Result<u16, Box<NotebookStartFailed>> {
        let start = Instant::now();
        while start.elapsed() < START {
            if ending.load(Ordering::Relaxed) {
                return Err(Box::new(NotebookStartFailed::new().ui_ending()));
            }
            if let Ok(Some(status)) = self.child.try_wait() {
                let ended = NotebookStartFailed::new();
                return Err(Box::new(match status.code() {
                    Some(code) => ended.exit_code(code).exited(),
                    None => ended.exited(),
                }));
            }
            if let Some(port) = self.written_port()
                && asked(port, "GET", "api/status", self.token.as_str()).await == Some(200)
            {
                return Ok(port);
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Err(Box::new(NotebookStartFailed::new().wait(START).timeout()))
    }

    fn written_port(&self) -> Option<u16> {
        let files = std::fs::read_dir(self.dir.join("runtime")).ok()?;
        files.flatten().find_map(|file| {
            let name = file.file_name();
            let name = name.to_string_lossy();
            if !(name.starts_with("jpserver-") && name.ends_with(".json")) {
                return None;
            }
            let text = std::fs::read_to_string(file.path()).ok()?;
            let written: serde_json::Value = serde_json::from_str(&text).ok()?;
            u16::try_from(written["port"].as_u64()?).ok()
        })
    }

    fn said(&self) -> String {
        let log = std::fs::read_to_string(self.dir.join("jupyter.log")).unwrap_or_default();
        let lines: Vec<&str> = log.lines().rev().take(8).collect();
        if lines.is_empty() {
            String::new()
        } else {
            format!("\n{}", lines.into_iter().rev().collect::<Vec<_>>().join("\n"))
        }
    }

    async fn stop(mut self) {
        if self.port != 0 {
            let _ = asked(self.port, "POST", "api/shutdown", self.token.as_str()).await;
        }
        if tokio::time::timeout(END, self.child.wait()).await.is_err() {
            let _ = self.child.kill().await;
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }

    fn forget(self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

pub(crate) fn kernel(dir: &Path, python: &Path, lake: Option<&Path>) -> std::io::Result<()> {
    let extension = dir.join("data").join("labextensions").join(SELECTOR);
    for path in <crate::assets::Selector as rust_embed::RustEmbed>::iter() {
        let file = <crate::assets::Selector as rust_embed::RustEmbed>::get(&path).expect("an embedded file");
        let to = extension.join(path.as_ref());
        std::fs::create_dir_all(to.parent().expect("a file's directory"))?;
        std::fs::write(to, &file.data)?;
    }
    let ipython = dir.join("ipython");
    let startup = ipython.join("profile_default").join("startup");
    std::fs::create_dir_all(&startup)?;
    std::fs::write(startup.join("00-metalake.py"), STARTUP)?;
    let mut env = serde_json::Map::new();
    env.insert("IPYTHONDIR".into(), ipython.display().to_string().into());
    if let Some(lake) = lake {
        env.insert(LAKE.into(), lake.display().to_string().into());
    }
    let spec = serde_json::json!({
        "argv": [python.display().to_string(), "-m", "ipykernel_launcher", "-f", "{connection_file}"],
        "display_name": KERNEL_SHOWN,
        "language": "python",
        "env": env,
        "metadata": {"debugger": true},
    });
    let specs = dir.join("data").join("kernels").join(KERNEL);
    std::fs::create_dir_all(&specs)?;
    std::fs::write(specs.join("kernel.json"), serde_json::to_vec_pretty(&spec)?)
}

fn private(dir: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)?;
    #[cfg(unix)]
    std::fs::set_permissions(dir, std::os::unix::fs::PermissionsExt::from_mode(0o700))?;
    Ok(())
}

pub(crate) async fn asked(port: u16, method: &str, path: &str, token: &str) -> Option<u16> {
    fetched(port, method, path, token, false)
        .await
        .map(|(status, _)| status)
}

pub(crate) async fn fetched(port: u16, method: &str, path: &str, token: &str, whole: bool) -> Option<(u16, String)> {
    let ask = async {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.ok()?;
        let request = format!(
            "{method} {PREFIX}{path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: token {token}\r\n\
             Content-Length: 0\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await.ok()?;
        let mut answer = Vec::new();
        if whole {
            stream.read_to_end(&mut answer).await.ok()?;
        } else {
            let mut head = [0u8; 16];
            let read = stream.read(&mut head).await.ok()?;
            answer.extend_from_slice(&head[..read]);
        }
        let text = String::from_utf8_lossy(&answer).into_owned();
        let status = text.split_whitespace().nth(1)?.parse().ok()?;
        Some((status, text))
    };
    tokio::time::timeout(Duration::from_secs(5), ask).await.ok().flatten()
}
