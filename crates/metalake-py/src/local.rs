use std::ffi::OsString;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Mutex, OnceLock};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::reader::StreamReader;
use metalake_client::{LocalFailure, how_it_ended};

const WORKER: &str = "metalake._worker";
const WORKER_VAR: &str = "METALAKE_LOCAL_WORKER";

static PYTHON: OnceLock<OsString> = OnceLock::new();
static RUNNING: Mutex<Option<Worker>> = Mutex::new(None);

pub fn set_python(python: OsString) {
    let _ = PYTHON.set(python);
}

struct Worker {
    module: String,
    child: Child,
    requests: ChildStdin,
    answers: BufReader<ChildStdout>,
}

impl Worker {
    fn start(module: &str) -> Result<Worker, LocalFailure> {
        let python = PYTHON.get().ok_or(LocalFailure::NoPython)?;
        let mut child = Command::new(python)
            .args(["-m", module])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(|e| LocalFailure::NotStarted(e.to_string()))?;
        let requests = child.stdin.take().expect("piped");
        let answers = BufReader::new(child.stdout.take().expect("piped"));
        Ok(Worker {
            module: module.to_string(),
            child,
            requests,
            answers,
        })
    }

    fn run(&mut self, engine: &str, setup: &[String], sql: &str) -> Result<Answer, std::io::Error> {
        let request = serde_json::json!({ "engine": engine, "setup": setup, "sql": sql });
        self.requests.write_all(format!("{request}\n").as_bytes())?;
        self.requests.flush()?;
        let mut header = String::new();
        if self.answers.read_line(&mut header)? == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        let header: serde_json::Value =
            serde_json::from_str(&header).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        if let Some(kind) = header.get("error").and_then(|k| k.as_str()) {
            if kind == "condition" {
                let raw = metalake_errors::Raw {
                    name: header
                        .get("condition")
                        .and_then(|c| c.as_str())
                        .unwrap_or_default()
                        .to_string(),
                    params: header
                        .get("params")
                        .and_then(|p| p.as_object())
                        .map(|p| {
                            p.iter()
                                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_string()))
                                .collect()
                        })
                        .unwrap_or_default(),
                };
                let condition = metalake_errors::Error::decode(&raw)
                    .unwrap_or_else(|_| metalake_errors_transport::codec::entrada::unknown(&raw));
                return Ok(Answer::Refused(LocalFailure::Raised(
                    metalake_errors_transport::report::Report::new(condition),
                )));
            }
            let message = header
                .get("message")
                .and_then(|m| m.as_str())
                .unwrap_or_default()
                .to_string();
            return Ok(Answer::Refused(if kind == "missing" {
                LocalFailure::Missing(message)
            } else {
                LocalFailure::Failed(message)
            }));
        }
        let reader = StreamReader::try_new(&mut self.answers, None).map_err(std::io::Error::other)?;
        let schema = reader.schema();
        let batches = reader
            .collect::<Result<Vec<RecordBatch>, _>>()
            .map_err(std::io::Error::other)?;
        Ok(Answer::Rows(schema, batches))
    }

    fn ended(mut self) -> String {
        drop(self.requests);
        for _ in 0..50 {
            if let Ok(Some(status)) = self.child.try_wait() {
                return how_it_ended(status);
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let _ = self.child.kill();
        match self.child.wait() {
            Ok(status) => how_it_ended(status),
            Err(e) => e.to_string(),
        }
    }
}

enum Answer {
    Rows(SchemaRef, Vec<RecordBatch>),
    Refused(LocalFailure),
}

pub fn run(engine: &str, setup: &[String], sql: &str) -> Result<(SchemaRef, Vec<RecordBatch>), LocalFailure> {
    let module = std::env::var(WORKER_VAR).unwrap_or_else(|_| WORKER.to_string());
    let mut running = RUNNING.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if running
        .as_mut()
        .is_some_and(|worker| worker.module != module || !matches!(worker.child.try_wait(), Ok(None)))
    {
        let _ = running.take().map(Worker::ended);
    }
    if running.is_none() {
        *running = Some(Worker::start(&module)?);
    }
    let worker = running.as_mut().expect("started");
    match worker.run(engine, setup, sql) {
        Ok(Answer::Rows(schema, batches)) => Ok((schema, batches)),
        Ok(Answer::Refused(failure)) => Err(failure),
        Err(_) => Err(LocalFailure::Stopped(running.take().expect("running").ended())),
    }
}
