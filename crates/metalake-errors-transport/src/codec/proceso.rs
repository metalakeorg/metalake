use std::io;

use crate::codec::Undecoded;
use crate::codec::entrada::{Inbound, Value, build, decide, unforeseen};
use crate::generado::{motor_local, postgres_local};

#[derive(Debug)]
pub enum Run<'a> {
    Unstarted(&'a io::Error),
    Failed { code: Option<i32>, stderr: &'a str },
}

pub fn decode(run: &Run<'_>) -> Result<Inbound, Undecoded> {
    let (cause, launch, exit) = match run {
        Run::Unstarted(error) => (error.to_string(), true, None),
        Run::Failed { code, stderr } => (stderr.trim().to_owned(), false, Some(code.map_or(-1, i64::from))),
    };
    let target = decide(&postgres_local::MATCH, |slot| match slot {
        "lanzamiento" if launch => Some(Value::Text(&cause)),
        "estado-de-salida" => exit.map(Value::Integer),
        _ => None,
    })
    .ok_or_else(|| unforeseen("postgres-local"))?;
    build(target, &[("cause", cause.clone())])
}

pub fn engine(run: &Run<'_>, engine: &str) -> Result<Inbound, Undecoded> {
    let (cause, exit) = match run {
        Run::Unstarted(error) => (error.to_string(), None),
        Run::Failed { code, stderr } => (stderr.trim().to_owned(), Some(code.map_or(-1, i64::from))),
    };
    let target = decide(&motor_local::MATCH, |slot| match slot {
        "estado-de-salida" => exit.map(Value::Integer),
        _ => None,
    })
    .ok_or_else(|| unforeseen("motor-local"))?;
    build(target, &[("engine", engine.to_owned()), ("cause", cause)])
}
