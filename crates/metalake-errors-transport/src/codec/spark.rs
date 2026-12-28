use crate::codec::Undecoded;
use crate::codec::entrada::{Inbound, Value, build, decide, unforeseen};
use crate::generado::spark_connect::MATCH;

#[derive(Debug)]
pub struct Failure<'a> {
    pub engine: &'a str,
    pub url: &'a str,
    pub code: i32,
    pub message: &'a str,
    pub error_class: Option<&'a str>,
    pub sql_state: Option<&'a str>,
}

pub fn decode(failure: &Failure<'_>) -> Result<Inbound, Undecoded> {
    let target = decide(&MATCH, |slot| match slot {
        "code" => Some(Value::Integer(failure.code.into())),
        "errorClass" => failure.error_class.map(Value::Text),
        _ => None,
    })
    .ok_or_else(|| unforeseen("spark-connect"))?;
    let mut values = vec![
        ("engine", failure.engine.to_owned()),
        ("url", failure.url.to_owned()),
        ("cause", failure.message.trim().to_owned()),
    ];
    if let Some(class) = failure.error_class {
        values.push(("error_class", class.to_owned()));
    }
    if let Some(state) = failure.sql_state {
        values.push(("engine_sqlstate", state.to_owned()));
    }
    build(target, &values)
}
