//! The wire form keeps everything a constructor accepts: `decode(to_raw(e)) == e`, also for the values a message
//! cannot tell apart (an empty text, a list item with `, ` in it, a fraction of a millisecond). The message is for
//! people and may not keep them; the wire form must.

use std::time::Duration;

use metalake_errors::{Condition, Error, InvalidClusterKey, InvalidRefName, PostgresPoolTimeout};

fn round_trip(e: &Error) -> Error {
    let back = Error::decode(&e.to_raw()).unwrap_or_else(|err| panic!("{}: {err}", e.name()));
    assert_eq!(&back, e, "{}", e.name());
    back
}

#[test]
fn an_empty_text_is_a_value() {
    let e = round_trip(&InvalidRefName::new("").into());
    assert_eq!(e.to_raw().params, vec![("ref".to_owned(), String::new())]);
    assert_eq!(e.to_string(), "invalid ref  name");
}

#[test]
fn a_list_keeps_its_items() {
    let Error::InvalidClusterKey(e) = round_trip(&InvalidClusterKey::new(["last, first", "id"]).into()) else {
        panic!("not INVALID_CLUSTER_KEY");
    };
    assert_eq!(e.cluster_key, ["last, first", "id"]);
    assert_eq!(
        e.to_raw().params[0].1,
        r#"["last, first","id"]"#,
        "the wire form is a JSON array"
    );
    assert_eq!(
        e.to_string(),
        "invalid cluster key last, first, id",
        "the message joins the items for people"
    );

    let Error::InvalidClusterKey(e) = round_trip(&InvalidClusterKey::new([""]).into()) else {
        panic!()
    };
    assert_eq!(e.cluster_key, [""], "one empty item is not an empty list");
    let Error::InvalidClusterKey(e) = round_trip(&InvalidClusterKey::new(Vec::<String>::new()).into()) else {
        panic!()
    };
    assert_eq!(e.cluster_key, Vec::<String>::new());
}

#[test]
fn a_duration_keeps_its_nanoseconds() {
    for wait in [
        Duration::from_micros(1500),
        Duration::from_nanos(1),
        Duration::from_secs(30),
        Duration::new(2, 5),
    ] {
        let Error::PostgresPoolTimeout(e) = round_trip(&PostgresPoolTimeout::new("postgres://h/db", 4, wait).into())
        else {
            panic!("not POSTGRES_POOL_TIMEOUT");
        };
        assert_eq!(e.wait, wait);
    }
    let e: Error = PostgresPoolTimeout::new("postgres://h/db", 4, Duration::from_micros(1500)).into();
    assert_eq!(
        e.to_string(),
        "postgres postgres://h/db pool timeout: max 4, wait 0.0015s"
    );
}

#[test]
fn the_older_duration_forms_still_decode() {
    let raw = |wait: &str| metalake_errors::Raw {
        name: "POSTGRES_POOL_TIMEOUT".to_owned(),
        params: vec![
            ("postgres".to_owned(), "p".to_owned()),
            ("max".to_owned(), "1".to_owned()),
            ("wait".to_owned(), wait.to_owned()),
        ],
    };
    for (text, wait) in [
        ("30s", Duration::from_secs(30)),
        ("1500ms", Duration::from_millis(1500)),
        ("1.5s", Duration::from_millis(1500)),
    ] {
        let Error::PostgresPoolTimeout(e) = Error::decode(&raw(text)).unwrap() else {
            panic!()
        };
        assert_eq!(e.wait, wait, "{text}");
    }
}
