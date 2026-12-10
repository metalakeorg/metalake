//! The vector of the ui-api form: the problem, to the byte, and back without loss.

mod comun;

use metalake_errors_transport::codec::problem;

fn site(report: &metalake_errors_transport::report::Report) -> String {
    let s = report.condition().site();
    format!("{}:{}", s.file().replace('\\', "/"), s.line())
}

#[test]
fn the_console_case_to_the_byte() {
    let report = comun::sequence_out_of_range();
    let (status, body) = problem::project(&report);
    assert_eq!(status, 400);
    let expected = format!(
        concat!(
            r#"{{"type":"urn:metalake:condition:SEQUENCE_OUT_OF_RANGE","#,
            r#""detail":"sequence out of range: table demo.t, seq 999999, stable 4, value 999999","#,
            r#""instance":"0123456789abcdef0123456789abcdef","#,
            r#""condition":"SEQUENCE_OUT_OF_RANGE","#,
            r#""params":{{"table":"demo.t","seq":"999999","stable":"4","value":"999999"}},"#,
            r#""sqlstate":"22023","kind":"usage","retry":"never","class":"condition","#,
            r#""frames":[{{"object":"REF","value":"main","site":"crates/metalake-client/src/follow.rs:121"}}],"#,
            r#""site":"{}","causes":[]}}"#
        ),
        site(&report)
    );
    assert_eq!(problem::wire(&report), expected);
    assert_eq!(body, problem::body(&report));
}

#[test]
fn optional_parameters_subconditions_spans_and_operations() {
    let report = comun::table_not_found();
    let (status, body) = problem::project(&report);
    assert_eq!(status, 404);
    assert_eq!(body["condition"], "TABLE_NOT_FOUND.AT_STATEMENT_START");
    assert_eq!(
        body["detail"],
        "table demo.missing not found (at statement start): ref main, namespace demo"
    );
    let wire = problem::wire(&report);
    assert!(
        wire.contains(r#""params":{"table":"demo.missing","ref":"main","namespace":"demo"}"#),
        "{wire}"
    );
    assert!(
        wire.contains(concat!(
            r#""frames":[{"operation":"planning a statement","site":"crates/metalake-datafusion/src/catalog.rs:88"},"#,
            r#"{"span":{"line":1,"column":15},"site":"crates/metalake-client/src/session.rs:270"}]"#
        )),
        "{wire}"
    );
}

#[test]
fn a_chain_nests_its_causes() {
    let (status, body) = problem::project(&comun::chained());
    assert_eq!(status, 500);
    assert_eq!(body["class"], "boundary");
    assert_eq!(body["params"]["cause"], "the bucket said 503");
    assert_eq!(body["causes"][0]["condition"], "SEQUENCE_OUT_OF_RANGE");
    assert_eq!(body["causes"][0]["causes"].to_string(), "[]");
}

#[test]
fn lossless_back() {
    for report in [
        comun::sequence_out_of_range(),
        comun::table_not_found(),
        comun::chained(),
    ] {
        let (_, body) = problem::project(&report);
        let back = problem::decode(&body).expect("decodes");
        assert_eq!(back, report);
        // where the condition was built travels too, and the way back writes it as it came (not `:0`)
        assert_eq!(problem::wire(&back), problem::wire(&report));
    }
}

#[test]
fn an_unknown_condition_keeps_its_raw_form() {
    let (_, mut body) = problem::project(&comun::sequence_out_of_range());
    body["condition"] = "SEQUENCE_FROM_THE_FUTURE".into();
    let r = problem::decode(&body).expect("decodes");
    assert_eq!(r.condition().name(), "UNKNOWN_CONDITION");
    assert_eq!(r.param("condition_name").as_deref(), Some("SEQUENCE_FROM_THE_FUTURE"));
    assert_eq!(r.param("cause").map(|c| c.split(", ").count()), Some(4));
}
