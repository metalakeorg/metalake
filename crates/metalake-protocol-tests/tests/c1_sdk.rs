//! C1 (ADR 0003 §7): the protocol's SDK, `metalake-pg`, against a real catalog.

use std::time::Duration;

use metalake_pg::{Pool, check_versions, versions};
use metalake_protocol_tests::{Error, connect, fresh_schema, install_protocol, quote_ident};

/// A catalog the SDK installed speaks its versions; one of another format, or of another protocol until migrated, is
/// refused as unsupported; one of a newer writer is read, not written.
#[tokio::test]
async fn sdk_unsupported_version_refused() -> Result<(), Error> {
    let on = connect().await?;
    let schema = fresh_schema("c1");
    install_protocol(&on, &schema).await?;
    let p = quote_ident(&schema);

    let found = check_versions(&on, &schema).await?;
    assert_eq!(
        (
            found.format_version.as_str(),
            found.writer_version.as_str(),
            found.protocol_version.as_deref()
        ),
        ("0", "5", Some("4"))
    );
    assert!(found.writable());

    // Format 1, a catalog with a name mapping (revision 0.5), is read and written.
    on.execute(
        &format!("update {p}.meta set value = '1' where key = 'format_version'"),
        &[],
    )
    .await?;
    assert!(check_versions(&on, &schema).await?.writable());
    on.execute(
        &format!("update {p}.meta set value = '0' where key = 'format_version'"),
        &[],
    )
    .await?;

    // An older protocol is refused until migrated: its `expire` would delete files a table only references.
    for (key, value, back, condition) in [
        ("format_version", "2", "0", "UNSUPPORTED_FORMAT_VERSION"),
        ("protocol_version", "0", "4", "PROTOCOL_VERSION_MISMATCH"),
        ("protocol_version", "1", "4", "PROTOCOL_VERSION_MISMATCH"),
        ("protocol_version", "2", "4", "PROTOCOL_VERSION_MISMATCH"),
        ("protocol_version", "3", "4", "PROTOCOL_VERSION_MISMATCH"),
        ("protocol_version", "5", "4", "PROTOCOL_VERSION_MISMATCH"),
        ("protocol_version", "x", "4", "PROTOCOL_VERSION_MISMATCH"),
    ] {
        on.execute(
            &format!("update {p}.meta set value = $1 where key = $2"),
            &[&value, &key],
        )
        .await?;
        let refused = check_versions(&on, &schema).await;
        assert!(
            refused
                .as_ref()
                .is_err_and(|e| e.wire_sqlstate().unwrap_or(e.condition().sqlstate()) == "0A000"),
            "{key} {value}: {refused:?}"
        );
        let refused = refused.unwrap_err();
        let report = &refused;
        assert_eq!(report.condition().name(), condition, "{key} {value}");
        let found = if key == "format_version" {
            "format_version"
        } else {
            "value"
        };
        assert_eq!(report.param(found).as_deref(), Some(value), "{key} {value}");
        on.execute(
            &format!("update {p}.meta set value = $1 where key = $2"),
            &[&back, &key],
        )
        .await?;
    }

    on.batch_execute(&format!("update {p}.meta set value = '6' where key = 'writer_version'"))
        .await?;
    let newer = check_versions(&on, &schema).await?;
    assert!(!newer.writable());
    assert_eq!(versions(&on, &schema).await?, newer);

    on.batch_execute(&format!("drop schema {p} cascade")).await?;
    Ok(())
}

/// A pool with nothing free refuses in the end, and says so, rather than leave its caller waiting for ever.
#[tokio::test]
async fn pool_exhausted_wait_timeout() -> Result<(), Error> {
    let url = std::env::var("DATABASE_URL")?;
    let pool = Pool::waiting(&url, 1, Duration::from_millis(200))?;
    let held = pool.get().await?;
    let Err(refused) = pool.get().await else {
        panic!("a pool of one gave a second connection");
    };
    let report = &refused;
    assert_eq!(report.condition().name(), "POSTGRES_POOL_TIMEOUT");
    assert_eq!(report.param("max").as_deref(), Some("1"));
    drop(held);
    let _freed = pool.get().await?;
    Ok(())
}
