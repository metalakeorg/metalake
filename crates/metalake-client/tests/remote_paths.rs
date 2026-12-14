//! Remote paths end to end (§13.5), on the tests' Postgres: a credential named in the lake's file, a remote path that
//! names it, a table registered from under it and read, its files left where they were; the drop refused while the
//! table holds them, and a credential the file does not name refused when a file under it is read.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use datafusion::arrow::util::pretty::pretty_format_batches;
use futures_util::TryStreamExt;
use metalake_client::{Credential, Error, Lake, LakeFile, Session};

fn url() -> String {
    std::env::var("DATABASE_URL").expect("DATABASE_URL: run CRATE=metalake-client bash sql/test.sh")
}

async fn sql(session: &Session, text: &str) -> String {
    let prepared = session.run(text).await.unwrap_or_else(|e| panic!("{text}: {e}"));
    let batches: Vec<_> = prepared.read().unwrap().try_collect().await.unwrap();
    pretty_format_batches(&batches).unwrap().to_string()
}

async fn refused(session: &Session, text: &str) -> Error {
    match session.run(text).await {
        Ok(prepared) => match prepared.read().unwrap().try_collect::<Vec<_>>().await {
            Ok(_) => panic!("{text}: not refused"),
            Err(e) => metalake_errors_transport::codec::datafusion::report(e),
        },
        Err(e) => e,
    }
}

/// A `file:` URL of a directory, ending in `/`.
fn file_url(dir: &std::path::Path) -> String {
    let url = url::Url::from_directory_path(dir).expect("an absolute directory");
    url.to_string()
}

#[tokio::test]
async fn a_table_registered_and_read_from_under_a_remote_path() {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let schema = format!("remote_{}_{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
    let dir = std::env::temp_dir().join(&schema);
    let lake = Lake::create(
        &url(),
        Some(&dir.join("data").to_string_lossy()),
        Some(&schema),
        Some(&dir),
        Some(2),
    )
    .await
    .expect("a lake");

    // Files another system wrote, outside the warehouse.
    let remote = dir.join("remote");
    std::fs::create_dir_all(remote.join("ventas")).unwrap();
    let outside = datafusion::prelude::SessionContext::new();
    let part = remote.join("ventas").join("part-0.parquet");
    let copy = format!(
        "COPY (SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS v(k, v)) TO '{}' STORED AS PARQUET",
        part.to_string_lossy().replace('\\', "/")
    );
    outside.sql(&copy).await.unwrap().collect().await.unwrap();

    // A credential the file names (a local store takes no options), and a remote path that names it.
    LakeFile::find(Some(&dir))
        .unwrap()
        .add_credential("local", &Credential::new())
        .unwrap();
    let session = Session::new(&lake).await.unwrap();
    let base = file_url(&remote);
    let created = sql(
        &session,
        &format!("CREATE REMOTE PATH outside URL '{base}' CREDENTIAL local"),
    )
    .await;
    assert!(created.contains("outside") && created.contains("local"), "{created}");
    assert!(sql(&session, "SHOW REMOTE PATHS").await.contains(&base));

    // Registered from under it, read, and its file where it was.
    sql(&session, &format!("REGISTER TABLE ventas FROM '{base}ventas'")).await;
    let read = sql(&session, "SELECT k, v FROM ventas ORDER BY k").await;
    assert!(read.contains("| 1 | a |") && read.contains("| 2 | b |"), "{read}");
    assert!(part.exists());

    // RP-5: not dropped while the table holds its files.
    let in_use = refused(&session, "DROP REMOTE PATH outside").await;
    assert_eq!(in_use.condition().name(), "REMOTE_PATH_IN_USE");
    let unknown = refused(&session, "DROP REMOTE PATH nadie").await;
    assert_eq!(unknown.condition().name(), "REMOTE_PATH_NOT_FOUND");

    // A credential the file no longer names: a new session reads nothing under the remote path, and says why.
    LakeFile::find(Some(&dir)).unwrap().remove_credential("local").unwrap();
    let later = Lake::open(Some(&dir)).await.unwrap();
    let session = Session::new(&later).await.unwrap();
    let unresolved = refused(&session, "SELECT k FROM ventas").await;
    assert_eq!(
        unresolved.condition().name(),
        "REMOTE_PATH_CREDENTIAL_UNRESOLVED.NOT_FOUND",
        "{unresolved}"
    );

    // A host that resolves them itself, as a managed engine does from its origins: the same table reads again.
    let host = Arc::new(Host::default());
    let hosted = Lake::open(Some(&dir))
        .await
        .unwrap()
        .resolving(host.clone())
        .await
        .unwrap();
    let session = Session::new(&hosted).await.unwrap();
    let read = sql(&session, "SELECT k FROM ventas ORDER BY k").await;
    assert!(read.contains("| 1 |"), "{read}");
    assert!(host.asked.load(Ordering::SeqCst) >= 1);
    assert_eq!(host.asked_for.lock().unwrap().as_deref(), Some("local"));
}

/// Resolves any credential into no option, as a local store takes none, and says what it was asked.
#[derive(Debug, Default)]
struct Host {
    asked: AtomicU32,
    asked_for: std::sync::Mutex<Option<String>>,
}

impl metalake::CredentialResolver for Host {
    fn resolve<'a>(
        &'a self,
        credential: &'a str,
        _url: &'a str,
    ) -> futures_util::future::BoxFuture<'a, metalake::Result<metalake::StoreCredential>> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        *self.asked_for.lock().unwrap() = Some(credential.to_owned());
        Box::pin(async {
            Ok(metalake::StoreCredential {
                options: Vec::new(),
                expires_at: None,
            })
        })
    }
}
