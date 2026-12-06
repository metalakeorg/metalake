//! C18 (ADR 0007, the UI's live catalog): a process's followers of a catalog share one watch. However many follow its
//! marks, Postgres holds one listening connection for them; each hears every move; and once the last stops, none.

mod common;

use std::time::Duration;

use common::{fresh_schema, url};
use metalake::{Catalog, CatalogConfig, Error, Mark, Marks};
use metalake_pg::Pool;

/// Longer than any test runs: only a notification moves a mark here, never the interval.
const EVERY: Duration = Duration::from_secs(600);
const PATIENCE: Duration = Duration::from_secs(10);

/// The connections of this Postgres that listen on the protocol's channel.
async fn listening(pool: &Pool) -> Result<i64, Error> {
    let session = pool.get().await?;
    let row = session
        .query_one(
            "select count(*) from pg_stat_activity where query ilike 'listen %metalake%' and pid <> pg_backend_pid()",
            &[],
        )
        .await
        .map_err(|e| Error::Invalid(e.to_string()))?;
    Ok(row.get(0))
}

/// Polls `listening` until it is `want`, the connection's own close being asynchronous.
async fn until_listening(pool: &Pool, want: i64) -> Result<(), Error> {
    let deadline = tokio::time::Instant::now() + PATIENCE;
    loop {
        let now = listening(pool).await?;
        if now == want {
            return Ok(());
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{now} connections listen, not {want}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn next(marks: &mut Marks) -> Mark {
    tokio::time::timeout(PATIENCE, marks.next())
        .await
        .expect("no mark in time")
        .expect("a mark")
}

#[tokio::test]
async fn followers_share_one_listener() -> Result<(), Error> {
    let schema = fresh_schema();
    let catalog = Catalog::init(CatalogConfig::new(url(), &schema).warehouse("memory:///wh"), None).await?;
    let pool = Pool::new(&url(), 1)?;
    let before = listening(&pool).await?;
    // Two followers, one from a clone of the catalog: one watch, one listener.
    let mut a = catalog.marks(EVERY);
    let mut b = catalog.clone().marks(EVERY);
    let (first_a, first_b) = (next(&mut a).await, next(&mut b).await);
    assert_eq!(first_a, first_b);
    assert_eq!(a.followers(), 2);
    until_listening(&pool, before + 1).await?;

    // A commit, which notifies, is heard by each.
    catalog
        .branch("main")
        .await?
        .transaction()
        .create_namespace(&["db"])
        .commit()
        .await?;
    let (moved_a, moved_b) = (next(&mut a).await, next(&mut b).await);
    assert_ne!(moved_a, first_a);
    assert_eq!(moved_a, moved_b);

    // One that joins late hears where the catalog stands now, at once.
    let mut c = catalog.marks(EVERY);
    assert_eq!(next(&mut c).await, moved_a);
    assert_eq!(c.followers(), 3);

    // The last to stop lets the listener go.
    drop((a, b, c));
    until_listening(&pool, before).await?;

    // And following again starts a watch anew.
    let mut d = catalog.marks(EVERY);
    assert_eq!(next(&mut d).await, moved_a);
    assert_eq!(d.followers(), 1);
    until_listening(&pool, before + 1).await?;
    Ok(())
}

#[tokio::test]
async fn refs_created_and_deleted_are_heard_at_once() -> Result<(), Error> {
    // BR-5: no read every so long here, so only a notification can say these moves.
    let schema = fresh_schema();
    let catalog = Catalog::init(CatalogConfig::new(url(), &schema).warehouse("memory:///wh"), None).await?;
    let mut marks = catalog.marks(EVERY);
    let start = next(&mut marks).await;
    let main = catalog.branch("main").await?;

    let branch = main.create_branch("heard").await?;
    let after_branch = next(&mut marks).await;
    assert_ne!(after_branch, start);

    main.create_tag("heard-tag").await?;
    let after_tag = next(&mut marks).await;
    assert_ne!(after_tag, after_branch);

    branch.delete().await?;
    let after_delete = next(&mut marks).await;
    assert_eq!(after_delete.deleted, after_tag.deleted + 1);
    Ok(())
}
