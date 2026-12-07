//! C18 (ADR 0007, the UI's live catalog): a process's followers of a catalog share one watch, which reads the
//! catalog's mark at its interval. Each follower hears every move, one that joins late hears where the catalog stands,
//! and following again after the last stopped starts a watch anew. Since revision 0.8 nothing is notified (CMT-10,
//! BR-5): a move is heard at the next read.

mod common;

use std::time::Duration;

use common::{fresh_schema, url};
use metalake::{Catalog, CatalogConfig, Error, Mark, Marks};
use metalake_pg::Pool;

const EVERY: Duration = Duration::from_millis(200);
const PATIENCE: Duration = Duration::from_secs(10);

async fn next(marks: &mut Marks) -> Mark {
    tokio::time::timeout(PATIENCE, marks.next())
        .await
        .expect("no mark in time")
        .expect("a mark")
}

#[tokio::test]
async fn followers_share_one_watch() -> Result<(), Error> {
    let schema = fresh_schema();
    let catalog = Catalog::init(CatalogConfig::new(url(), &schema).warehouse("memory:///wh"), None).await?;
    // Two followers, one from a clone of the catalog: one watch.
    let mut a = catalog.marks(EVERY);
    let mut b = catalog.clone().marks(EVERY);
    let (first_a, first_b) = (next(&mut a).await, next(&mut b).await);
    assert_eq!(first_a, first_b);
    assert_eq!(a.followers(), 2);

    // A commit is heard by each.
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

    // Following again after the last stopped starts a watch anew.
    drop((a, b, c));
    let mut d = catalog.marks(EVERY);
    assert_eq!(next(&mut d).await, moved_a);
    assert_eq!(d.followers(), 1);
    Ok(())
}

#[tokio::test]
async fn refs_created_and_deleted_are_heard_at_the_next_read() -> Result<(), Error> {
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

#[tokio::test]
async fn a_commit_notifies_nothing() -> Result<(), Error> {
    // CMT-10, revision 0.8: a commit takes no lock of the whole database for a notification, so nothing reaches a
    // connection that listens on the channel the protocol notified on before.
    let schema = fresh_schema();
    let catalog = Catalog::init(CatalogConfig::new(url(), &schema).warehouse("memory:///wh"), None).await?;
    let mut listener = Pool::new(&url(), 1)?.listen("metalake").await?;
    let main = catalog.branch("main").await?;
    main.transaction().create_namespace(&["db"]).commit().await?;
    main.create_branch("quiet").await?.delete().await?;
    let heard = tokio::time::timeout(Duration::from_secs(2), listener.next()).await;
    assert!(heard.is_err(), "a notification came: {heard:?}");
    Ok(())
}
